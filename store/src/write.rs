//! Add steps to a store, and merge its parts.
use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{
    Array, AsArray, Int64Builder, ListBuilder, RecordBatch, StringViewArray,
};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use futures::{Stream, StreamExt};
use serde::Serialize;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::snapshot::Snapshot;
use crate::storage::batch::{Batch, Shape, only};
use crate::storage::parts::PartList;
use crate::storage::pieces::PieceFile;
use crate::storage::publish::{Cleaned, Writer, hold, lock_compact, new_folder};
use crate::storage::{INPUT, Layout, Manifest, PIECES, Rows, build_rows, steps_schema};
use crate::tables::{self, compare};

/// Read this many pieces at a time during a merge.
const READ_PIECES: i64 = 8192;
/// A column that says which part a step came from. It is not stored.
const PART: &str = "__part";

/// New steps: Parquet files, or one Iceberg snapshot.
pub struct Source {
    pub name: String,
    pub files: Vec<String>,
    /// 0 for Parquet files.
    pub snapshot: i64,
}

impl Source {
    pub async fn open(paths: &[PathBuf]) -> Result<Self> {
        let is_metadata = |path: &PathBuf| path.extension().is_some_and(|end| end == "json");
        if paths.iter().any(is_metadata) {
            ensure!(
                paths.len() == 1,
                "Name one Iceberg snapshot or only Parquet files"
            );
            let snapshot = Snapshot::open(&paths[0]).await?;
            return Ok(Self {
                name: paths[0].canonicalize()?.display().to_string(),
                files: snapshot.files,
                snapshot: snapshot.id,
            });
        }
        let files = paths.iter().map(|path| {
            let path = path
                .canonicalize()
                .with_context(|| path.display().to_string())?;
            Ok(path.display().to_string())
        });
        let files = files.collect::<Result<Vec<_>>>()?;
        Ok(Self {
            name: files.join(", "),
            files,
            snapshot: 0,
        })
    }

    pub async fn read(&self, shape: &Shape, shared: bool) -> Result<Batch> {
        // Inputs are long, so read few rows at a time.
        let ctx = tables::session_with_batch(256)?;
        let table = tables::files(&ctx, &self.files).await?;
        let rows = ctx.read_table(table)?.execute_stream().await?;
        Batch::read(rows.map(|batch| Ok(batch?)), shape, shared).await
    }
}

/// The keys below are written into the queries, so refuse other layouts for now.
fn usual_layout(list: &PartList) -> Result<()> {
    ensure!(
        list.parts[0].manifest.layout == Layout::default(),
        "This store has its own column layout. We can only add to stores with the usual one"
    );
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct Appended {
    /// Initially published folder. A merge may already have replaced it.
    pub part: Option<String>,
    pub added: usize,
    /// Steps that the store or this batch already had, with the same content.
    pub repeated: usize,
    pub merges: usize,
    pub parts: usize,
    pub cleaned: Cleaned,
}

/// Add the steps as one new part. Steps may come in any order. A step with the same
/// trace_id and span_id as a stored one is skipped if every field is the same.
/// If any field differs, nothing is added.
pub async fn append(store: &Path, source: &Source) -> Result<Appended> {
    let mut done = append_only(store, source).await?;
    // The append is durable and the writer lock is free. Maintenance cannot undo it.
    if done.parts >= FAN_IN
        && let Err(error) = maintain(store, &mut done).await
    {
        eprintln!("Append committed. Automatic merge failed: {error:#}");
    }
    Ok(done)
}

/// Publish without automatic merging.
pub async fn append_only(store: &Path, source: &Source) -> Result<Appended> {
    let mut writer = Writer::open(store).await?;
    usual_layout(&writer.list)?;
    let shared = writer.list.shared_messages();
    let shape = Shape::read(&writer.list.folders(store)[0].join("steps.parquet"))?;
    let mut batch = source.read(&shape, shared).await?;
    ensure!(!batch.is_empty(), "The source has no rows");
    let mut repeated = batch.repeated;

    let ctx = tables::session();
    tables::add_store(&ctx, store, "").await?;
    let known = known_steps(&ctx, &batch).await?;
    if !known.is_empty() {
        same_content(&ctx, &shape, &batch.select(&known, true)?, &known).await?;
        repeated += known.len();
        batch = batch.select(&known, false)?;
    }
    drop(ctx);

    let part = match batch.is_empty() {
        true => None,
        false => {
            let folder = new_folder()?;
            let manifest = Manifest {
                source: source.name.clone(),
                snapshot: source.snapshot,
                shared_messages: shared,
                ..Default::default()
            };
            let rows = futures::stream::iter(batch.sorted());
            let manifest = build_rows(rows, &store.join(&folder), manifest).await?;
            writer.publish(&[], folder.clone(), manifest)?;
            Some(folder)
        }
    };
    Ok(Appended {
        part,
        added: batch.len(),
        repeated,
        parts: writer.list.parts.len(),
        merges: 0,
        cleaned: writer.clean_if_idle().unwrap_or_else(|error| {
            eprintln!("Append committed. Cleanup failed: {error:#}");
            Cleaned::default()
        }),
    })
}

/// Find the new steps whose key is already stored.
async fn known_steps(ctx: &SessionContext, batch: &Batch) -> Result<HashSet<(String, String)>> {
    let keys = batch.keys().collect::<Result<Vec<_>>>()?;
    let table = MemTable::try_new(keys[0].schema(), vec![keys])?;
    ctx.register_table("batch", Arc::new(table))?;
    let sql = "SELECT s.trace_id, s.span_id FROM batch JOIN spans s
               ON batch.trace_id = s.trace_id AND batch.span_id = s.span_id";
    let found = ctx.sql(sql).await?.collect().await?;
    ctx.deregister_table("batch")?;
    let mut known = HashSet::new();
    for part in found {
        let text = |i: usize| cast(part.column(i), &DataType::Utf8);
        let (runs, spans) = (text(0)?, text(1)?);
        let pairs = runs.as_string::<i32>().iter().zip(spans.as_string::<i32>());
        for (run, span) in pairs {
            let (run, span) = (run.context("trace_id")?, span.context("span_id")?);
            ensure!(
                known.insert((run.to_owned(), span.to_owned())),
                "The store has step {span} of run {run} twice"
            );
        }
    }
    Ok(known)
}

/// Refuse the batch if a step that came again is not the same as the stored one.
async fn same_content(
    ctx: &SessionContext,
    shape: &Shape,
    batch: &Batch,
    known: &HashSet<(String, String)>,
) -> Result<()> {
    let keys = batch.keys().collect::<Result<Vec<_>>>()?;
    let table = MemTable::try_new(keys[0].schema(), vec![keys])?;
    ctx.register_table("again", Arc::new(table))?;
    let sql = "SELECT * FROM spans WHERE trace_id IN (SELECT trace_id FROM again)
               ORDER BY trace_id, start_time, span_id";
    let stored = ctx.sql(sql).await?.execute_stream().await?;
    let stored = stored.map(|rows| only(&shape.fit(&rows?)?, known)).boxed();
    let same = compare(futures::stream::iter(batch.whole()), stored).await;
    ctx.deregister_table("again")?;
    let rows = same.context(
        "The store already has some of these steps, but with other content. Nothing was added",
    )?;
    ensure!(
        rows == known.len(),
        "Compared {rows} steps, expected {}",
        known.len()
    );
    Ok(())
}

/// Compare every field of the store with sources that may be in any order.
pub async fn verify(
    ctx: &SessionContext,
    store: &Path,
    list: &PartList,
    paths: &[PathBuf],
) -> Result<usize> {
    let shape = Shape::read(&list.folders(store)[0].join("steps.parquet"))?;
    let mut sources = Vec::new();
    // An Iceberg snapshot stands alone, so open each one by itself.
    for path in paths {
        sources.extend(Source::open(std::slice::from_ref(path)).await?.files);
    }
    let source = Source {
        name: String::new(),
        files: sources,
        snapshot: 0,
    };
    let batch = source.read(&shape, list.shared_messages()).await?;
    tables::verify(ctx, futures::stream::iter(batch.whole())).await
}

#[derive(Debug, Serialize)]
pub struct Compacted {
    /// None if there was nothing to merge.
    pub part: Option<String>,
    pub merged: usize,
    pub parts: usize,
    pub cleaned: Cleaned,
}

// Five parts in [5^k, 5^(k+1)) rows produce one part in the next tier.
const FAN_IN: usize = 5;

fn tier_of(rows: u64) -> u32 {
    rows.max(1).ilog(FAN_IN as u64)
}

fn full_tier(list: &PartList) -> Option<u32> {
    let mut counts = std::collections::BTreeMap::new();
    for part in &list.parts {
        let tier = tier_of(part.manifest.rows);
        *counts.entry(tier).or_insert(0usize) += 1;
    }
    counts
        .into_iter()
        .find(|(_, n)| *n >= FAN_IN)
        .map(|(tier, _)| tier)
}

async fn maintain(store: &Path, done: &mut Appended) -> Result<()> {
    if full_tier(&PartList::read(store)?).is_none() {
        return Ok(());
    }
    let _only_merge = lock_compact(store).await?;
    loop {
        // A competing writer may already have merged these parts.
        let list = PartList::read(store)?;
        done.parts = list.parts.len();
        let Some(tier) = full_tier(&list) else {
            return Ok(());
        };
        let result = merge(store, |rows, _| tier_of(rows) == tier, FAN_IN).await?;
        done.merges += 1;
        done.parts = result.parts;
        done.cleaned.deleted += result.cleaned.deleted;
        done.cleaned.in_use = result.cleaned.in_use;
    }
}

/// Merge parts into one. `below` limits this to parts with fewer bytes.
/// Queries and appends continue meanwhile.
pub async fn compact(store: &Path, below: Option<u64>) -> Result<Compacted> {
    let _only_merge = lock_compact(store).await?;
    merge(
        store,
        |_, folder| {
            let mut bytes = 0;
            for name in ["steps.parquet", "pieces.parquet", "summary.parquet"] {
                let path = folder.join(name);
                bytes += path.metadata().map_or(0, |file| file.len());
            }
            below.is_none_or(|limit| bytes < limit)
        },
        usize::MAX,
    )
    .await
}

// The caller holds compact.lock. Appends can only add to our list.
async fn merge(
    store: &Path,
    select: impl Fn(u64, &Path) -> bool,
    limit: usize,
) -> Result<Compacted> {
    let (list, held) = hold(store, |_| false)?;
    usual_layout(&list)?;
    let chosen: Vec<_> = list
        .parts
        .iter()
        .cloned()
        .zip(list.folders(store))
        .filter(|(part, folder)| select(part.manifest.rows, folder))
        .take(limit)
        .collect();
    if chosen.len() < 2 {
        drop(held);
        let writer = Writer::open(store).await?;
        return Ok(Compacted {
            part: None,
            merged: 0,
            parts: writer.list.parts.len(),
            cleaned: writer.clean()?,
        });
    }
    let folder = new_folder()?;
    let folders: Vec<_> = chosen.iter().map(|(_, folder)| folder.clone()).collect();
    let snapshots: HashSet<_> = chosen.iter().map(|(p, _)| p.manifest.snapshot).collect();
    let manifest = Manifest {
        source: format!("{} merged parts", chosen.len()),
        snapshot: match snapshots.len() {
            1 => chosen[0].0.manifest.snapshot,
            _ => 0,
        },
        shared_messages: list.shared_messages(),
        ..Default::default()
    };
    let rows = merged(&folders, list.shared_messages()).await?;
    let manifest = build_rows(rows, &store.join(&folder), manifest).await?;
    let expected: u64 = chosen.iter().map(|(part, _)| part.manifest.rows).sum();
    ensure!(
        manifest.rows == expected,
        "The merge has {} steps, expected {expected}",
        manifest.rows
    );
    let replaced: Vec<_> = chosen.into_iter().map(|(part, _)| part.folder).collect();
    let mut writer = Writer::open(store).await?;
    writer.publish(&replaced, folder.clone(), manifest)?;
    // We are a reader of the old parts too. Let go before we delete them.
    drop(held);
    Ok(Compacted {
        part: Some(folder),
        merged: replaced.len(),
        parts: writer.list.parts.len(),
        cleaned: writer.clean()?,
    })
}

/// The pieces of one part that the next steps are likely to need.
struct Window {
    file: PieceFile,
    first: i64,
    text: StringViewArray,
}

impl Window {
    /// Load the pieces from `low` to `high`, if they are not loaded yet.
    fn load(&mut self, low: i64, high: i64) -> Result<()> {
        if low >= self.first && high < self.first + self.text.len() as i64 {
            return Ok(());
        }
        let end = (high + 1).max(low + READ_PIECES).min(self.file.len());
        self.text = self.file.read(low..end)?;
        self.first = low;
        Ok(())
    }
}

/// The steps of several parts in run order. We never join the inputs: a step keeps its
/// list of pieces, and only the numbers change.
async fn merged(
    folders: &[PathBuf],
    shared: bool,
) -> Result<impl Stream<Item = Result<Rows>> + Unpin + use<>> {
    let ctx = tables::merge_session()?;
    let (mut selects, mut windows) = (Vec::new(), Vec::new());
    for (i, folder) in folders.iter().enumerate() {
        let steps = folder.join("steps.parquet").canonicalize()?;
        let steps = steps.display().to_string();
        ctx.register_table(
            format!("steps{i}"),
            tables::sorted_files(&ctx, &[steps]).await?,
        )?;
        selects.push(format!("SELECT *, {i} AS {PART} FROM steps{i}"));
        if shared {
            windows.push(Window {
                file: PieceFile::open(&folder.join("pieces.parquet"))?,
                first: 0,
                text: StringViewArray::new_null(0),
            });
        }
    }
    // Each file is in this order already, so DataFusion merges them without a sort.
    let sql = format!(
        "{} ORDER BY trace_id, start_time, span_id",
        selects.join(" UNION ALL ")
    );
    let rows = ctx.sql(&sql).await?.execute_stream().await?;
    Ok(rows.map(move |batch| {
        let mut batch = batch?;
        let part = batch.remove_column(batch.schema().index_of(PART)?);
        if !shared {
            return Ok(Rows { batch, texts: None });
        }
        renumber(
            batch,
            part.as_primitive::<Int64Type>().values(),
            &mut windows,
        )
    }))
}

/// Make the lists of a batch point into one array of texts from several parts.
fn renumber(batch: RecordBatch, parts: &[i64], windows: &mut [Window]) -> Result<Rows> {
    let at = batch.schema().index_of(PIECES)?;
    let lists = batch.column(at).as_list::<i32>();
    let ids = |row: usize| {
        let (from, to) = (lists.value_offsets()[row], lists.value_offsets()[row + 1]);
        let ids = lists.values().as_primitive::<Int64Type>().values();
        &ids[from as usize..to as usize]
    };
    let mut range: Vec<Option<(i64, i64)>> = vec![None; windows.len()];
    for (row, part) in parts.iter().enumerate() {
        let range = &mut range[*part as usize];
        for id in ids(row) {
            let (low, high) = range.unwrap_or((*id, *id));
            *range = Some((low.min(*id), high.max(*id)));
        }
    }
    let (mut texts, mut shift, mut length) = (Vec::new(), vec![0; windows.len()], 0);
    for (i, window) in windows.iter_mut().enumerate() {
        let Some((low, high)) = range[i] else {
            continue;
        };
        window.load(low, high)?;
        let count = high - low + 1;
        texts.push(
            window
                .text
                .slice((low - window.first) as usize, count as usize),
        );
        shift[i] = length - low;
        length += count;
    }
    let texts = match texts.is_empty() {
        true => StringViewArray::new_null(0),
        false => {
            let texts: Vec<&dyn Array> = texts.iter().map(|text| text as &dyn Array).collect();
            concat(&texts)?.as_string_view().clone()
        }
    };
    let item = Field::new("element", DataType::Int64, false);
    let mut new = ListBuilder::new(Int64Builder::new()).with_field(item);
    for (row, part) in parts.iter().enumerate() {
        if lists.is_null(row) {
            new.append_null();
            continue;
        }
        for id in ids(row) {
            new.values().append_value(id + shift[*part as usize]);
        }
        new.append(true);
    }
    let mut columns = batch.columns().to_vec();
    columns[at] = Arc::new(new.finish());
    let schema = steps_schema(&batch.schema(), Some(INPUT));
    Ok(Rows {
        batch: RecordBatch::try_new(schema, columns)?,
        texts: Some(texts),
    })
}
