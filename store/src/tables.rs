//! Open a store or an Iceberg snapshot as DataFusion tables.
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, TableProvider,
};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext, ident};
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use crate::functions;
use crate::rebuild::Spans;
use crate::remote::Place;
use crate::snapshot::Snapshot;
use crate::storage::parts::{LIST, Part, PartList};
use crate::storage::{Layout, Manifest, publish::hold};
use crate::union::Union;

pub fn session() -> SessionContext {
    session_with(SessionConfig::new(), None).expect("the default settings are valid")
}

/// For a server. `memory` limits the bytes that all queries may reserve together.
/// Sorting, grouping and rebuilding reserve memory. Reading Parquet does not, so the
/// process can use more than this.
pub fn limited_session(memory: usize) -> Result<SessionContext> {
    session_with(SessionConfig::new(), Some(memory))
}

/// For reading new steps, whose inputs are long.
pub fn session_with_batch(rows: usize) -> Result<SessionContext> {
    session_with(SessionConfig::new().with_batch_size(rows), None)
}

/// For a merge. Read each file from start to end, with the types that it stores.
pub fn merge_session() -> Result<SessionContext> {
    let mut config = SessionConfig::new()
        .with_batch_size(1024)
        .with_target_partitions(1);
    let parquet = &mut config.options_mut().execution.parquet;
    parquet.schema_force_view_types = false;
    session_with(config, None)
}

fn session_with(config: SessionConfig, memory: Option<usize>) -> Result<SessionContext> {
    let mut config = config.with_information_schema(true);
    // Check filters first, then decode text only for the rows that match.
    config.options_mut().execution.parquet.pushdown_filters = true;
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(bytes) = memory {
        runtime = runtime.with_memory_limit(bytes, 1.0);
    }
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime.build_arc()?)
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(crate::rebuild::RebuildLast))
        .build();
    let ctx = SessionContext::new_with_state(state);
    functions::register(&ctx);
    Ok(ctx)
}

/// Parquet files whose rows are in run order.
pub async fn sorted_files(
    ctx: &SessionContext,
    paths: &[String],
) -> Result<Arc<dyn TableProvider>> {
    parquet(ctx, paths, Some(&Layout::default().by_run())).await
}

/// Parquet files with rows in any order.
pub async fn files(ctx: &SessionContext, paths: &[String]) -> Result<Arc<dyn TableProvider>> {
    parquet(ctx, paths, None).await
}

async fn parquet(
    ctx: &SessionContext,
    paths: &[String],
    order: Option<&[&str]>,
) -> Result<Arc<dyn TableProvider>> {
    let state = ctx.state();
    // `ident` keeps capitals in a name.
    let order = order.map(|names| {
        let columns = names.iter().map(|name| ident(*name).sort(true, false));
        columns.collect::<Vec<_>>()
    });
    let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_session_config_options(state.config())
        .with_file_sort_order(order.into_iter().collect());
    let paths = paths
        .iter()
        .map(ListingTableUrl::parse)
        .collect::<Result<_, _>>()?;
    let config = ListingTableConfig::new_with_multi_paths(paths).with_listing_options(options);
    let table = ListingTable::try_new(config.infer_schema(&state).await?)?;
    let cache = ctx.runtime_env().cache_manager.get_file_statistic_cache();
    Ok(Arc::new(table.with_cache(cache)))
}

/// The tables of one part. `pieces` is missing if the store keeps inputs whole.
pub struct PartTables {
    pub spans: Arc<dyn TableProvider>,
    pub summary: Arc<dyn TableProvider>,
    pub steps: Option<Arc<dyn TableProvider>>,
    pub pieces: Option<Arc<dyn TableProvider>>,
}

async fn open_part(ctx: &SessionContext, store: &Place, part: &Part) -> Result<PartTables> {
    let layout = &part.manifest.layout;
    let url = |name: &str| Ok::<_, anyhow::Error>([store.url(&part.file(name))?]);
    let steps = parquet(ctx, &url("steps.parquet")?, Some(&layout.by_run())).await?;
    let summary = parquet(ctx, &url("summary.parquet")?, Some(&layout.by_time())).await?;
    if !part.manifest.shared_messages {
        return Ok(PartTables {
            spans: steps,
            summary,
            steps: None,
            pieces: None,
        });
    }
    let order = ["trace_id", "piece_id", "text"];
    let texts = store.pieces(&part.file("pieces.parquet")).await?;
    let search = match store {
        Place::Local(folder) => Some(crate::search::Search::open(
            &folder.join(&part.folder),
            layout,
        )?),
        // Remote stores use the regular expression evaluator on rebuilt rows.
        Place::Remote { .. } => None,
    };
    let spans = Spans::new(steps.clone(), &layout.shared, texts, search);
    Ok(PartTables {
        spans: Arc::new(spans),
        summary,
        steps: Some(steps),
        pieces: Some(parquet(ctx, &url("pieces.parquet")?, Some(&order)).await?),
    })
}

/// One part and the lock that keeps its files on disk.
pub struct OpenPart {
    pub tables: PartTables,
    _lock: Option<File>,
}

type OpenParts = HashMap<String, Arc<OpenPart>>;

/// Open every part in the list. Take parts that are already open from `known`.
async fn open_parts(
    ctx: &SessionContext,
    store: &Place,
    known: &OpenParts,
) -> Result<(PartList, OpenParts)> {
    let (list, locks) = match store {
        Place::Local(folder) => hold(folder, |part| known.contains_key(&part.folder))?,
        // Nobody merges or deletes parts on S3, so there is nothing to lock.
        Place::Remote { .. } => {
            let list = PartList::parse(&store.read(LIST).await?)?;
            let locks = list.parts.iter().map(|_| None).collect();
            (list, locks)
        }
    };
    store.register(ctx);
    let mut open = OpenParts::new();
    for (part, lock) in list.parts.iter().zip(locks) {
        let name = part.folder.clone();
        let found = match known.get(&name) {
            Some(part) => part.clone(),
            None => Arc::new(OpenPart {
                tables: open_part(ctx, store, part).await?,
                _lock: lock,
            }),
        };
        open.insert(name, found);
    }
    Ok((list, open))
}

fn register(ctx: &SessionContext, list: &PartList, open: &OpenParts, prefix: &str) -> Result<()> {
    let parts: Vec<_> = list.parts.iter().map(|p| open[&p.folder].clone()).collect();
    type Pick = fn(&PartTables) -> Option<Arc<dyn TableProvider>>;
    let tables: [(&str, Pick); 4] = [
        ("spans", |part| Some(part.spans.clone())),
        ("summary", |part| Some(part.summary.clone())),
        ("steps", |part| part.steps.clone()),
        ("pieces", |part| part.pieces.clone()),
    ];
    for (name, pick) in tables {
        let found: Option<Vec<_>> = parts.iter().map(|part| pick(&part.tables)).collect();
        if let Some(found) = found {
            let table = Union::new(found, parts.clone())?;
            ctx.register_table(format!("{prefix}{name}"), Arc::new(table))?;
        }
    }
    Ok(())
}

/// Add `{prefix}spans`, `{prefix}summary` and, if the store shares messages,
/// `{prefix}steps` and `{prefix}pieces`. Each table covers every part.
///
/// The tables show the list of parts at this moment and never change. Their files stay
/// on disk until the context is dropped, so keep it until the last row is read.
pub async fn add_store(ctx: &SessionContext, store: &Path, prefix: &str) -> Result<PartList> {
    add_place(ctx, &Place::Local(store.into()), prefix).await
}

/// The same for a store in a folder or on S3.
pub async fn add_place(ctx: &SessionContext, store: &Place, prefix: &str) -> Result<PartList> {
    let (list, open) = open_parts(ctx, store, &OpenParts::new()).await?;
    register(ctx, &list, &open, prefix)?;
    Ok(list)
}

/// A store that others may write to while this program runs.
pub struct Live {
    store: Place,
    text: Vec<u8>,
    open: OpenParts,
    ctx: SessionContext,
}

impl Live {
    /// Add the store's tables to a context that may also have other tables.
    pub async fn open(ctx: SessionContext, store: Place) -> Result<Self> {
        let text = store.read(LIST).await?;
        let (list, open) = open_parts(&ctx, &store, &OpenParts::new()).await?;
        register(&ctx, &list, &open, "")?;
        Ok(Self {
            store,
            text,
            open,
            ctx,
        })
    }

    /// The tables for one query. If the list of parts changed, make a new context.
    /// A query that still uses the old context keeps the old list and its files.
    pub async fn latest(&mut self) -> Result<SessionContext> {
        // A store on S3 does not change, so do not ask for its list each time.
        if matches!(self.store, Place::Remote { .. }) {
            return Ok(self.ctx.clone());
        }
        let text = self.store.read(LIST).await?;
        if text != self.text {
            let state = SessionStateBuilder::new_from_existing(self.ctx.state());
            let (catalogs, catalog) = (
                MemoryCatalogProviderList::new(),
                MemoryCatalogProvider::new(),
            );
            catalog.register_schema("public", Arc::new(MemorySchemaProvider::new()))?;
            catalogs.register_catalog("datafusion".into(), Arc::new(catalog));
            let ctx =
                SessionContext::new_with_state(state.with_catalog_list(Arc::new(catalogs)).build());
            let (list, open) = open_parts(&ctx, &self.store, &self.open).await?;
            register(&ctx, &list, &open, "")?;
            // Keep the other tables, such as an Iceberg snapshot.
            let catalog = self.ctx.catalog("datafusion").context("catalog")?;
            for name in catalog.schema("public").context("schema")?.table_names() {
                if !ctx.table_exist(&name)? {
                    ctx.register_table(&name, self.ctx.table_provider(&name).await?)?;
                }
            }
            (self.text, self.open, self.ctx) = (text, open, ctx);
        }
        Ok(self.ctx.clone())
    }
}

/// Add the same data files twice. `iceberg` uses iceberg-rust to plan and read
/// them. `iceberg_files` takes the file list from the snapshot and uses
/// DataFusion's own Parquet reader.
pub async fn add_iceberg(ctx: &SessionContext, metadata: &Path) -> Result<Snapshot> {
    let snapshot = Snapshot::open(metadata).await?;
    ctx.register_table("iceberg", snapshot.provider().await?)?;
    let files = sorted_files(ctx, &snapshot.files).await?;
    ctx.register_table("iceberg_files", files)?;
    Ok(snapshot)
}

/// Run one statement. Values stay separate from the SQL text.
pub async fn query(
    ctx: &SessionContext,
    sql: &str,
    params: &[(String, ScalarValue)],
) -> Result<DataFrame> {
    query_with_options(ctx, sql, params, SQLOptions::new()).await
}

pub(crate) async fn query_with_options(
    ctx: &SessionContext,
    sql: &str,
    params: &[(String, ScalarValue)],
    options: SQLOptions,
) -> Result<DataFrame> {
    let frame = ctx.sql_with_options(sql, options).await?;
    if params.is_empty() {
        return Ok(frame);
    }
    let values = params
        .iter()
        .map(|(name, value)| (name.clone(), value.clone().into()));
    Ok(frame.with_param_values(ParamValues::Map(values.collect()))?)
}

/// Check the store against itself: every total, every step once, and a summary that
/// agrees with the steps. This rebuilds every input. Returns the row count.
pub async fn check(ctx: &SessionContext, list: &PartList) -> Result<usize> {
    let number = async |sql: &str| -> Result<u64> {
        let found = ctx.sql(sql).await?.collect().await?;
        let value = ScalarValue::try_from_array(found[0].column(0), 0)?;
        Ok(value.cast_to(&DataType::UInt64)?.to_string().parse()?)
    };
    let total = |pick: fn(&Manifest) -> u64| -> u64 {
        list.parts.iter().map(|part| pick(&part.manifest)).sum()
    };
    let layout = &list.parts[0].manifest.layout;
    let (key, input) = (quoted(&layout.key()), quoted(&[&layout.shared]));
    let steps = format!("SELECT count(*) FROM (SELECT DISTINCT {key} FROM spans)");
    let inputs = format!("SELECT count({input}) FROM spans");
    let bytes = format!("SELECT coalesce(sum(octet_length({input})), 0) FROM spans");
    for (name, sql, expected) in [
        ("steps", "SELECT count(*) FROM spans", list.rows()),
        ("different steps", &steps, list.rows()),
        ("inputs", &inputs, total(|m| m.inputs)),
        ("bytes of input", &bytes, total(|m| m.input_bytes)),
    ] {
        let found = number(sql).await?;
        ensure!(
            found == expected,
            "Found {found} {name}, expected {expected}"
        );
    }
    let (fields, order) = (quoted(&layout.summary), quoted(&layout.by_time()));
    let sorted = |table| format!("SELECT {fields} FROM {table} ORDER BY {order}");
    let full = ctx.sql(&sorted("spans")).await?.execute_stream().await?;
    let small = ctx.sql(&sorted("summary")).await?.execute_stream().await?;
    let rows = compare(full.map(|batch| Ok(batch?)), small.map(|batch| Ok(batch?))).await?;
    ensure!(rows as u64 == list.rows(), "The summary has {rows} rows");
    Ok(rows)
}

/// Column names can have capitals, so SQL text needs quotes around them.
fn quoted(names: &[impl AsRef<str>]) -> String {
    let names = names.iter().map(|name| format!("\"{}\"", name.as_ref()));
    names.collect::<Vec<_>>().join(", ")
}

/// Rebuild every step in run order and compare every field with the source.
pub async fn verify(
    ctx: &SessionContext,
    source: impl Stream<Item = Result<RecordBatch>> + Unpin,
) -> Result<usize> {
    verify_rows(ctx, &Layout::default(), source).await
}

/// The same for a source whose rows are in the order of this layout.
pub async fn verify_rows(
    ctx: &SessionContext,
    layout: &Layout,
    source: impl Stream<Item = Result<RecordBatch>> + Unpin,
) -> Result<usize> {
    let order = quoted(&layout.by_run());
    let sql = format!("SELECT * FROM spans ORDER BY {order}");
    let ours = ctx.sql(&sql).await?.execute_stream().await?;
    compare(source, ours.map(|batch| Ok(batch?))).await
}

/// Compare two streams of rows whose batches can have different lengths.
pub async fn compare(
    mut left: impl Stream<Item = Result<RecordBatch>> + Unpin,
    mut right: impl Stream<Item = Result<RecordBatch>> + Unpin,
) -> Result<usize> {
    let (mut a, mut b, mut rows) = (None::<RecordBatch>, None::<RecordBatch>, 0);
    loop {
        while a.as_ref().is_none_or(|batch| batch.num_rows() == 0) {
            a = Some(match left.next().await {
                Some(batch) => batch?,
                None => break,
            });
        }
        while b.as_ref().is_none_or(|batch| batch.num_rows() == 0) {
            b = Some(match right.next().await {
                Some(batch) => batch?,
                None => break,
            });
        }
        let rest = |batch: &Option<RecordBatch>| batch.as_ref().map_or(0, |b| b.num_rows());
        let length = rest(&a).min(rest(&b));
        if length == 0 {
            ensure!(
                rest(&a) == rest(&b),
                "One side has more rows after row {rows}"
            );
            return Ok(rows);
        }
        let (Some(x), Some(y)) = (&mut a, &mut b) else {
            bail!("no rows")
        };
        ensure!(
            x.num_columns() == y.num_columns(),
            "The sides have different fields"
        );
        for (i, field) in x.schema().fields().iter().enumerate() {
            ensure!(
                field.name() == y.schema().field(i).name(),
                "Fields are in a different order"
            );
            let [p, q] = [&*x, &*y].map(|side| plain(&side.column(i).slice(0, length)));
            ensure!(
                p? == q?,
                "{} differs in rows {rows} to {}",
                field.name(),
                rows + length
            );
        }
        *x = x.slice(length, x.num_rows() - length);
        *y = y.slice(length, y.num_rows() - length);
        rows += length;
    }
}

/// Text and times have several types that hold the same values.
fn plain(column: &ArrayRef) -> Result<ArrayRef> {
    let kind = match column.data_type() {
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => DataType::LargeUtf8,
        // The store turns seconds and milliseconds into microseconds.
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, _) => {
            let micros = cast(column, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            return Ok(cast(&micros, &DataType::Int64)?);
        }
        DataType::Timestamp(..) => DataType::Int64,
        _ => return Ok(column.clone()),
    };
    Ok(cast(column, &kind)?)
}
