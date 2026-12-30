//! Open a store or an Iceberg snapshot as DataFusion tables.
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext, ident};
use futures::{Stream, StreamExt};
use std::path::Path;
use std::sync::Arc;

use crate::functions;
use crate::rebuild::Spans;
use crate::remote::Place;
use crate::snapshot::Snapshot;
use crate::storage::{
    Layout,
    parts::{LIST, Part, PartList},
};
use crate::union::Union;

pub fn session() -> SessionContext {
    limited_session(None).expect("the default settings are valid")
}

/// `memory` limits the bytes that all queries of this session may reserve together.
/// Sorting, grouping and rebuilding reserve memory. Reading Parquet does not, so the
/// process can use more than this.
pub fn limited_session(memory: Option<usize>) -> Result<SessionContext> {
    let mut config = SessionConfig::new().with_information_schema(true);
    // Check filters first, then decode text only for the rows that match.
    config.options_mut().execution.parquet.pushdown_filters = true;
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(bytes) = memory {
        runtime = runtime.with_memory_limit(bytes, 1.0);
    }
    let ctx = SessionContext::new_with_config_rt(config, runtime.build_arc()?);
    functions::register(&ctx);
    Ok(ctx)
}

async fn parquet(
    ctx: &SessionContext,
    paths: &[String],
    order: &[&str],
) -> Result<Arc<dyn TableProvider>> {
    let state = ctx.state();
    let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_session_config_options(state.config())
        .with_file_sort_order(vec![
            // Column names can have capitals, so do not parse them as SQL.
            order
                .iter()
                .map(|name| ident(*name).sort(true, false))
                .collect(),
        ]);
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
    let steps = parquet(ctx, &url("steps.parquet")?, &layout.by_run()).await?;
    let summary = parquet(ctx, &url("summary.parquet")?, &layout.by_time()).await?;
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
    let spans = Spans::new(steps.clone(), &layout.shared, texts);
    Ok(PartTables {
        spans: Arc::new(spans),
        summary,
        steps: Some(steps),
        pieces: Some(parquet(ctx, &url("pieces.parquet")?, &order).await?),
    })
}

/// Add `{prefix}spans`, `{prefix}summary` and, if the store shares messages,
/// `{prefix}steps` and `{prefix}pieces`. Each table covers every part.
pub async fn add_store(ctx: &SessionContext, store: &Path, prefix: &str) -> Result<PartList> {
    add_place(ctx, &Place::Local(store.into()), prefix).await
}

/// The same for a store in a folder or on S3.
pub async fn add_place(ctx: &SessionContext, store: &Place, prefix: &str) -> Result<PartList> {
    let text = store.read(LIST).await;
    let list = PartList::parse(&text.context("Build the store first")?)?;
    store.register(ctx);
    let mut parts = Vec::with_capacity(list.parts.len());
    for part in &list.parts {
        parts.push(open_part(ctx, store, part).await?);
    }
    let add = |name: &str, tables: Option<Vec<Arc<dyn TableProvider>>>| -> Result<()> {
        if let Some(tables) = tables {
            ctx.register_table(format!("{prefix}{name}"), Arc::new(Union::new(tables)?))?;
        }
        Ok(())
    };
    add(
        "spans",
        parts.iter().map(|p| Some(p.spans.clone())).collect(),
    )?;
    add(
        "summary",
        parts.iter().map(|p| Some(p.summary.clone())).collect(),
    )?;
    add("steps", parts.iter().map(|p| p.steps.clone()).collect())?;
    add("pieces", parts.iter().map(|p| p.pieces.clone()).collect())?;
    Ok(list)
}

/// Add the same data files twice. `iceberg` uses iceberg-rust to plan and read
/// them. `iceberg_files` takes the file list from the snapshot and uses
/// DataFusion's own Parquet reader.
pub async fn add_iceberg(ctx: &SessionContext, metadata: &Path) -> Result<Snapshot> {
    let snapshot = Snapshot::open(metadata).await?;
    ctx.register_table("iceberg", snapshot.provider().await?)?;
    let files = parquet(ctx, &snapshot.files, &Layout::default().by_run()).await?;
    ctx.register_table("iceberg_files", files)?;
    Ok(snapshot)
}

/// Run one statement. Values stay separate from the SQL text.
pub async fn query(
    ctx: &SessionContext,
    sql: &str,
    params: &[(String, ScalarValue)],
) -> Result<DataFrame> {
    let frame = ctx.sql(sql).await?;
    if params.is_empty() {
        return Ok(frame);
    }
    let values = params
        .iter()
        .map(|(name, value)| (name.clone(), value.clone().into()));
    Ok(frame.with_param_values(ParamValues::Map(values.collect()))?)
}

/// Rebuild every row and compare every field with the snapshot. Returns the row count.
pub async fn verify(ctx: &SessionContext, snapshot: &Snapshot) -> Result<usize> {
    verify_rows(ctx, &Layout::default(), snapshot.rows().await?).await
}

/// The same for any source whose rows are in the order of the layout.
pub async fn verify_rows(
    ctx: &SessionContext,
    layout: &Layout,
    source: impl Stream<Item = Result<RecordBatch>> + Unpin,
) -> Result<usize> {
    let sql = format!("SELECT * FROM spans ORDER BY {}", list(&layout.by_run()));
    let ours = ctx.sql(&sql).await?.execute_stream().await?;
    let rows = compare(source, ours.map(|batch| Ok(batch?))).await?;
    let (fields, order) = (list(&layout.summary), list(&layout.by_time()));
    let sorted = |table| format!("SELECT {fields} FROM {table} ORDER BY {order}");
    let full = ctx.sql(&sorted("spans")).await?.execute_stream().await?;
    let small = ctx.sql(&sorted("summary")).await?.execute_stream().await?;
    let short = compare(full.map(|batch| Ok(batch?)), small.map(|batch| Ok(batch?))).await?;
    ensure!(
        short == rows,
        "The summary has {short} rows, expected {rows}"
    );
    Ok(rows)
}

fn list(names: &[impl AsRef<str>]) -> String {
    let names = names.iter().map(|name| format!("\"{}\"", name.as_ref()));
    names.collect::<Vec<_>>().join(", ")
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
