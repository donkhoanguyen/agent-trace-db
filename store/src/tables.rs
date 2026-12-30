//! Open a store or an Iceberg snapshot as DataFusion tables.
use anyhow::{Result, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext, col};
use futures::{Stream, StreamExt};
use std::path::Path;
use std::sync::Arc;

use crate::functions;
use crate::rebuild::{RebuildLast, Spans};
use crate::search::Search;
use crate::snapshot::Snapshot;
use crate::storage::{Manifest, SUMMARY, pieces::PieceFile};

const BY_RUN: [&str; 3] = ["trace_id", "start_time", "span_id"];
const BY_TIME: [&str; 3] = ["start_time", "trace_id", "span_id"];

pub fn session() -> SessionContext {
    let mut config = SessionConfig::new().with_information_schema(true);
    // Check filters first, then decode text only for the rows that match.
    config.options_mut().execution.parquet.pushdown_filters = true;
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(RebuildLast))
        .build();
    let ctx = SessionContext::new_with_state(state);
    functions::register(&ctx);
    ctx
}

async fn parquet(
    ctx: &SessionContext,
    paths: &[String],
    order: [&str; 3],
) -> Result<Arc<dyn TableProvider>> {
    let state = ctx.state();
    let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
        .with_session_config_options(state.config())
        .with_file_sort_order(vec![order.map(|name| col(name).sort(true, false)).to_vec()]);
    let paths = paths
        .iter()
        .map(ListingTableUrl::parse)
        .collect::<Result<_, _>>()?;
    let config = ListingTableConfig::new_with_multi_paths(paths).with_listing_options(options);
    let table = ListingTable::try_new(config.infer_schema(&state).await?)?;
    let cache = ctx.runtime_env().cache_manager.get_file_statistic_cache();
    Ok(Arc::new(table.with_cache(cache)))
}

/// Add `{prefix}spans`, `{prefix}summary` and, if the store shares messages,
/// `{prefix}steps` and `{prefix}pieces`.
pub async fn add_store(ctx: &SessionContext, store: &Path, prefix: &str) -> Result<Manifest> {
    let manifest = Manifest::read(store)?;
    let store = store.canonicalize()?;
    let file = |name: &str| store.join(format!("{name}.parquet"));
    let url = |name: &str| vec![file(name).display().to_string()];
    let steps = parquet(ctx, &url("steps"), BY_RUN).await?;
    let summary = parquet(ctx, &url("summary"), BY_TIME).await?;
    ctx.register_table(format!("{prefix}summary"), summary)?;
    if !manifest.shared_messages {
        ctx.register_table(format!("{prefix}spans"), steps)?;
        return Ok(manifest);
    }
    let order = ["trace_id", "piece_id", "text"];
    let pieces = parquet(ctx, &url("pieces"), order).await?;
    ctx.register_table(format!("{prefix}pieces"), pieces)?;
    let pieces = Arc::new(PieceFile::open(&file("pieces"))?);
    let search = Search::open(&store, pieces.clone())?;
    let spans = Spans::new(steps.clone(), pieces, search);
    ctx.register_table(format!("{prefix}steps"), steps)?;
    ctx.register_table(format!("{prefix}spans"), Arc::new(spans))?;
    Ok(manifest)
}

/// Add the same data files twice. `iceberg` uses iceberg-rust to plan and read
/// them. `iceberg_files` takes the file list from the snapshot and uses
/// DataFusion's own Parquet reader.
pub async fn add_iceberg(ctx: &SessionContext, metadata: &Path) -> Result<Snapshot> {
    let snapshot = Snapshot::open(metadata).await?;
    ctx.register_table("iceberg", snapshot.provider().await?)?;
    let files = parquet(ctx, &snapshot.files, BY_RUN).await?;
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
    let sql = "SELECT * FROM spans ORDER BY trace_id, start_time, span_id";
    let ours = ctx.sql(sql).await?.execute_stream().await?;
    let rows = compare(snapshot.rows().await?, ours.map(|batch| Ok(batch?))).await?;
    let fields = SUMMARY.join(", ");
    let sorted =
        |table| format!("SELECT {fields} FROM {table} ORDER BY start_time, trace_id, span_id");
    let full = ctx.sql(&sorted("spans")).await?.execute_stream().await?;
    let small = ctx.sql(&sorted("summary")).await?.execute_stream().await?;
    let short = compare(full.map(|batch| Ok(batch?)), small.map(|batch| Ok(batch?))).await?;
    ensure!(
        short == rows,
        "The summary has {short} rows, expected {rows}"
    );
    Ok(rows)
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
        DataType::Timestamp(..) => DataType::Int64,
        _ => return Ok(column.clone()),
    };
    Ok(cast(column, &kind)?)
}
