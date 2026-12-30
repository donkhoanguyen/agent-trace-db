//! Write a small Iceberg table, build stores from it and ask every design the same questions.
mod common;

use anyhow::{Context, Result};
use common::*;
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_datafusion::IcebergCatalogProvider;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use tempfile::tempdir;
use tracestore::snapshot::Snapshot;
use tracestore::storage::{Manifest, build};
use tracestore::tables::{add_iceberg, add_store, query, session, verify};
use tracestore::tsv;

/// The made-up steps, plus the fields that the saved queries need.
const SOURCE: &str = "SELECT * REPLACE (
        arrow_cast(start_time, 'Timestamp(Microsecond, Some(\"UTC\"))') AS start_time,
        arrow_cast(end_time, 'Timestamp(Microsecond, Some(\"UTC\"))') AS end_time), 'parent' AS parent_span_id,
    CASE WHEN operation = 'execute_tool' THEN 'shell' END AS tool,
    concat('group-', right(session_id, 1)) AS benchmark, session_id = 'session-3' AS session_success,
    CAST(right(trace_id, 2) AS DOUBLE) / 8 AS agent_cost FROM source";

/// Write two data files. The later runs go first, so the reader must sort the files.
async fn iceberg_table(folder: &Path) -> Result<PathBuf> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let rows = steps(RUNS, 512, 20);
    ctx.register_table(
        "source",
        Arc::new(MemTable::try_new(rows[0].schema(), vec![rows])?),
    )?;
    let schema = ctx.sql(SOURCE).await?.schema().as_arrow().clone();
    let warehouse = folder.join("warehouse").display().to_string();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "test",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]),
        )
        .await?;
    let space = NamespaceIdent::new("traces".into());
    catalog.create_namespace(&space, HashMap::new()).await?;
    let table = TableCreation::builder()
        .name("steps".into())
        .schema(arrow_schema_to_schema_auto_assign_ids(&schema)?)
        .build();
    catalog.create_table(&space, table).await?;
    let catalog = Arc::new(catalog);
    ctx.register_catalog(
        "lake",
        Arc::new(IcebergCatalogProvider::try_new(catalog.clone()).await?),
    );
    for half in ["trace_id >= '0030'", "trace_id < '0030'"] {
        let insert = format!("INSERT INTO lake.traces.steps SELECT * FROM ({SOURCE}) WHERE {half}");
        ctx.sql(&insert).await?.collect().await?;
    }
    let table = catalog
        .load_table(&TableIdent::from_strs(["traces", "steps"])?)
        .await?;
    let path = table.metadata_location().context("no metadata file")?;
    Ok(path.strip_prefix("file://").unwrap_or(path).into())
}

/// Describe the same files like ClickHouse does: the metadata leaves out the time zone.
fn without_zone(metadata: &Path) -> Result<PathBuf> {
    let text = std::fs::read_to_string(metadata)?;
    assert_eq!(text.matches("timestamptz").count(), 2);
    let path = metadata.with_file_name("v9.metadata.json");
    std::fs::write(&path, text.replace("timestamptz", "timestamp"))?;
    Ok(path)
}

async fn copy(metadata: &Path, out: &Path, shared: bool) -> Result<Manifest> {
    let snapshot = Snapshot::open(metadata).await?;
    let manifest = Manifest {
        snapshot: snapshot.id,
        shared_messages: shared,
        ..Default::default()
    };
    build(snapshot.rows().await?, out, manifest).await
}

async fn answer(
    ctx: &SessionContext,
    sql: &str,
    params: &[(String, ScalarValue)],
) -> Result<String> {
    let mut out = Vec::new();
    for batch in query(ctx, sql, params).await?.collect().await? {
        tsv::write_rows(&batch, &mut out)?;
    }
    Ok(String::from_utf8(out)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saved_queries_give_the_same_answer_on_every_design() -> Result<()> {
    let folder = tempdir()?;
    let metadata = iceberg_table(folder.path()).await?;
    same_answers(folder.path(), &metadata).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn times_survive_when_the_metadata_leaves_out_the_zone() -> Result<()> {
    let folder = tempdir()?;
    let metadata = without_zone(&iceberg_table(folder.path()).await?)?;
    same_answers(folder.path(), &metadata).await?;
    // ClickHouse's manifests also leave out the zone, so iceberg-rust would compare two
    // types and skip every file. It must get the run filter, but not the time filter.
    let ctx = session();
    add_iceberg(&ctx, &metadata).await?;
    let sql = "EXPLAIN FORMAT INDENT SELECT count(*) FROM iceberg
        WHERE trace_id = '0007' AND start_time >= CAST('2026-01-28' AS TIMESTAMP)";
    let plan = answer(&ctx, sql, &[]).await?;
    let filter = plan.rsplit("predicate:[").next().context("no filter")?;
    let filter = filter.split(']').next().context("no end")?;
    assert!(
        filter.contains("trace_id") && !filter.contains("start_time"),
        "{plan}"
    );
    Ok(())
}

async fn same_answers(folder: &Path, metadata: &Path) -> Result<()> {
    let (shared, whole) = (folder.join("shared"), folder.join("whole"));
    let manifest = copy(metadata, &shared, true).await?;
    assert_eq!(
        (manifest.rows, manifest.runs),
        ((RUNS * STEPS) as u64, RUNS as u64)
    );
    copy(metadata, &whole, false).await?;

    let ctx = session();
    add_store(&ctx, &shared, "").await?;
    add_store(&ctx, &whole, "control_").await?;
    let snapshot = add_iceberg(&ctx, metadata).await?;
    assert_eq!(snapshot.files.len(), 2);
    assert_eq!(verify(&ctx, snapshot.rows().await?).await?, RUNS * STEPS);
    // Both sides of a comparison could lose the same times, so count them as well.
    let ended = (0..STEPS).filter(|step| step % 9 != 0).count() * RUNS;
    for table in ["spans", "iceberg", "iceberg_files", "control_spans"] {
        let found = answer(&ctx, &format!("SELECT count(end_time) FROM {table}"), &[]).await?;
        assert_eq!(found.trim(), ended.to_string(), "{table}");
    }

    let text = |name: &str, value: &str| (name.to_string(), ScalarValue::from(value));
    let limit = |rows: i64| ("limit".to_string(), ScalarValue::from(rows));
    // SQL, small table for this question, values and expected number of rows.
    let window = vec![
        text("start", "2026-01-28 14:58:30"),
        text("end", "2026-01-28 15:03:30"),
    ];
    let cases = [
        (
            include_str!("../queries/full.sql"),
            false,
            vec![text("trace", "0042")],
            STEPS,
        ),
        (
            include_str!("../queries/full.sql"),
            false,
            vec![text("trace", "none")],
            0,
        ),
        (
            include_str!("../queries/trace.sql"),
            false,
            vec![text("trace", "0007")],
            STEPS,
        ),
        (
            include_str!("../queries/sessions.sql"),
            false,
            vec![limit(7)],
            7,
        ),
        (
            include_str!("../queries/stats.sql"),
            false,
            vec![text("op", "chat"), limit(20)],
            3,
        ),
        (
            include_str!("../queries/stats.sql"),
            false,
            vec![text("op", ""), limit(20)],
            4,
        ),
        (
            include_str!("../queries/token.sql"),
            false,
            vec![text("text", "error"), limit(20)],
            20,
        ),
        (
            include_str!("../queries/token.sql"),
            false,
            vec![text("text", "nothing"), limit(20)],
            0,
        ),
        (include_str!("../queries/window.sql"), true, window, 2),
    ];
    for (sql, small, params, rows) in cases {
        let sql = sql.replace("{dimension}", "model");
        let ours = if small { "summary" } else { "spans" };
        let expected = answer(&ctx, &sql.replace("{table}", ours), &params).await?;
        assert_eq!(expected.lines().count(), rows, "{sql}\n{expected}");
        let control = format!("control_{ours}");
        for table in ["iceberg", "iceberg_files", &control] {
            let other = answer(&ctx, &sql.replace("{table}", table), &params).await?;
            assert_eq!(other, expected, "{table}: {sql}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_work_from_build_to_search() -> Result<()> {
    let folder = tempdir()?;
    let metadata = iceberg_table(folder.path()).await?;
    let from = metadata.to_str().context("path")?;
    let store = folder.path().join("store");
    let run = |args: &[&str]| -> Result<Output> {
        let program = env!("CARGO_BIN_EXE_tracestore");
        Ok(Command::new(program)
            .arg("--store")
            .arg(&store)
            .args(args)
            .output()?)
    };
    let lines = |args: &[&str]| -> Result<usize> {
        let output = run(args)?;
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?.lines().count())
    };
    assert!(!run(&["stats"])?.status.success(), "there is no store yet");
    lines(&["build", "--from", from])?;
    assert!(
        !run(&["build", "--from", from])?.status.success(),
        "a store is never overwritten"
    );
    assert_eq!(lines(&["verify", "--from", from])?, 2);
    // One extra line holds the column names.
    assert_eq!(lines(&["trace", "0007"])?, STEPS + 1);
    assert_eq!(lines(&["trace", "0007", "--full"])?, STEPS + 1);
    assert_eq!(lines(&["trace", "none"])?, 1);
    assert_eq!(lines(&["stats", "--by", "tool"])?, 2);
    assert_eq!(lines(&["sessions", "--limit", "5"])?, 6);
    assert_eq!(
        lines(&["window", "2026-01-28 14:58:30", "2026-01-28 15:03:30"])?,
        3
    );
    assert_eq!(lines(&["search", "error", "--limit", "4"])?, 5);
    assert_eq!(
        lines(&["sql", "SELECT count(*) FROM iceberg", "--iceberg", from])?,
        2
    );
    let bad = run(&["search", "two words"])?;
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("one word"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_an_overlapping_iceberg_snapshot_and_retry() -> Result<()> {
    use futures::StreamExt;
    use tracestore::write::{Source, append};

    let folder = tempdir()?;
    let metadata = iceberg_table(folder.path()).await?;
    let out = folder.path().join("store");
    let snapshot = Snapshot::open(&metadata).await?;
    let first = build(
        snapshot.rows().await?.take(1),
        &out,
        Manifest {
            shared_messages: true,
            ..Default::default()
        },
    )
    .await?;
    let source = Source::open(&[metadata]).await?;
    let done = append(&out, &source).await?;
    assert_eq!(done.repeated, first.rows as usize);
    assert_eq!(done.added + done.repeated, RUNS * STEPS);
    assert_eq!(done.parts, 2);
    let retry = append(&out, &source).await?;
    assert_eq!(
        (retry.added, retry.repeated, retry.parts),
        (0, RUNS * STEPS, 2)
    );
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    assert_eq!(verify(&ctx, snapshot.rows().await?).await?, RUNS * STEPS);
    Ok(())
}
