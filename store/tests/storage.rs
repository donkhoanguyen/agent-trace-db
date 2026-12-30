//! Build small stores from made-up steps and compare them with the source rows.
mod common;

use anyhow::Result;
use common::*;
use datafusion::arrow::array::*;
use futures::StreamExt;
use std::sync::Arc;
use tempfile::tempdir;
use tracestore::tables::{add_store, compare, session};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_field_survives() -> Result<()> {
    let folder = tempdir()?;
    // Include batches that cut runs in half and batches with many runs.
    for (i, rows) in [1, 37, 5000].into_iter().enumerate() {
        let out = folder.path().join(i.to_string());
        let manifest = store(steps(RUNS, rows, 20), &out, true).await?;
        assert_eq!((manifest.rows, manifest.runs), ((RUNS * STEPS) as u64, RUNS as u64));
        assert!(manifest.piece_bytes * 5 < manifest.input_bytes);
        let ctx = session();
        add_store(&ctx, &out, "").await?;
        let ours = ctx.sql("SELECT * FROM spans ORDER BY trace_id, start_time, span_id").await?;
        let ours = ours.execute_stream().await?.map(|batch| Ok(batch?));
        let source = futures::stream::iter(steps(RUNS, 100, 20).into_iter().map(Ok));
        assert_eq!(compare(source, ours).await?, RUNS * STEPS);
    }
    Ok(())
}

#[tokio::test]
async fn compare_finds_one_changed_value_and_a_missing_row() -> Result<()> {
    let source = || futures::stream::iter(steps(3, 7, 1).into_iter().map(Ok));
    assert_eq!(compare(source(), source()).await?, 3 * STEPS);
    let mut changed = steps(3, 50, 1);
    let mut columns = changed[1].columns().to_vec();
    let mut names: Vec<_> = columns[3].as_string::<i32>().iter().flatten().collect();
    names[49] = "other";
    columns[3] = Arc::new(StringArray::from(names));
    changed[1] = RecordBatch::try_new(changed[1].schema(), columns)?;
    let changed = futures::stream::iter(changed.into_iter().map(Ok));
    assert!(compare(source(), changed).await.unwrap_err().to_string().contains("name differs"));
    let short = futures::stream::iter(steps(2, 50, 1).into_iter().map(Ok));
    assert!(compare(source(), short).await.unwrap_err().to_string().contains("more rows"));
    Ok(())
}

#[tokio::test]
async fn a_bad_source_never_leaves_a_finished_store() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let mut rows = steps(4, 50, 1);
    rows.swap(1, 2);
    let error = store(rows, &out, true).await.unwrap_err();
    assert!(error.to_string().contains("out of order"), "{error}");
    assert!(!out.exists());
    assert!(add_store(&session(), &out, "").await.is_err());
    // The next build must not overwrite the failed one or a finished one.
    assert!(store(steps(1, 50, 1), &out, true).await.is_err());
    let good = folder.path().join("good");
    store(steps(1, 50, 1), &good, true).await?;
    assert!(store(steps(1, 50, 1), &good, true).await.is_err());
    Ok(())
}
