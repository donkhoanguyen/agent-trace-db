//! Stores with several parts.
mod common;

use anyhow::Result;
use common::*;
use futures::StreamExt;
use std::fs;
use tempfile::tempdir;
use tracestore::storage::Manifest;
use tracestore::storage::parts::{LIST, Part, PartList, ROOT};
use tracestore::tables::{add_store, compare, session};

/// Every step, one per batch, so a test can deal them out to parts.
fn single_steps(runs: usize) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    steps(runs, 1, 20)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_of_parts_reads_as_one_store() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let mut parts = Vec::new();
    // Every run has steps in all three parts.
    for part in 0..3 {
        let rows = single_steps(RUNS).into_iter().enumerate();
        let rows = rows.filter(|(i, _)| i % 3 == part).map(|(_, row)| row);
        let name = format!("parts/{part}");
        let manifest = store(rows.collect(), &out.join(&name), true).await?;
        parts.push(Part {
            folder: name,
            manifest,
        });
    }
    let list = PartList {
        version: 2,
        generation: 1,
        parts,
    };
    fs::write(out.join(LIST), serde_json::to_vec(&list)?)?;
    let ctx = session();
    assert_eq!(add_store(&ctx, &out, "").await?, list);
    assert_eq!(list.rows(), (RUNS * STEPS) as u64);
    let sql = "SELECT * FROM spans ORDER BY trace_id, start_time, span_id";
    let ours = ctx.sql(sql).await?.execute_stream().await?;
    let source = futures::stream::iter(steps(RUNS, 100, 20).into_iter().map(Ok));
    assert_eq!(compare(source, ours.map(|b| Ok(b?))).await?, RUNS * STEPS);
    Ok(())
}

#[tokio::test]
async fn a_store_without_a_list_is_one_part() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 1), &out, true).await?;
    let list = PartList::read(&out)?;
    assert_eq!(list.parts[0].folder, ROOT);
    assert_eq!(list.parts[0].manifest, Manifest::read(&out)?);
    fs::write(out.join(LIST), r#"{"version": 9}"#)?;
    let error = format!("{:#}", PartList::read(&out).unwrap_err());
    assert!(error.contains("Unknown store version 9"), "{error}");
    Ok(())
}
