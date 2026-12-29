use crate::clickhouse::{ROOT, query};
use anyhow::{Context, Result, ensure};
use std::{fs::File, process::Command, time::Instant};

fn verify(table: &str, expected: &str) -> Result<()> {
    let actual = query(
        "SELECT count(), uniqExact(session_id), uniqExact((trace_id, span_id)), sum(length(input_messages))
         FROM tracedb.{table:Identifier}", &[("table", table)])?;
    ensure!(
        actual.trim() == expected,
        "unexpected counts for {table}: {actual}expected {expected}"
    );
    Ok(())
}

// Keep the old table readable until its replacement passes validation.
fn publish(new: &str, name: &str) -> Result<()> {
    let params = [("new", new), ("name", name)];
    if query("EXISTS TABLE tracedb.{name:Identifier}", &params)?.trim() == "1" {
        query(
            "EXCHANGE TABLES tracedb.{new:Identifier} AND tracedb.{name:Identifier}",
            &params,
        )?;
        query("DROP TABLE tracedb.{new:Identifier} SYNC", &params)?;
    } else {
        query(
            "RENAME TABLE tracedb.{new:Identifier} TO tracedb.{name:Identifier}",
            &params,
        )?;
    }
    Ok(())
}

pub fn load(prefix: &str, sample: bool) -> Result<()> {
    let start = Instant::now();
    let lock = File::create(format!("{ROOT}/.local/ingest.lock"))
        .context("run scripts/setup-clickhouse")?;
    lock.try_lock().context("another ingest in progress")?;
    query("CREATE DATABASE IF NOT EXISTS tracedb", &[])?;
    let manifest = include_str!("../datasets/exgentic.sha256");
    let shards = if sample { 1 } else { 9 };
    let expected = if sample {
        "15093\t150\t15093\t246142585"
    } else {
        "626278\t10573\t626278\t20898018014"
    };
    let input = format!("{ROOT}/.local/input");
    for line in manifest.lines().take(shards) {
        let (hash, file) = line.split_once("  ").unwrap();
        let output = Command::new("sha256sum")
            .current_dir(&input)
            .arg(file)
            .output()
            .context("check sha256sum and run scripts/fetch-exgentic")?;
        ensure!(
            output.status.success() && output.stdout.starts_with(hash.as_bytes()),
            "{file} missing or corrupt, run scripts/fetch-exgentic"
        );
    }
    let time = format!("{prefix}_time_loading");
    let trace = format!("{prefix}_trace_loading");
    for (table, order) in [
        (&time, include_str!("../sql/by_time.sql")),
        (&trace, include_str!("../sql/by_trace.sql")),
    ] {
        let params = [("table", table.as_str())];
        query(
            "DROP TABLE IF EXISTS tracedb.{table:Identifier} SYNC",
            &params,
        )?;
        query(
            &format!("{}\n{order}", include_str!("../sql/spans.sql")),
            &params,
        )?;
        if table == &time {
            for line in manifest.lines().take(shards) {
                let (_, file) = line.split_once("  ").unwrap();
                eprintln!("Importing {file}");
                query(
                    include_str!("../sql/import.sql"),
                    &[("table", table), ("shard", file)],
                )?;
            }
        } else {
            eprintln!("Reordering spans and indexing payloads");
            query(include_str!("../sql/text_index.sql"), &params)?;
            query(
                include_str!("../sql/reorder.sql"),
                &[("table", table), ("source", &time)],
            )?;
        }
        query("OPTIMIZE TABLE tracedb.{table:Identifier} FINAL", &params)?;
        verify(table, expected)?;
        eprintln!(
            "Verified {table} after {:.1}s",
            start.elapsed().as_secs_f64()
        );
    }
    publish(&time, &format!("{prefix}_time"))?;
    publish(&trace, &format!("{prefix}_trace"))?;
    Ok(())
}
