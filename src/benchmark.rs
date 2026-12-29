use crate::{
    clickhouse::{capture, query},
    explore::{FULL, SESSIONS, STATS, TOKEN, TRACE},
};
use anyhow::{Result, ensure};
use std::time::{SystemTime, UNIX_EPOCH};

const METRICS: &str = include_str!("../sql/metrics.sql");

pub fn run(prefix: &str, runs: u32, scan: bool) -> Result<()> {
    let time = format!("{prefix}_time");
    let trace = format!("{prefix}_trace");
    let run = format!(
        "tracedb-{}/",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    // Choose the same medium-sized trace for every iteration on this dataset.
    let id = query(
        "SELECT trace_id FROM tracedb.{table:Identifier} GROUP BY trace_id
         ORDER BY abs(toInt64(count()) - 40), trace_id LIMIT 1",
        &[("table", &time)],
    )?;
    ensure!(!id.trim().is_empty(), "no traces found");
    eprintln!("Run {run} with trace {}", id.trim());
    let cases = [
        ("metadata", TRACE),
        ("full", FULL),
        ("model", STATS),
        ("sessions", SESSIONS),
        ("token", TOKEN),
    ];
    let mut expected_groups = 0;
    for (workload, sql) in cases {
        let mut layouts = vec![("time", &time), ("trace", &trace)];
        if scan && workload == "token" {
            layouts.push(("trace_scan", &trace));
        }
        expected_groups += layouts.len();
        eprintln!("Running {workload}");
        let mut reference = None;
        for iteration in 0..=runs {
            // Alternate who goes first. Warmup is checked but excluded from query_log metrics.
            layouts.rotate_left(1);
            for &(label, table) in &layouts {
                let params = [
                    ("table", table.as_str()),
                    ("trace", id.trim()),
                    ("text", "error"),
                    ("op", "chat"),
                    ("dimension", "model"),
                    ("limit", "20"),
                ];
                let qid = format!("--query_id={run}{workload}/{label}/{iteration}");
                let mut flags = vec!["--use_query_cache=0", "--use_query_condition_cache=0"];
                if iteration > 0 {
                    flags.push(&qid);
                }
                if label == "trace_scan" {
                    flags.extend([
                        "--use_skip_indexes=0",
                        "--query_plan_direct_read_from_text_index=0",
                    ]);
                }
                let output = capture(sql, &params, &flags)?;
                if let Some(first) = &reference {
                    ensure!(
                        first == &output,
                        "{workload} result mismatch on {label} at iteration {iteration}"
                    );
                } else {
                    ensure!(!output.is_empty(), "empty result for {workload}");
                    reference = Some(output);
                }
            }
        }
    }
    query("SYSTEM FLUSH LOGS", &[])?;
    let rows = query(METRICS, &[("run", &run)])?;
    ensure!(
        rows.lines().count() == expected_groups
            && rows
                .lines()
                .all(|s| s.split('\t').nth(2).and_then(|n| n.parse().ok()) == Some(runs)),
        "missing measurements in system.query_log for {run}"
    );
    println!(
        "workload\tlayout\truns\tmedian_ms\tp95_ms\tmean_rows\tmean_logical_bytes\tmax_memory_bytes"
    );
    print!("{rows}");
    Ok(())
}
