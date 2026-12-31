//! Search with the word index, without it and in whole inputs. The answers must match.
mod common;

use anyhow::Result;
use common::*;
use datafusion::prelude::SessionContext;
use std::fs;
use tempfile::tempdir;
use tracestore::tables::{add_store, session};
use tracestore::{search, tsv};

async fn tsv(ctx: &SessionContext, sql: &str) -> Result<String> {
    let mut out = Vec::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        tsv::write_rows(&batch, &mut out)?;
    }
    Ok(String::from_utf8(out)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_search_gives_the_same_steps() -> Result<()> {
    let folder = tempdir()?;
    let [indexed, plain, whole] = ["indexed", "plain", "whole"].map(|n| folder.path().join(n));
    // More than one row group of steps and of pieces.
    let runs = 700;
    store(steps(runs, 512, 3), &indexed, true).await?;
    store(steps(runs, 512, 3), &plain, true).await?;
    store(steps(runs, 512, 3), &whole, false).await?;
    assert!(indexed.join("words.parquet").exists());
    assert!(!whole.join("words.parquet").exists());
    fs::remove_file(plain.join("words.parquet"))?;
    let ctx = session();
    add_store(&ctx, &indexed, "a_").await?;
    add_store(&ctx, &plain, "b_").await?;
    add_store(&ctx, &whole, "c_").await?;

    let any = |word: &str| {
        [
            "input_messages",
            "output_messages",
            "tool_arguments",
            "tool_result",
        ]
        .map(|field| format!("has_token({field}, '{word}')"))
        .join(" OR ")
    };
    let mut filters: Vec<String> = [
        "error", "Error", "erro", "terror", "caf", "role", "plain", "xxx", "49", "nxxx", "absent",
    ]
    .map(any)
    .into();
    filters.extend(
        [
            "has_token(input_messages, 'error') AND has_token(output_messages, 'error')",
            "has_token(input_messages, 'error') AND name <> 'step 13'",
            "has_token(input_messages, 'error') AND trace_id = '0600'",
            "NOT has_token(input_messages, 'error')",
            "has_token(output_messages, 'error') IS NULL",
            "has_token(output_messages, 'error')",
            "has_token(tool_result, 'error')",
            "has_token(input_messages, 'plain') OR step_missing",
        ]
        .map(str::to_owned),
    );
    // One filter names a field that does not exist, to check that errors still arrive.
    let wrong = filters.pop().expect("the last filter");
    assert!(
        tsv(&ctx, &format!("SELECT 1 FROM a_spans WHERE {wrong}"))
            .await
            .is_err()
    );

    let mut found = 0;
    for filter in filters {
        for query in [
            format!(
                "SELECT span_id, start_time FROM t_spans WHERE {filter} ORDER BY start_time DESC, span_id LIMIT 20"
            ),
            format!(
                "SELECT count(*), count(input_messages), max(start_time) FROM t_spans WHERE {filter}"
            ),
            format!("SELECT span_id FROM t_spans WHERE {filter} ORDER BY span_id"),
            format!("SELECT count(*) FROM (SELECT 1 FROM t_spans WHERE {filter} LIMIT 7)"),
            format!(
                "SELECT * FROM t_spans WHERE ({filter}) AND trace_id < '0100' ORDER BY trace_id, start_time LIMIT 30"
            ),
        ] {
            let [a, b, c] =
                ["a_", "b_", "c_"].map(|t| query.replace("t_spans", &format!("{t}spans")));
            let expected = tsv(&ctx, &c).await?;
            assert_eq!(tsv(&ctx, &a).await?, expected, "{a}");
            assert_eq!(tsv(&ctx, &b).await?, expected, "{b}");
            found += expected.lines().count();
        }
    }
    assert!(found > 10_000);

    // The filter became a list of steps, so the plan joins no input.
    let plan = format!("EXPLAIN SELECT span_id FROM a_spans WHERE {}", any("error"));
    let plan = tsv(&ctx, &plan).await?;
    assert!(
        !plan.contains("RebuildExec") && !plan.contains("FilterExec"),
        "{plan}"
    );
    // Words with other characters are refused, as before.
    let bad = "SELECT 1 FROM a_spans WHERE has_token(input_messages, 'a b')";
    assert!(tsv(&ctx, bad).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_can_come_later_but_not_from_another_store() -> Result<()> {
    let folder = tempdir()?;
    let [first, second] = ["first", "second"].map(|name| folder.path().join(name));
    store(steps(5, 50, 3), &first, true).await?;
    store(steps(6, 50, 3), &second, true).await?;
    let index = |store: &std::path::Path| store.join("words.parquet");
    let before = fs::read(index(&first))?;
    fs::remove_file(index(&first))?;
    search::index::build(&first, &Default::default())?;
    assert_eq!(fs::read(index(&first))?, before);
    assert_eq!(
        fs::read_dir(&first)?.count(),
        5,
        "no temporary files are left"
    );
    fs::copy(index(&second), index(&first))?;
    let error = add_store(&session(), &first, "").await.unwrap_err();
    assert!(
        error.to_string().contains("belongs to other data"),
        "{error}"
    );
    Ok(())
}
