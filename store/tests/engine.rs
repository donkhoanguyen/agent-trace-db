//! Ask a small store questions and compare the answers with whole inputs.
mod common;

use anyhow::Result;
use common::*;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::io::Cursor;
use tempfile::tempdir;
use tracestore::remote::Place;
use tracestore::serve::serve;
use tracestore::tables::{Live, add_store, compare, session};
use tracestore::tsv;

async fn tsv(ctx: &SessionContext, sql: &str) -> String {
    let mut out = Vec::new();
    for batch in ctx.sql(sql).await.unwrap().collect().await.unwrap() {
        tsv::write_rows(&batch, &mut out).unwrap();
    }
    String::from_utf8(out).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answers_match_a_store_with_whole_inputs() -> Result<()> {
    let folder = tempdir()?;
    let (shared, whole) = (folder.path().join("shared"), folder.path().join("whole"));
    store(steps(RUNS, 512, 20), &shared, true).await?;
    store(steps(RUNS, 512, 20), &whole, false).await?;
    let ctx = session();
    add_store(&ctx, &shared, "").await?;
    add_store(&ctx, &whole, "control_").await?;
    for (rows, query) in [
        (Some(50), "SELECT * FROM {t}spans WHERE trace_id = '0007' ORDER BY start_time, span_id"),
        (Some(0), "SELECT * FROM {t}spans WHERE trace_id = 'none'"),
        (Some(1), "SELECT input_messages FROM {t}spans WHERE span_id = '0031-0040'"),
        (Some(5), "SELECT input_messages, trace_id FROM {t}spans WHERE trace_id = '0003' ORDER BY span_id LIMIT 5"),
        (Some(1), "SELECT count(*), sum(length(input_messages)), count(input_messages) FROM {t}spans"),
        (None, "SELECT span_id FROM {t}spans WHERE input_messages LIKE '%error%' ORDER BY span_id"),
        (Some(300), "SELECT span_id FROM {t}spans WHERE input_messages IS NULL ORDER BY span_id"),
        (Some(20), "SELECT span_id, start_time FROM {t}spans WHERE has_token(input_messages, 'error')
              OR has_token(output_messages, 'error') ORDER BY start_time DESC, span_id LIMIT 20"),
        (Some(3), "SELECT model, count(*), p99_exact(CAST(end_time AS BIGINT) - CAST(start_time AS BIGINT))
              FROM {t}spans WHERE operation = 'chat' GROUP BY model ORDER BY model"),
        (Some(3000), "SELECT * FROM {t}summary ORDER BY start_time, trace_id, span_id"),
    ] {
        let ours = tsv(&ctx, &query.replace("{t}", "")).await;
        assert_eq!(ours, tsv(&ctx, &query.replace("{t}", "control_")).await, "{query}");
        assert!(rows.is_none_or(|rows| ours.lines().count() == rows), "{query}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_inputs_come_back_in_several_batches() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    // The run needs about 60 MB of input text, but its messages take 2.5 MB.
    store(steps(1, 10, 50_000), &out, true).await?;
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    let batches = ctx
        .sql("SELECT input_messages FROM spans")
        .await?
        .collect()
        .await?;
    assert!(batches.len() > 1);
    let source = futures::stream::iter(steps(1, 50, 50_000).into_iter().map(Ok));
    let ours = ctx
        .sql("SELECT * FROM spans")
        .await?
        .execute_stream()
        .await?;
    assert_eq!(compare(source, ours.map(|batch| Ok(batch?))).await?, STEPS);
    Ok(())
}

#[tokio::test]
async fn plans_rebuild_only_when_asked_and_keep_run_order() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(RUNS, 512, 5), &out, true).await?;
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    let plan = |sql: &'static str| {
        let ctx = ctx.clone();
        async move { tsv(&ctx, &format!("EXPLAIN FORMAT INDENT {sql}")).await }
    };
    let short =
        plan("SELECT count(*), sum(input_tokens) FROM spans WHERE operation = 'chat'").await;
    assert!(!short.contains("RebuildExec"), "{short}");
    let full =
        plan("SELECT * FROM spans WHERE trace_id = '0007' ORDER BY start_time, span_id").await;
    assert!(full.contains("RebuildExec"), "{full}");
    assert!(!full.contains("SortExec"), "{full}");
    // One run is one sorted stream. Splitting and merging it again only costs time.
    for step in ["SortPreservingMergeExec", "RepartitionExec"] {
        assert!(!full.contains(step), "{full}");
    }
    // Several streams need the merge. It must see piece numbers, not joined inputs.
    let all = plan("SELECT * FROM spans ORDER BY trace_id, start_time, span_id LIMIT 3").await;
    let place = |name: &str| all.find(name).unwrap_or(usize::MAX);
    assert!(
        place("RebuildExec") < place("SortPreservingMergeExec"),
        "{all}"
    );
    Ok(())
}

#[tokio::test]
async fn serve_frames_answers_and_survives_errors() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 1), &out, true).await?;
    let mut live = Live::open(session(), Place::Local(out.clone())).await?;
    let requests = r#"{"sql": "SELECT count(*) FROM spans WHERE trace_id = $t", "params": {"t": "0001"}}
{"sql": "SELECT nonsense"}
{"sql": "SELECT * FROM spans", "format": "null"}
"#;
    let mut answer = Vec::new();
    serve(&mut live, Cursor::new(requests), &mut answer).await?;
    let answer = String::from_utf8(answer)?;
    let lines: Vec<_> = answer.lines().collect();
    assert_eq!(lines[..4], ["3", "50", "0", r#"{"rows":1}"#]);
    assert_eq!(lines[4], "0");
    assert!(lines[5].contains("error"));
    assert_eq!(lines[6..], ["0", r#"{"rows":100}"#]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn long_answers_keep_their_order() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 50_000), &out, true).await?;
    let mut live = Live::open(session(), Place::Local(out)).await?;
    // Several threads write this answer of more than 100 MB.
    let sql = "SELECT * FROM spans ORDER BY trace_id, start_time, span_id";
    let mut answer = Vec::new();
    serve(
        &mut live,
        Cursor::new(format!("{{\"sql\": \"{sql}\"}}\n")),
        &mut answer,
    )
    .await?;
    let (mut rest, mut text, mut chunks) = (&answer[..], Vec::new(), 0);
    loop {
        let end = rest.iter().position(|b| *b == b'\n').unwrap();
        let length: usize = str::from_utf8(&rest[..end])?.parse()?;
        rest = &rest[end + 1..];
        if length == 0 {
            break;
        }
        text.extend_from_slice(&rest[..length]);
        rest = &rest[length..];
        chunks += 1;
    }
    assert_eq!(rest, b"{\"rows\":100}\n");
    assert!(chunks > 4);
    let mut expected = Vec::new();
    for batch in steps(2, 50, 50_000) {
        tsv::write_rows(&batch, &mut expected)?;
    }
    assert!(text == expected);
    Ok(())
}
