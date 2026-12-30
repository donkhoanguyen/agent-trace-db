//! Build small stores from made-up steps and compare them with the source rows.
mod common;

use anyhow::Result;
use common::*;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::sync::Arc;
use tempfile::tempdir;
use tracestore::storage::{INPUT, Manifest, pieces::PieceFile};
use tracestore::tables::{add_store, compare, session};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_field_survives() -> Result<()> {
    let folder = tempdir()?;
    // Include batches that cut runs in half and batches with many runs.
    for (i, rows) in [1, 37, 5000].into_iter().enumerate() {
        let out = folder.path().join(i.to_string());
        let manifest = store(steps(RUNS, rows, 20), &out, true).await?;
        assert_eq!(
            (manifest.rows, manifest.runs),
            ((RUNS * STEPS) as u64, RUNS as u64)
        );
        assert!(manifest.piece_bytes * 5 < manifest.input_bytes);
        let ctx = session();
        add_store(&ctx, &out, "").await?;
        let ours = ctx
            .sql("SELECT * FROM spans ORDER BY trace_id, start_time, span_id")
            .await?;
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
    assert!(
        compare(source(), changed)
            .await
            .unwrap_err()
            .to_string()
            .contains("name differs")
    );
    let short = futures::stream::iter(steps(2, 50, 1).into_iter().map(Ok));
    assert!(
        compare(source(), short)
            .await
            .unwrap_err()
            .to_string()
            .contains("more rows")
    );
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

/// One step for each pair of run ID and input.
fn inputs(rows: &[(&str, &str)]) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for (i, (run, input)) in rows.iter().enumerate() {
        let batch = steps(1, STEPS, 1)[0].slice(i, 1);
        let batch = with_column(&batch, "trace_id", Arc::new(StringArray::from(vec![*run])));
        out.push(with_column(
            &batch,
            INPUT,
            Arc::new(StringArray::from(vec![*input])),
        ));
    }
    out
}

/// Replace one column. Its type and nullability come from the new values.
fn with_column(batch: &RecordBatch, name: &str, values: ArrayRef) -> RecordBatch {
    let at = batch.schema().index_of(name).unwrap();
    let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
    fields[at] = Arc::new(Field::new(name, values.data_type().clone(), true));
    let mut columns = batch.columns().to_vec();
    columns[at] = values;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

async fn column(ctx: &SessionContext, sql: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for batch in ctx.sql(sql).await?.collect().await? {
        let text = cast(batch.column(0), &DataType::Utf8)?;
        out.extend(
            text.as_string::<i32>()
                .iter()
                .map(|value| value.unwrap().to_owned()),
        );
    }
    Ok(out)
}

#[tokio::test]
async fn a_run_stores_each_message_once_and_runs_share_nothing() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let rows = inputs(&[("a", "[1, 2]"), ("a", "[1, 2, 3, 2]"), ("b", "[1, 2]")]);
    let manifest = store(rows, &out, true).await?;
    // `]` is a piece too, so the longer request adds only `, 3`.
    let expected = [
        "a 0 [1", "a 1 , 2", "a 2 ]", "a 3 , 3", "b 4 [1", "b 5 , 2", "b 6 ]",
    ];
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    let sql = "SELECT trace_id || ' ' || CAST(piece_id AS VARCHAR) || ' ' || text
               FROM pieces ORDER BY piece_id";
    assert_eq!(column(&ctx, sql).await?, expected);
    assert_eq!((manifest.pieces, manifest.piece_uses), (7, 11));
    assert_eq!(
        (manifest.inputs, manifest.input_bytes, manifest.piece_bytes),
        (3, 24, 15)
    );
    assert_eq!(Manifest::read(&out)?, manifest);
    Ok(())
}

#[tokio::test]
async fn piece_ranges_can_cross_pages_and_row_groups() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let last = 150_000;
    let numbers: Vec<_> = (0..last).map(|i| i.to_string()).collect();
    let input = format!("[{}]", numbers.join(","));
    store(inputs(&[("a", &input)]), &out, true).await?;
    let file = PieceFile::open(&out.join("pieces.parquet"))?;
    for want in [
        0..1,
        2047..2049,
        65_535..65_537,
        60_000..140_000,
        last - 1..last + 1,
    ] {
        let text = file.read(want.clone())?;
        assert_eq!(text.len() as i64, want.end - want.start);
        for (id, text) in want.zip(text.iter()) {
            let expected = match id {
                0 => "[0".to_owned(),
                id if id == last => "]".to_owned(),
                id => format!(",{id}"),
            };
            assert_eq!(text, Some(expected.as_str()));
        }
    }
    assert_eq!(file.read(5..5)?.len(), 0);
    assert!(file.read(last..last + 2).is_err());
    assert!(file.read(last + 1..last + 2).is_err());
    Ok(())
}

#[tokio::test]
async fn the_control_copy_keeps_whole_inputs() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let manifest = store(steps(4, 50, 1), &out, false).await?;
    assert!(!out.join("pieces.parquet").exists());
    assert_eq!((manifest.pieces, manifest.piece_uses), (0, 0));
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    let ours = ctx
        .sql("SELECT * FROM spans")
        .await?
        .execute_stream()
        .await?;
    let source = futures::stream::iter(steps(4, 50, 1).into_iter().map(Ok));
    assert_eq!(
        compare(source, ours.map(|batch| Ok(batch?))).await?,
        4 * STEPS
    );
    Ok(())
}

#[tokio::test]
async fn missing_keys_and_finer_times_are_rejected() -> Result<()> {
    let folder = tempdir()?;
    let step = steps(1, 1, 1).remove(0);
    let time = |unit| new_null_array(&DataType::Timestamp(unit, None), 1);
    let nanos = Arc::new(TimestampNanosecondArray::from(vec![1_001])) as ArrayRef;
    let none = || Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef;
    for (i, (name, values, message)) in [
        ("trace_id", none(), "trace_id is missing"),
        ("span_id", none(), "span_id is missing"),
        (
            "start_time",
            time(TimeUnit::Microsecond),
            "start_time is missing",
        ),
        (
            "start_time",
            nanos.clone(),
            "start_time is finer than a microsecond",
        ),
        ("end_time", nanos, "end_time is finer than a microsecond"),
    ]
    .into_iter()
    .enumerate()
    {
        let out = folder.path().join(i.to_string());
        let error = store(vec![with_column(&step, name, values)], &out, true).await;
        let error = error.err().map(|error| error.to_string());
        assert!(
            error.as_ref().is_some_and(|e| e.contains(message)),
            "{name}: {error:?}"
        );
        assert!(!out.exists());
    }
    Ok(())
}

#[tokio::test]
async fn utc_times_keep_their_value_and_lose_only_the_zone() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    let step = steps(1, 1, 1).remove(0);
    let micros = 1_769_612_280_123_456;
    let time = TimestampMicrosecondArray::from(vec![micros]).with_timezone("UTC");
    store(
        vec![with_column(&step, "start_time", Arc::new(time))],
        &out,
        true,
    )
    .await?;
    let ctx = session();
    add_store(&ctx, &out, "").await?;
    for table in ["steps", "summary"] {
        let batches = ctx
            .sql(&format!("SELECT start_time FROM {table}"))
            .await?
            .collect()
            .await?;
        let expected = TimestampMicrosecondArray::from(vec![micros]);
        assert_eq!(batches[0].column(0).as_ref(), &expected as &dyn Array);
    }
    Ok(())
}
