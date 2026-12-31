//! Stores on S3, stores with other columns, and several clients at once.
mod common;

use anyhow::Result;
use common::steps;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimestampMicrosecondType};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use object_store::{ObjectStoreExt, memory::InMemory};
use std::path::Path;
use std::sync::Arc;
use tracestore::http::{Limits, router};
use tracestore::remote::Place;
use tracestore::storage::{Layout, Manifest, build};
use tracestore::write::{Source, append};
use tracestore::{files, tables};

async fn store(folder: &Path, batches: Vec<RecordBatch>, layout: Layout) -> Result<()> {
    let manifest = Manifest {
        shared_messages: true,
        layout,
        ..Default::default()
    };
    let source = futures::stream::iter(batches.into_iter().map(Ok));
    build(source, folder, manifest).await?;
    Ok(())
}

async fn text(ctx: &SessionContext, sql: &str) -> Result<String> {
    let request = serde_json::from_value(serde_json::json!({ "sql": sql }))?;
    let mut parts = tracestore::serve::chunks(ctx, request).await?;
    let mut out = Vec::new();
    while let Some(part) = parts.next().await {
        out.extend(part?.1);
    }
    Ok(String::from_utf8(out)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_behind_an_object_store_gives_the_same_answers() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    store(&out, steps(20, 256, 300), Layout::default()).await?;
    let client = Arc::new(InMemory::new());
    for file in [
        "steps.parquet",
        "pieces.parquet",
        "summary.parquet",
        "store.json",
    ] {
        let bytes = std::fs::read(out.join(file))?;
        client
            .put(&format!("some/prefix/{file}").into(), bytes.into())
            .await?;
    }
    let (near, far) = (tables::session(), tables::session());
    tables::add_store(&near, &out, "").await?;
    let place = Place::remote(&"s3://bucket/some/prefix/".parse()?, client)?;
    tables::add_place(&far, &place, "").await?;
    for sql in [
        "SELECT * FROM spans ORDER BY trace_id, start_time, span_id",
        "SELECT * FROM summary ORDER BY start_time, trace_id, span_id",
        "SELECT count(*), sum(length(text)) FROM pieces",
        "SELECT span_id FROM spans WHERE has_token(input_messages, 'error') ORDER BY span_id",
    ] {
        let expected = text(&near, sql).await?;
        assert!(!expected.is_empty());
        assert_eq!(expected, text(&far, sql).await?, "{sql}");
    }
    // The whole path is read-only, also for DataFusion's own COPY.
    let copy = "COPY (SELECT 1 AS x) TO 's3://bucket/some/prefix/x.parquet' STORED AS PARQUET";
    assert!(text(&far, copy).await.is_err());
    Ok(())
}

fn attempts() -> RecordBatch {
    let field = |name, kind| Field::new(name, kind, name == "message");
    let schema = Schema::new(vec![
        field("run_id", DataType::Utf8),
        field("step", DataType::UInt64),
        field("model", DataType::Utf8),
        field("message", DataType::Utf8),
    ]);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["1", "1", "1", "2"])),
        // Step 10 comes after step 9, so this must compare numbers and not text.
        Arc::new(UInt64Array::from(vec![1, 9, 10, 1])),
        Arc::new(StringArray::from(vec!["b", "b", "b", "a"])),
        Arc::new(StringArray::from(vec![
            Some("same"),
            None,
            Some("same"),
            Some("same"),
        ])),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

fn attempt_layout() -> Layout {
    serde_json::from_str(
        r#"{"run": "run_id", "order": ["step"], "shared": "message",
            "summary": ["model", "run_id", "step"], "long_text": ["message"]}"#,
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_data_set_without_times_keeps_every_field() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    store(&out, vec![attempts()], attempt_layout()).await?;
    let ctx = tables::session();
    let manifest = Manifest::read(&out)?;
    tables::add_store(&ctx, &out, "").await?;
    assert_eq!(manifest.layout, attempt_layout());
    assert_eq!((manifest.pieces, manifest.piece_uses), (2, 3));
    assert_eq!(
        text(
            &ctx,
            "SELECT count(*) FROM spans WHERE has_token(message, 'same')"
        )
        .await?,
        "3\n"
    );
    let source = futures::stream::iter([Ok(attempts())]);
    assert_eq!(
        tables::verify_rows(&ctx, &manifest.layout, source).await?,
        4
    );
    let found = text(&ctx, "SELECT * FROM spans WHERE run_id = '1' ORDER BY step").await?;
    assert_eq!(found, "1\t1\tb\tsame\n1\t9\tb\t\\N\n1\t10\tb\tsame\n");
    assert_eq!(
        text(&ctx, "SELECT run_id, step FROM summary").await?,
        "2\t1\n1\t1\n1\t9\n1\t10\n"
    );
    Ok(())
}

#[tokio::test]
async fn a_custom_order_can_repeat_its_last_field() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    let mut layout = attempt_layout();
    // Two steps share the same model. Only the complete key must be unique.
    layout.order.push("model".into());
    store(&out, vec![attempts()], layout).await?;
    let ctx = tables::session();
    tables::add_store(&ctx, &out, "").await?;
    let list = tracestore::storage::parts::PartList::read(&out)?;
    assert_eq!(tables::check(&ctx, &list).await?, 4);
    Ok(())
}

#[tokio::test]
async fn times_in_milliseconds_compare_equal_to_the_stored_microseconds() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    let batch = &steps(1, 50, 10)[0];
    let in_millis = |shift: i64| -> Result<RecordBatch> {
        let schema = batch.schema();
        let at = schema.index_of("end_time")?;
        let old = batch.column(at).as_primitive::<TimestampMicrosecondType>();
        let new: TimestampMillisecondArray = old.unary(|micros| micros / 1000 + shift);
        let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
        fields[at] = Arc::new(Field::new("end_time", new.data_type().clone(), true));
        let mut columns = batch.columns().to_vec();
        columns[at] = Arc::new(new);
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns,
        )?)
    };
    store(&out, vec![in_millis(0)?], Layout::default()).await?;
    let ctx = tables::session();
    tables::add_store(&ctx, &out, "").await?;
    let verify = async |shift| {
        let source = futures::stream::iter([in_millis(shift)]);
        tables::verify_rows(&ctx, &Layout::default(), source).await
    };
    assert_eq!(verify(0).await?, 50);
    assert!(verify(1).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_wrong_layout_or_order_is_rejected() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let missing = store(
        &folder.path().join("a"),
        vec![attempts()],
        Layout::default(),
    )
    .await;
    let missing = format!("{:#}", missing.unwrap_err());
    assert!(missing.contains("No trace_id column"), "{missing}");
    let twice = vec![attempts(), attempts()];
    let twice = store(&folder.path().join("b"), twice, attempt_layout()).await;
    assert!(format!("{:#}", twice.unwrap_err()).contains("out of order"));
    let mut number = attempt_layout();
    number.run = "step".into();
    let number = store(&folder.path().join("c"), vec![attempts()], number).await;
    assert!(format!("{:#}", number.unwrap_err()).contains("must be text"));
    Ok(())
}

#[tokio::test]
async fn an_old_store_without_a_layout_still_opens() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    store(&out, steps(2, 64, 10), Layout::default()).await?;
    let path = out.join("store.json");
    let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    json.as_object_mut().unwrap().remove("layout").unwrap();
    std::fs::write(&path, json.to_string())?;
    let list = tables::add_store(&tables::session(), &out, "").await?;
    assert_eq!(list.parts[0].manifest.layout, Layout::default());
    Ok(())
}

fn write(batch: &RecordBatch, path: &Path) -> Result<()> {
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None)?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

#[tokio::test]
async fn a_folder_of_parquet_files_is_read_in_name_order() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    let batches = steps(4, 1000, 10);
    store(&out, batches.clone(), Layout::default()).await?;
    let parts = folder.path().join("parts");
    std::fs::create_dir(&parts)?;
    std::fs::write(parts.join("notes.txt"), "not data")?;
    for (name, rows) in [("b", 100..200), ("a", 0..100)] {
        let path = parts.join(format!("{name}.parquet"));
        write(&batches[0].slice(rows.start, rows.len()), &path)?;
    }
    let source = files::rows(files::list(&parts)?);
    let whole = futures::stream::iter([Ok(batches[0].clone())]);
    assert_eq!(tables::compare(source, whole).await?, 200);
    Ok(())
}

/// Start a server with these limits and return its address.
async fn server(memory: usize, limits: Limits) -> Result<(tempfile::TempDir, String)> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    store(&out, steps(60, 256, 300), Layout::default()).await?;
    let ctx = tables::limited_session(memory)?;
    let live = tables::Live::open(ctx, Place::Local(out)).await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("http://{}/", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, router(live, limits)).await });
    Ok((folder, address))
}

async fn ask(address: &str, sql: &str) -> Result<(u16, String)> {
    let body = serde_json::json!({ "sql": sql }).to_string();
    let reply = reqwest::Client::new()
        .post(address)
        .body(body)
        .send()
        .await?;
    Ok((reply.status().as_u16(), reply.text().await?))
}

#[tokio::test(flavor = "multi_thread")]
async fn many_clients_get_whole_answers_and_errors_have_a_status() -> Result<()> {
    let limits = Limits {
        queries: 2,
        waiting: 100,
    };
    let (_folder, address) = server(1 << 30, limits).await?;
    let sql = "SELECT trace_id, input_messages FROM spans ORDER BY trace_id, start_time";
    let (status, expected) = ask(&address, sql).await?;
    assert_eq!((status, expected.lines().count()), (200, 3000));
    let answers = futures::future::join_all((0..32).map(|_| ask(&address, sql))).await;
    for answer in answers {
        assert_eq!(answer?, (200, expected.clone()));
    }
    for statement in [
        "DROP TABLE spans",
        "SET datafusion.execution.target_partitions = 1",
    ] {
        assert_eq!(ask(&address, statement).await?.0, 400);
    }
    let (status, message) = ask(&address, "SELECT nothing FROM spans").await?;
    assert_eq!(status, 400, "{message}");
    assert_eq!(ask(&address, "SELECT 1").await?, (200, "1\n".into()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_server_refuses_and_then_recovers() -> Result<()> {
    let limits = Limits {
        queries: 1,
        waiting: 1,
    };
    let (_folder, address) = server(1 << 30, limits).await?;
    let slow = "SELECT count(*) FROM spans a JOIN spans b ON a.name <> b.name OR a.name = b.name";
    let answers = futures::future::join_all((0..12).map(|_| ask(&address, slow))).await;
    let codes = answers
        .into_iter()
        .map(|answer| Ok(answer?.0))
        .collect::<Result<Vec<_>>>()?;
    let good = codes.iter().filter(|code| **code == 200).count();
    assert!((1..12).contains(&good), "{codes:?}");
    assert!(codes.iter().all(|code| [200, 503].contains(code)));
    assert_eq!(ask(&address, "SELECT 1").await?.0, 200);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_above_the_memory_limit_fails_and_the_server_survives() -> Result<()> {
    let limits = Limits {
        queries: 2,
        waiting: 10,
    };
    let (_folder, address) = server(100_000, limits).await?;
    for sql in [
        "SELECT input_messages FROM spans ORDER BY trace_id, start_time, span_id",
        "SELECT count(*) FROM spans WHERE has_token(input_messages, 'error')",
    ] {
        let (status, message) = ask(&address, sql).await?;
        assert_eq!(status, 503, "{message}");
    }
    let (status, message) = ask(&address, "SELECT sum(length(input_messages)) FROM spans").await?;
    assert_eq!(status, 503, "{message}");
    assert_eq!(ask(&address, "SELECT 1").await?, (200, "1\n".into()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_server_shows_steps_that_arrive_later() -> Result<()> {
    let limits = Limits {
        queries: 2,
        waiting: 10,
    };
    let (folder, address) = server(1 << 30, limits).await?;
    let sql = "SELECT count(*) FROM spans";
    assert_eq!(ask(&address, sql).await?.1, "3000\n");
    let new = folder.path().join("new.parquet");
    write(&steps(61, 4000, 10)[0].slice(3000, 50), &new)?;
    let source = Source::open(&[new]).await?;
    append(&folder.path().join("store"), &source).await?;
    assert_eq!(ask(&address, sql).await?.1, "3050\n");
    Ok(())
}

#[tokio::test]
async fn a_store_with_other_columns_refuses_an_append() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let out = folder.path().join("store");
    store(&out, vec![attempts()], attempt_layout()).await?;
    let new = folder.path().join("new.parquet");
    write(&attempts(), &new)?;
    let refused = append(&out, &Source::open(&[new]).await?).await;
    assert!(format!("{:#}", refused.unwrap_err()).contains("own column layout"));
    Ok(())
}
