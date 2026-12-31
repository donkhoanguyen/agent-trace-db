//! Add steps to a store, merge its parts, and stop writers at bad moments.
mod common;

use anyhow::Result;
use common::*;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::compute::{concat_batches, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tracestore::remote::Place;
use tracestore::storage::parts::{LIST, PartList};
use tracestore::storage::{INPUT, Manifest};
use tracestore::tables::{Live, add_store, check, compare, session};
use tracestore::write::{Appended, Source, append, compact};

const ALL: usize = RUNS * STEPS;

/// The steps at these places, in this order, as one batch.
fn pick(places: impl Iterator<Item = usize>) -> RecordBatch {
    let all = steps(RUNS, ALL, 20).remove(0);
    let places: Int64Array = places.map(|place| place as i64).collect();
    take_record_batch(&all, &places).unwrap()
}

fn parquet(path: &Path, batch: &RecordBatch) -> Result<PathBuf> {
    let mut out = ArrowWriter::try_new(File::create(path)?, batch.schema(), None)?;
    out.write(batch)?;
    out.close()?;
    Ok(path.into())
}

async fn add(store: &Path, batch: &RecordBatch) -> Result<Appended> {
    let folder = tempdir()?;
    let path = parquet(&folder.path().join("new.parquet"), batch)?;
    append(store, &Source::open(&[path]).await?).await
}

/// Check every part and compare every field with the first `rows` made-up steps.
async fn holds(store: &Path, runs: usize) -> Result<()> {
    let ctx = session();
    let list = add_store(&ctx, store, "").await?;
    assert_eq!(check(&ctx, &list).await?, runs * STEPS);
    let sql = "SELECT * FROM spans ORDER BY trace_id, start_time, span_id";
    let ours = ctx.sql(sql).await?.execute_stream().await?;
    let source = futures::stream::iter(steps(runs, 100, 20).into_iter().map(Ok));
    let rows = compare(source, ours.map(|batch| Ok(batch?))).await?;
    assert_eq!(rows, runs * STEPS);
    Ok(())
}

async fn count(ctx: &SessionContext, table: &str) -> Result<usize> {
    let sql = format!("SELECT count(*) FROM {table}");
    let found = ctx.sql(&sql).await?.collect().await?;
    Ok(found[0].column(0).as_primitive::<Int64Type>().value(0) as usize)
}

/// Every file in the store except the empty lock files.
fn files(store: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut folders = vec![store.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => folders.push(path),
                false if path.extension().is_some_and(|end| end == "lock") => {}
                false => out.push(path.strip_prefix(store).unwrap().display().to_string()),
            }
        }
    }
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steps_in_any_order_become_the_same_store_as_a_fresh_build() -> Result<()> {
    for shared in [true, false] {
        let folder = tempdir()?;
        let (out, fresh) = (folder.path().join("store"), folder.path().join("fresh"));
        let whole = store(steps(RUNS, 512, 20), &fresh, shared).await?;
        // Every run starts in the first build and continues in three later batches.
        store(vec![pick((0..ALL).step_by(4))], &out, shared).await?;
        for batch in 1..4 {
            let places = (0..ALL).filter(|place| place % 4 == batch);
            let done = add(&out, &pick(places.rev())).await?;
            assert_eq!(
                (done.added, done.repeated, done.parts),
                (ALL / 4, 0, batch + 1)
            );
        }
        holds(&out, RUNS).await?;
        assert!(out.join("steps.parquet").exists());

        if shared {
            // Each part numbers its own pieces from zero. Leave one part unindexed.
            fs::remove_file(out.join("words.parquet"))?;
            let ctx = session();
            add_store(&ctx, &out, "").await?;
            add_store(&ctx, &fresh, "fresh_").await?;
            let read = |prefix| {
                format!(
                    "SELECT span_id FROM {prefix}spans WHERE has_token(input_messages, 'error')                  OR has_token(output_messages, 'error') ORDER BY span_id"
                )
            };
            let ours = ctx.sql(&read("")).await?.execute_stream().await?;
            let other = ctx.sql(&read("fresh_")).await?.execute_stream().await?;
            assert!(compare(ours.map(|b| Ok(b?)), other.map(|b| Ok(b?))).await? > 0);
        }

        let done = compact(&out, None).await?;
        assert_eq!((done.merged, done.parts), (4, 1));
        holds(&out, RUNS).await?;
        let list = PartList::read(&out)?;
        let part = &list.parts[0];
        let expected = Manifest {
            source: part.manifest.source.clone(),
            ..whole
        };
        assert_eq!(part.manifest, expected);
        let mut names = vec![part.file(LIST), LIST.into()];
        names.extend(["steps.parquet", "summary.parquet"].map(|name| part.file(name)));
        if shared {
            names.push(part.file("pieces.parquet"));
            names.push(part.file("words.parquet"));
        }
        names.sort();
        assert_eq!(files(&out), names, "The old files must be gone");

        // Even the numbers of the pieces are the same.
        let ctx = session();
        add_store(&ctx, &out, "").await?;
        add_store(&ctx, &fresh, "fresh_").await?;
        for table in ["steps", "pieces"]
            .into_iter()
            .take(if shared { 2 } else { 0 })
        {
            let read = |prefix| {
                let order = if table == "steps" {
                    "trace_id, start_time, span_id"
                } else {
                    "piece_id"
                };
                format!("SELECT * FROM {prefix}{table} ORDER BY {order}")
            };
            let ours = ctx.sql(&read("")).await?.execute_stream().await?;
            let other = ctx.sql(&read("fresh_")).await?.execute_stream().await?;
            assert!(compare(ours.map(|b| Ok(b?)), other.map(|b| Ok(b?))).await? > 0);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_step_is_never_counted_twice() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(4, 50, 20), &out, true).await?;
    // Half of these steps are stored already, and one of the new ones comes twice.
    let batch = pick((100..300).chain([250]));
    let done = add(&out, &batch).await?;
    assert_eq!((done.added, done.repeated, done.parts), (100, 101, 2));
    // Sending the same batch again changes nothing. A writer that lost its answer can retry.
    let before = fs::read(out.join(LIST))?;
    let done = add(&out, &batch).await?;
    assert_eq!((done.added, done.repeated, done.part), (0, 201, None));
    assert_eq!(fs::read(out.join(LIST))?, before);
    holds(&out, 6).await?;

    // The same key with other content is refused, and so is the rest of its batch.
    let all = pick(290..310);
    for (name, values) in [
        (
            "name",
            Arc::new(datafusion::arrow::array::StringArray::from(vec![
                "other";
                20
            ])) as ArrayRef,
        ),
        (
            INPUT,
            Arc::new(datafusion::arrow::array::StringArray::from(vec!["[1]"; 20])),
        ),
        ("start_time", {
            let later = Int64Array::from(vec![1_769_612_280_000_000; 20]);
            datafusion::arrow::compute::cast(
                &later,
                all.column_by_name("start_time").unwrap().data_type(),
            )?
        }),
    ] {
        let mut columns = all.columns().to_vec();
        columns[all.schema().index_of(name)?] = values;
        let changed = RecordBatch::try_new(all.schema(), columns)?;
        let error = format!("{:#}", add(&out, &changed).await.unwrap_err());
        assert!(error.contains("other content"), "{error}");
        // The same holds for two versions inside one new batch.
        let new = [pick(400..401), changed.slice(15, 1), pick(305..306)];
        let error = concat_batches(&all.schema(), &new)?;
        let error = format!("{:#}", add(&out, &error).await.unwrap_err());
        assert!(error.contains(&format!("different {name}")), "{error}");
    }
    assert_eq!(fs::read(out.join(LIST))?, before);
    holds(&out, 6).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_reader_keeps_its_files_and_its_answers() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 20), &out, true).await?;
    let mut live = Live::open(session(), Place::Local(out.clone())).await?;
    let first = live.latest().await?;
    add(&out, &pick(100..200)).await?;
    let second = live.latest().await?;
    assert_eq!(count(&first, "spans").await?, 100);
    assert_eq!(count(&second, "spans").await?, 200);

    // A result that is half read when the merge starts must still end well.
    let sql = "SELECT * FROM spans ORDER BY trace_id, start_time, span_id";
    let mut half = second.sql(sql).await?.execute_stream().await?;
    let mut rows = half.next().await.unwrap()?.num_rows();
    let done = compact(&out, None).await?;
    assert_eq!((done.cleaned.deleted, done.cleaned.in_use), (0, 2));
    while let Some(batch) = half.next().await {
        rows += batch?.num_rows();
    }
    assert_eq!(rows, 200);
    assert_eq!(count(&first, "summary").await?, 100);
    let third = live.latest().await?;
    assert_eq!(count(&third, "spans").await?, 200);
    drop((first, second, half));
    let done = compact(&out, None).await?;
    assert_eq!(
        (done.part, done.cleaned.deleted, done.cleaned.in_use),
        (None, 2, 0)
    );
    assert_eq!(count(&third, "spans").await?, 200);
    holds(&out, 4).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_and_merges_at_the_same_time_lose_nothing() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, 50, 20), &out, true).await?;
    let mut tasks = Vec::new();
    for run in 1..13 {
        let out = out.clone();
        tasks.push(tokio::spawn(async move {
            add(&out, &pick(run * STEPS..(run + 1) * STEPS))
                .await
                .map(|_| ())
        }));
        if run % 3 == 0 {
            let out = folder.path().join("store");
            tasks.push(tokio::spawn(async move {
                compact(&out, None).await.map(|_| ())
            }));
        }
    }
    // A reader sees whole batches only, and never fewer than before.
    let mut live = Live::open(session(), Place::Local(out.clone())).await?;
    let mut last = 0;
    while tasks.iter().any(|task| !task.is_finished()) {
        let ctx = live.latest().await?;
        let rows = count(&ctx, "spans").await?;
        assert!(rows >= last && rows % STEPS == 0, "{last} then {rows}");
        assert_eq!(count(&ctx, "summary").await?, rows);
        last = rows;
    }
    for task in tasks {
        task.await??;
    }
    holds(&out, 13).await
}

/// Stop real writers at many moments. The store must hold all of the batch or nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_writer_leaves_a_store_that_works() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 20), &out, true).await?;
    let new = parquet(&folder.path().join("new.parquet"), &pick(100..ALL))?;
    let (mut before, mut after) = (0, 0);
    for round in 0..60 {
        let mut command = Command::new(env!("CARGO_BIN_EXE_tracestore"));
        command.arg("--store").arg(&out);
        // Merge once the steps have arrived.
        match after > 0 && round % 2 == 0 {
            true => command.arg("compact"),
            false => command.arg("append").arg("--from").arg(&new),
        };
        let mut child = command.stdout(std::process::Stdio::null()).spawn()?;
        std::thread::sleep(Duration::from_millis(2 * round));
        child.kill()?;
        child.wait()?;
        let ctx = session();
        let list = add_store(&ctx, &out, "").await?;
        let rows = check(&ctx, &list).await?;
        assert!(rows == 100 && after == 0 || rows == ALL, "{rows}");
        match rows == ALL {
            true => after += 1,
            false => before += 1,
        }
    }
    assert!(before > 0, "No writer was stopped early");
    // The next writer needs no repair, and removes what the stopped ones left.
    append(&out, &Source::open(&[new]).await?).await?;
    compact(&out, None).await?;
    holds(&out, RUNS).await?;
    let list = PartList::read(&out)?;
    assert_eq!((list.parts.len(), files(&out).len()), (1, 6));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_from_a_stopped_writer_are_ignored_and_then_removed() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(2, 50, 20), &out, true).await?;
    // Stopped while it wrote a part, after it renamed the part, and during the new list.
    fs::create_dir_all(out.join("parts/1.partial"))?;
    fs::write(out.join("parts/1.partial/steps.parquet"), "PAR1")?;
    store(steps(4, 50, 20), &out.join("parts/2"), true).await?;
    fs::write(out.join("store.json.new"), "{\"version\"")?;
    holds(&out, 2).await?;
    let done = add(&out, &pick(100..200)).await?;
    assert_eq!((done.parts, done.cleaned.deleted), (2, 2));
    assert_eq!(files(&out).len(), 10);
    holds(&out, 4).await
}

#[tokio::test]
async fn a_merge_can_leave_large_parts_alone() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(20, 50, 20), &out, true).await?;
    for run in 20..23 {
        add(&out, &pick(run * STEPS..(run + 1) * STEPS)).await?;
    }
    let size = |name: &str| fs::metadata(out.join(name)).unwrap().len();
    let large = size("steps.parquet") + size("pieces.parquet") + size("summary.parquet");
    let done = compact(&out, Some(large)).await?;
    assert_eq!((done.merged, done.parts), (3, 2));
    holds(&out, 23).await?;
    fs::create_dir(out.join("notes"))?;
    fs::write(out.join("notes/run"), "keep")?;
    fs::write(out.join("source.parquet"), "keep")?;
    compact(&out, None).await?;
    assert_eq!(fs::read(out.join("source.parquet"))?, b"keep");
    assert_eq!(fs::read(out.join("notes/run"))?, b"keep");
    holds(&out, 23).await
}

#[tokio::test]
async fn new_steps_need_the_fields_of_the_store() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, 50, 20), &out, true).await?;
    let new = pick(50..100);
    let keep: Vec<_> = (1..new.num_columns()).collect();
    let error = add(&out, &new.project(&keep)?).await.unwrap_err();
    assert!(error.to_string().contains("no field session_id"), "{error}");
    // Another column order and another text type are fine.
    let turned: Vec<_> = (0..new.num_columns()).rev().collect();
    add(&out, &new.project(&turned)?).await?;
    let ctx = session();
    let list = add_store(&ctx, &out, "").await?;
    assert_eq!(check(&ctx, &list).await?, 100);
    let kind = ctx
        .table("spans")
        .await?
        .schema()
        .field(0)
        .data_type()
        .clone();
    assert!(matches!(kind, DataType::Utf8 | DataType::Utf8View));
    holds(&out, 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_merges_keep_the_original_reader_and_every_step() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, STEPS, 20), &out, true).await?;
    let old = session();
    add_store(&old, &out, "").await?;
    let mut tasks = Vec::new();
    for run in 1..25 {
        let out = out.clone();
        let rows = pick(run * STEPS..(run + 1) * STEPS);
        tasks.push(tokio::spawn(async move { add(&out, &rows).await }));
    }
    let mut merges = 0;
    for task in tasks {
        merges += task.await??.merges;
    }
    assert_eq!(merges, 6);
    let list = PartList::read(&out)?;
    assert_eq!(list.parts.len(), 1);
    assert_eq!(count(&old, "spans").await?, STEPS);
    assert!(out.join("steps.parquet").exists());
    drop(old);
    holds(&out, 25).await?;
    let fresh = folder.path().join("fresh");
    let built = store(steps(25, 512, 20), &fresh, true).await?;
    let merged = &list.parts[0].manifest;
    assert_eq!(
        merged,
        &Manifest {
            source: merged.source.clone(),
            ..built
        }
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_automatic_merge_does_not_fail_the_append() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, STEPS, 20), &out, true).await?;
    for run in 1..4 {
        add(&out, &pick(run * STEPS..(run + 1) * STEPS)).await?;
    }
    let lock = out.join("compact.lock");
    fs::remove_file(&lock)?;
    fs::create_dir(&lock)?;
    let batch = pick(4 * STEPS..5 * STEPS);
    let done = add(&out, &batch).await?;
    assert_eq!((done.added, done.parts, done.merges), (STEPS, 5, 0));
    holds(&out, 5).await?;
    fs::remove_dir(lock)?;
    let retry = add(&out, &batch).await?;
    assert_eq!((retry.added, retry.parts, retry.merges), (0, 1, 1));
    holds(&out, 5).await
}

#[tokio::test]
async fn manual_mode_preserves_parts_until_compact() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, STEPS, 20), &out, true).await?;
    for run in 1..5 {
        let rows = pick(run * STEPS..(run + 1) * STEPS);
        let path = parquet(&folder.path().join("batch.parquet"), &rows)?;
        let status = Command::new(env!("CARGO_BIN_EXE_tracestore"))
            .arg("--store")
            .arg(&out)
            .args(["append", "--no-auto-merge", "--from"])
            .arg(path)
            .stdout(std::process::Stdio::null())
            .status()?;
        assert!(status.success());
    }
    assert_eq!(PartList::read(&out)?.parts.len(), 5);
    assert_eq!(compact(&out, None).await?.merged, 5);
    holds(&out, 5).await
}

/// The answers of a few searches, as text.
async fn searches(ctx: &SessionContext) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for word in ["error", "plain", "49", "Error", "absent"] {
        let any = [INPUT, "output_messages", "tool_arguments", "tool_result"]
            .map(|field| format!("has_token({field}, '{word}')"))
            .join(" OR ");
        for sql in [
            format!(
                "SELECT span_id, start_time FROM spans WHERE {any}
                 ORDER BY start_time DESC, span_id LIMIT 20"
            ),
            format!("SELECT span_id, {INPUT} FROM spans WHERE {any} ORDER BY span_id"),
            format!("SELECT count(*) FROM spans WHERE {any}"),
        ] {
            let mut text = Vec::new();
            for batch in ctx.sql(&sql).await?.collect().await? {
                tracestore::tsv::write_rows(&batch, &mut text)?;
            }
            out.push(String::from_utf8(text)?);
        }
    }
    Ok(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_merge_indexes_the_new_part_and_keeps_every_search_right() -> Result<()> {
    let folder = tempdir()?;
    let out = folder.path().join("store");
    store(steps(1, STEPS, 20), &out, true).await?;
    let mut before = None;
    for runs in 2..=6 {
        let done = add(&out, &pick((runs - 1) * STEPS..runs * STEPS)).await?;
        let expected = match runs {
            5 => (1, 1),
            6 => (0, 2),
            runs => (0, runs),
        };
        assert_eq!((done.merges, done.parts), expected);
        for part in PartList::read(&out)?.folders(&out) {
            assert!(part.join("words.parquet").exists(), "{}", part.display());
        }
        // A store that keeps inputs whole has no index and never searches pieces.
        let whole = folder.path().join(format!("whole-{runs}"));
        store(steps(runs, 512, 20), &whole, false).await?;
        let control = session();
        add_store(&control, &whole, "").await?;
        let expected = searches(&control).await?;
        assert!(expected[1].lines().count() > 10);
        let ctx = session();
        add_store(&ctx, &out, "").await?;
        assert_eq!(searches(&ctx).await?, expected, "{runs} runs");
        // A reader that opened the four parts still finds the same steps after the merge.
        match runs {
            4 => before = Some((ctx, expected)),
            5 => {
                let (old, expected) = before.take().expect("opened with four parts");
                assert_eq!(searches(&old).await?, expected);
            }
            _ => {}
        }
    }
    Ok(())
}
