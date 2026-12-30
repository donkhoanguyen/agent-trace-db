//! Made-up steps for the storage and engine tests.
#![allow(dead_code)]
use anyhow::Result;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use std::path::Path;
use std::sync::Arc;
use tracestore::storage::{Manifest, build};

pub const RUNS: usize = 60;
pub const STEPS: usize = 50;

/// What one step sent to the model. Later steps repeat earlier messages.
fn input(run: usize, step: usize, size: usize) -> Option<String> {
    let message = |i: usize| {
        let word = if (run + i).is_multiple_of(41) {
            "an error, twice"
        } else {
            "terror café 東"
        };
        format!(
            "{{\"role\": \"user\", \"n\": [{i}, {}], \"text\": \"{word} \\\"\\n{}\"}}",
            run % 7,
            "x".repeat(size)
        )
    };
    match step % 10 {
        1 => None,
        2 => Some(String::new()),
        3 => Some("plain error text\twith a tab".into()),
        4 => Some("[]".into()),
        // The same message twice, and a branch that drops the middle.
        5 => Some(format!(
            "[{},{} , {}]\n",
            message(0),
            message(0),
            message(step)
        )),
        _ => Some(format!(
            "[{}]",
            (0..=step).map(message).collect::<Vec<_>>().join(", ")
        )),
    }
}

/// Steps in run order. `rows` is the batch length, which must not change any answer.
pub fn steps(runs: usize, rows: usize, size: usize) -> Vec<RecordBatch> {
    let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
    let schema = Arc::new(Schema::new(vec![
        Field::new("session_id", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("operation", DataType::Utf8, false),
        Field::new("model", DataType::Utf8, true),
        Field::new("start_time", micros.clone(), false),
        Field::new("end_time", micros, true),
        Field::new("status_code", DataType::Int32, false),
        Field::new("input_tokens", DataType::Int64, true),
        Field::new("output_tokens", DataType::Int64, true),
        Field::new("input_messages", DataType::Utf8, true),
        Field::new("output_messages", DataType::Utf8, true),
        Field::new("tool_arguments", DataType::Utf8, true),
        Field::new("tool_result", DataType::Utf8, true),
    ]));
    let all: Vec<(usize, usize)> = (0..runs)
        .flat_map(|run| (0..STEPS).map(move |step| (run, step)))
        .collect();
    all.chunks(rows)
        .map(|part| {
            let text = |f: &dyn Fn(usize, usize) -> Option<String>| -> ArrayRef {
                Arc::new(part.iter().map(|(r, s)| f(*r, *s)).collect::<StringArray>())
            };
            let number = |f: &dyn Fn(usize, usize) -> Option<i64>| {
                part.iter().map(|(r, s)| f(*r, *s)).collect::<Int64Array>()
            };
            // Runs overlap in time, so time order differs from run order.
            let start =
                |r: usize, s: usize| 1_769_612_280_000_000 + (s * 977 + r * 13) as i64 * 100_000;
            let times = |f: &dyn Fn(usize, usize) -> Option<i64>| -> ArrayRef {
                Arc::new(
                    number(f)
                        .reinterpret_cast::<datafusion::arrow::datatypes::TimestampMicrosecondType>(
                        ),
                )
            };
            let columns: Vec<ArrayRef> = vec![
                text(&|r, _| Some(format!("session-{}", r / 2))),
                text(&|r, _| Some(format!("{r:04}"))),
                text(&|r, s| Some(format!("{r:04}-{s:04}"))),
                text(&|_, s| Some(format!("step {s}"))),
                text(&|_, s| Some(if s % 2 == 0 { "chat" } else { "execute_tool" }.into())),
                text(&|r, s| (s % 2 == 0).then(|| format!("model-{}", r % 3))),
                times(&|r, s| Some(start(r, s))),
                times(&|r, s| (s % 9 != 0).then(|| start(r, s) + 1234)),
                Arc::new(
                    part.iter()
                        .map(|(_, s)| 1 + i32::from(s % 11 == 0))
                        .collect::<Int32Array>(),
                ),
                Arc::new(number(&|_, s| (s % 2 == 0).then_some(s as i64))),
                Arc::new(number(&|r, _| Some(r as i64))),
                text(&|r, s| input(r, s, size)),
                text(&|_, s| (s % 13 == 0).then(|| "error\\\t'".into())),
                text(&|_, s| (s % 2 == 1).then(|| "{}".into())),
                text(&|_, _| None),
            ];
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        })
        .collect()
}

pub async fn store(rows: Vec<RecordBatch>, out: &Path, shared: bool) -> Result<Manifest> {
    let manifest = Manifest {
        shared_messages: shared,
        ..Default::default()
    };
    build(
        futures::stream::iter(rows.into_iter().map(Ok)),
        out,
        manifest,
    )
    .await
}
