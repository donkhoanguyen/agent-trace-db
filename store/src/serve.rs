//! Answer queries over pipes, so a test can time a warm process like a database server.
//!
//! Each line on stdin is `{"sql": "...", "params": {...}, "format": "tsv"}`. The answer
//! comes back in chunks: a byte count, a new line and the bytes. A count of zero ends
//! the answer. One JSON line with the row count or an error follows. The format `null`
//! runs the whole query but sends no rows, like ClickHouse's `FORMAT Null`.
use anyhow::{Result, bail};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::{SQLOptions, SessionContext};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::Arc;

use crate::{rebuild, tables, tsv};

/// Write this many chunks at once.
const AHEAD: usize = 4;
/// Give one thread about this much text to write.
const CHUNK: usize = 4 << 20;
/// Write shorter text at once. Starting another thread would take longer.
const SMALL: usize = 64 << 10;

#[derive(Deserialize)]
pub struct Request {
    pub sql: String,
    #[serde(skip)]
    pub(crate) options: SQLOptions,
    #[serde(default)]
    pub params: BTreeMap<String, Value>,
    #[serde(default)]
    pub format: Format,
}

#[derive(Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    #[default]
    Tsv,
    Null,
}

/// Each answer uses the newest list of parts and sees no later change.
pub async fn serve(
    store: &mut tables::Live,
    input: impl BufRead,
    mut out: impl Write,
) -> Result<()> {
    for line in input.lines() {
        let status = match answer(store, &line?, &mut out).await {
            Ok(rows) => json!({"rows": rows}),
            Err(error) => json!({"error": format!("{error:#}")}),
        };
        writeln!(out, "0\n{status}")?;
        out.flush()?;
    }
    Ok(())
}

async fn answer(store: &mut tables::Live, line: &str, out: &mut impl Write) -> Result<usize> {
    // This context holds the files of its parts until the answer is complete.
    let ctx = store.latest().await?;
    let mut parts = chunks(&ctx, serde_json::from_str(line)?).await?;
    let mut total = 0;
    while let Some(part) = parts.next().await {
        let (rows, text) = part?;
        total += rows;
        if !text.is_empty() {
            writeln!(out, "{}", text.len())?;
            out.write_all(&text)?;
        }
    }
    Ok(total)
}

/// Run one request. Each item is a row count and the text of those rows, in the order
/// of the answer. A few threads write the text of the next items ahead of the caller.
pub async fn chunks(
    ctx: &SessionContext,
    request: Request,
) -> Result<BoxStream<'static, Result<(usize, Vec<u8>)>>> {
    let mut params = Vec::new();
    for (name, value) in request.params {
        params.push((
            name,
            match value {
                Value::String(text) => ScalarValue::from(text),
                Value::Number(n) if n.is_i64() => ScalarValue::from(n.as_i64()),
                other => bail!("Parameters must be text or whole numbers, not {other}"),
            },
        ));
    }
    let frame = tables::query_with_options(ctx, &request.sql, &params, request.options).await?;
    let silent = request.format == Format::Null;
    let context = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    if !silent && let Some(lines) = rebuild::lines(&plan, context.clone())? {
        return Ok(lines.map_err(Into::into).boxed());
    }
    let batches = execute_stream(plan, context)?.map_err(anyhow::Error::from);
    let parts = batches.map_ok(|batch| futures::stream::iter(cut(batch).map(Ok)));
    let written = parts
        .try_flatten()
        .map(move |part: Result<RecordBatch>| async move {
            let part = part?;
            let (rows, bytes) = (part.num_rows(), tsv::size(&part));
            let write = move || {
                let mut text = Vec::with_capacity(bytes);
                tsv::write_rows(&part, &mut text).map(|()| (rows, text))
            };
            if silent || rows == 0 {
                return Ok((rows, Vec::new()));
            }
            match bytes < SMALL {
                true => write(),
                false => tokio::task::spawn_blocking(write).await?,
            }
        });
    Ok(written.buffered(AHEAD).boxed())
}

/// Cut a large batch, so several threads can write it.
fn cut(batch: RecordBatch) -> impl Iterator<Item = RecordBatch> {
    let rows = batch.num_rows();
    let parts = (tsv::size(&batch) / CHUNK).clamp(1, rows.max(1));
    let step = rows.div_ceil(parts).max(1);
    let starts = (0..rows.max(1)).step_by(step);
    starts.map(move |start| batch.slice(start, step.min(rows - start)))
}
