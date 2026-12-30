//! Answer queries over pipes, so a test can time a warm process like a database server.
//!
//! Each line on stdin is `{"sql": "...", "params": {...}, "format": "tsv"}`. The answer
//! comes back in chunks: a byte count, a new line and the bytes. A count of zero ends
//! the answer. One JSON line with the row count or an error follows. The format `null`
//! runs the whole query but sends no rows, like ClickHouse's `FORMAT Null`.
use anyhow::{Result, bail};
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

use crate::{tables, tsv};

/// Write this many chunks at once.
const AHEAD: usize = 4;
/// Give one thread about this much text to write.
const CHUNK: usize = 4 << 20;
/// Write shorter text at once. Starting another thread would take longer.
const SMALL: usize = 64 << 10;

#[derive(Deserialize)]
pub struct Request {
    pub sql: String,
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

pub async fn serve(ctx: &SessionContext, input: impl BufRead, mut out: impl Write) -> Result<()> {
    for line in input.lines() {
        let status = match answer(ctx, &line?, &mut out).await {
            Ok(rows) => json!({"rows": rows}),
            Err(error) => json!({"error": format!("{error:#}")}),
        };
        writeln!(out, "0\n{status}")?;
        out.flush()?;
    }
    Ok(())
}

async fn answer(ctx: &SessionContext, line: &str, out: &mut impl Write) -> Result<usize> {
    let mut answer = chunks(ctx, serde_json::from_str(line)?).await?;
    let mut rows = 0;
    while let Some((count, text)) = answer.try_next().await? {
        rows += count;
        if !text.is_empty() {
            writeln!(out, "{}", text.len())?;
            out.write_all(&text)?;
        }
    }
    Ok(rows)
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
    let frame = tables::query(ctx, &request.sql, &params).await?;
    let silent = request.format == Format::Null;
    let batches = frame.execute_stream().await?.map_err(anyhow::Error::from);
    let parts = batches.map_ok(|batch| futures::stream::iter(cut(batch).map(Ok)));
    let written = parts.try_flatten().map(move |part: Result<RecordBatch>| async move {
        let part = part?;
        let (rows, bytes) = (part.num_rows(), size(&part));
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

/// About how many bytes of text these rows hold.
fn size(batch: &RecordBatch) -> usize {
    let column = |column: &ArrayRef| match column.data_type() {
        DataType::Utf8 => {
            let ends = column.as_string::<i32>().value_offsets();
            (ends[ends.len() - 1] - ends[0]) as usize
        }
        // The low 32 bits of a view hold the length of its text.
        DataType::Utf8View => {
            let views = column.as_string_view().views().iter();
            views.map(|view| *view as u32 as usize).sum()
        }
        _ => 8 * column.len(),
    };
    batch.columns().iter().map(column).sum()
}

/// Cut a large batch, so several threads can write it.
fn cut(batch: RecordBatch) -> impl Iterator<Item = RecordBatch> {
    let rows = batch.num_rows();
    let parts = (size(&batch) / CHUNK).clamp(1, rows.max(1));
    let step = rows.div_ceil(parts).max(1);
    let starts = (0..rows.max(1)).step_by(step);
    starts.map(move |start| batch.slice(start, step.min(rows - start)))
}
