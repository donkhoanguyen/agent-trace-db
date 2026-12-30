//! Answer queries over pipes, so a test can time a warm process like a database server.
//!
//! Each line on stdin is `{"sql": "...", "params": {...}, "format": "tsv"}`. The answer
//! comes back in chunks: a byte count, a new line and the bytes. A count of zero ends
//! the answer. One JSON line with the row count or an error follows. The format `null`
//! runs the whole query but sends no rows, like ClickHouse's `FORMAT Null`.
use anyhow::{Result, bail};
use datafusion::common::ScalarValue;
use datafusion::prelude::{SQLOptions, SessionContext};
use futures::{StreamExt, stream::BoxStream};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

use crate::tables::{self, Live};
use crate::tsv;

#[derive(Deserialize)]
pub struct Request {
    sql: String,
    #[serde(skip)]
    pub(crate) options: SQLOptions,
    #[serde(default)]
    params: BTreeMap<String, Value>,
    #[serde(default)]
    format: Format,
}

#[derive(Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Tsv,
    Null,
}

/// Each answer uses the newest list of parts and sees no later change.
pub async fn serve(store: &mut Live, input: impl BufRead, mut out: impl Write) -> Result<()> {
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

async fn answer(store: &mut Live, line: &str, out: &mut impl Write) -> Result<usize> {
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

/// Run one request. Each item holds a row count and those rows as ready text.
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
    let batches = tables::query_with_options(ctx, &request.sql, &params, request.options)
        .await?
        .execute_stream()
        .await?;
    let silent = request.format == Format::Null;
    Ok(batches
        .map(move |batch| {
            let batch = batch?;
            let mut text = Vec::new();
            if !silent {
                tsv::write_rows(&batch, &mut text)?;
            }
            Ok((batch.num_rows(), text))
        })
        .boxed())
}
