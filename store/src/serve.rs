//! Answer queries over pipes, so a test can time a warm process like a database server.
//!
//! Each line on stdin is `{"sql": "...", "params": {...}, "format": "tsv"}`. The answer
//! comes back in chunks: a byte count, a new line and the bytes. A count of zero ends
//! the answer. One JSON line with the row count or an error follows. The format `null`
//! runs the whole query but sends no rows, like ClickHouse's `FORMAT Null`.
use anyhow::{Result, bail};
use datafusion::common::ScalarValue;
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

use crate::tables::{self, Live};
use crate::tsv;

#[derive(Deserialize)]
struct Request {
    sql: String,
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
    let request: Request = serde_json::from_str(line)?;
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
    let mut stream = tables::query(&ctx, &request.sql, &params)
        .await?
        .execute_stream()
        .await?;
    let mut rows = 0;
    let mut text = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        rows += batch.num_rows();
        if request.format == Format::Null || batch.num_rows() == 0 {
            continue;
        }
        text.clear();
        tsv::write_rows(&batch, &mut text)?;
        writeln!(out, "{}", text.len())?;
        out.write_all(&text)?;
    }
    Ok(rows)
}
