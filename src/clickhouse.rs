use anyhow::{Context, Result, bail};
use std::process::Command;

pub const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// Use the same native client and parameters as the SQL examples.
/// Only static SQL goes into --query. ClickHouse binds values on the server.
pub fn query(sql: &str, params: &[(&str, &str)]) -> Result<String> {
    let mut ch = Command::new(format!("{ROOT}/scripts/ch"));
    ch.args(["--format=TabSeparated", "--query", sql]);
    for (key, value) in params {
        ch.arg(format!("--param_{key}={value}"));
    }
    let result = ch.output().context("starting scripts/ch")?;
    if !result.status.success() {
        bail!(
            "ClickHouse failed (is scripts/ch server running?)\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    Ok(String::from_utf8(result.stdout)?)
}
