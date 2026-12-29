use anyhow::{Context, Result, bail};
use std::process::Command;

pub const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// Use the same native client and parameters as the SQL examples.
/// Only static SQL goes into --query. ClickHouse binds values on the server.
fn client(sql: &str, params: &[(&str, &str)]) -> Command {
    let mut ch = Command::new(format!("{ROOT}/scripts/ch"));
    ch.args(["--query", sql]);
    for (key, value) in params {
        ch.arg(format!("--param_{key}={value}"));
    }
    ch
}

pub fn display(sql: &str, params: &[(&str, &str)]) -> Result<()> {
    stream(sql, params, "TabSeparatedWithNames")
}

pub fn stream(sql: &str, params: &[(&str, &str)], format: &str) -> Result<()> {
    let status = client(sql, params)
        .arg(format!("--format={format}"))
        .status()
        .context("starting scripts/ch")?;
    anyhow::ensure!(status.success(), "ClickHouse failed");
    Ok(())
}

pub fn query(sql: &str, params: &[(&str, &str)]) -> Result<String> {
    capture(sql, params, &[])
}

pub fn capture(sql: &str, params: &[(&str, &str)], flags: &[&str]) -> Result<String> {
    let result = client(sql, params)
        .args(flags)
        .arg("--format=TabSeparated")
        .output()
        .context("starting scripts/ch")?;
    if !result.status.success() {
        bail!(
            "ClickHouse failed (is scripts/ch server running?)\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    Ok(String::from_utf8(result.stdout)?)
}
