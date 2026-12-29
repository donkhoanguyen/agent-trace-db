use crate::clickhouse::display;
use anyhow::{Result, ensure};
use clap::ValueEnum;

pub const TRACE: &str = include_str!("../sql/queries/trace.sql");
pub const STATS: &str = include_str!("../sql/queries/stats.sql");
pub const SESSIONS: &str = include_str!("../sql/queries/sessions.sql");
pub const TOKEN: &str = include_str!("../sql/queries/token.sql");
const SUBSTRING: &str = include_str!("../sql/queries/substring.sql");

#[derive(Clone, Copy, ValueEnum)]
pub enum Group {
    Model,
    Tool,
    Benchmark,
    Session,
}

pub fn stats(table: &str, group: Group, limit: u32) -> Result<()> {
    let limit = limit.to_string();
    let (dimension, op) = match group {
        Group::Model => ("model", "chat"),
        Group::Tool => ("tool", "execute_tool"),
        Group::Benchmark => ("benchmark", ""),
        Group::Session => return display(SESSIONS, &[("table", table), ("limit", &limit)]),
    };
    display(
        STATS,
        &[
            ("table", table),
            ("limit", &limit),
            ("op", op),
            ("dimension", dimension),
        ],
    )
}

pub fn trace(table: &str, id: &str, full: bool) -> Result<()> {
    ensure!(
        id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected a 32-digit hex trace ID"
    );
    let params = [("table", table), ("trace", &id.to_ascii_lowercase())];
    if full {
        crate::clickhouse::stream(
            "SELECT * FROM tracedb.{table:Identifier} WHERE trace_id = {trace:String}
         ORDER BY start_time, span_id",
            &params,
            "JSONEachRow",
        )
    } else {
        display(TRACE, &params)
    }
}

pub fn search(table: &str, text: &str, token: bool, limit: u32) -> Result<()> {
    ensure!(!text.trim().is_empty(), "search text cannot be blank");
    if token {
        ensure!(
            text.bytes().all(|b| b.is_ascii_alphanumeric()),
            "use one ASCII alphanumeric token, or omit --token for substring search"
        );
    }
    display(
        if token { TOKEN } else { SUBSTRING },
        &[
            ("table", table),
            ("text", text),
            ("limit", &limit.to_string()),
        ],
    )
}
