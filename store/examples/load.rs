//! A test helper: send a list of HTTP queries from several clients at once.
//!
//! stdin has one JSON line per query: `{"name", "url", "body", "digest"}`. A digest is
//! optional. With one, the answer must match. The clients take the next line when their
//! last answer is complete. stdout gets one JSON line per query, in the same order, and
//! a last line with the total time.
use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::io::BufRead;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

#[derive(Deserialize)]
struct Query {
    name: String,
    url: String,
    body: String,
    digest: Option<String>,
}

struct Found {
    digest: String,
    bytes: usize,
    first_ms: f64,
}

async fn ask(client: &reqwest::Client, query: &Query, start: Instant) -> Result<Found> {
    let request = client.post(&query.url).body(query.body.clone());
    let mut reply = request.send().await?;
    if reply.status() != 200 {
        let (status, text) = (reply.status(), reply.text().await?);
        anyhow::bail!("{status} {}", text.chars().take(200).collect::<String>());
    }
    let first_ms = start.elapsed().as_secs_f64() * 1000.0;
    let (mut hash, mut bytes) = (DefaultHasher::new(), 0);
    while let Some(part) = reply.chunk().await? {
        hash.write(&part);
        bytes += part.len();
    }
    let digest = format!("{:016x}", hash.finish());
    if query.digest.as_ref().is_some_and(|want| *want != digest) {
        anyhow::bail!("WRONG ANSWER");
    }
    Ok(Found {
        digest,
        bytes,
        first_ms,
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let clients: usize = std::env::args()
        .nth(1)
        .context("Usage: load CLIENTS")?
        .parse()?;
    let queries = std::io::stdin().lock().lines();
    let queries: Vec<Query> = queries
        .map(|line| Ok(serde_json::from_str(&line?)?))
        .collect::<Result<_>>()?;
    let (queries, next) = (Arc::new(queries), Arc::new(AtomicUsize::new(0)));
    let begin = Instant::now();
    let tasks = (0..clients).map(|_| {
        let (queries, next) = (queries.clone(), next.clone());
        tokio::spawn(async move {
            // Each client keeps its own connection, like a separate program.
            let http = reqwest::Client::new();
            let mut lines = Vec::new();
            loop {
                let at = next.fetch_add(1, Relaxed);
                let Some(query) = queries.get(at) else {
                    return lines;
                };
                let start = Instant::now();
                let found = ask(&http, query, start).await;
                let ms = start.elapsed().as_secs_f64() * 1000.0;
                let line = match found {
                    Ok(found) => serde_json::json!({"name": query.name, "ms": ms,
                        "first_ms": found.first_ms, "bytes": found.bytes, "digest": found.digest}),
                    Err(error) => serde_json::json!({"name": query.name, "ms": ms,
                        "error": format!("{error:#}")}),
                };
                lines.push((at, line));
            }
        })
    });
    let mut lines: Vec<(usize, serde_json::Value)> = Vec::new();
    for task in tasks.collect::<Vec<_>>() {
        lines.extend(task.await?);
    }
    let seconds = begin.elapsed().as_secs_f64();
    lines.sort_by_key(|(at, _)| *at);
    for (_, line) in lines {
        println!("{line}");
    }
    println!("{}", serde_json::json!({"seconds": seconds}));
    Ok(())
}
