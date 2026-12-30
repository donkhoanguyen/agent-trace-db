use anyhow::{Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use tracestore::{
    files, http, remote::Place, serve::serve, snapshot::Snapshot, storage, tables, tsv,
};

/// Store repeated conversation messages once per run and query them with DataFusion.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Folder that holds the store, or s3://bucket/prefix.
    #[arg(long, global = true, default_value = ".local/store")]
    store: String,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Copy one Iceberg snapshot or sorted Parquet files into a new store.
    Build {
        /// The snapshot's metadata.json file, a Parquet file, or a folder of them.
        /// Steps must be sorted by run.
        #[arg(long)]
        from: PathBuf,
        /// Keep every input whole. Use this copy to measure what sharing messages saves.
        #[arg(long)]
        whole_inputs: bool,
        /// A JSON file that names the run, order, message and summary columns.
        #[arg(long)]
        layout: Option<PathBuf>,
    },
    /// Rebuild every step and compare every field with the snapshot.
    Verify {
        #[arg(long)]
        from: PathBuf,
    },
    /// Print one run in time order.
    Trace {
        id: String,
        /// Include all stored fields and rebuild each input.
        #[arg(long)]
        full: bool,
    },
    /// Count calls, errors and tokens.
    Stats {
        #[arg(long, value_enum, default_value = "model")]
        by: Group,
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
    /// List the most expensive sessions.
    Sessions {
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
    /// Summarize the steps that started in a period. Times are UTC.
    Window { start: String, end: String },
    /// Find the newest steps that contain one whole word.
    Search {
        word: String,
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
    /// Run any SELECT on the tables spans, summary, steps and pieces.
    Sql {
        query: String,
        /// Also open this Iceberg snapshot as the tables iceberg and iceberg_files.
        #[arg(long)]
        iceberg: Option<PathBuf>,
    },
    /// Answer JSON requests over HTTP, for several clients at once.
    Http {
        #[arg(long, default_value = "127.0.0.1:19092")]
        listen: SocketAddr,
        /// Queries that run at the same time. Others wait.
        #[arg(long, default_value_t = 4)]
        queries: usize,
        /// Queries that may wait. The server refuses more.
        #[arg(long, default_value_t = 1024)]
        waiting: usize,
        /// Megabytes that sorting, grouping and rebuilding may use together.
        #[arg(long, default_value_t = 4096)]
        memory_mb: usize,
        /// Another store, with table names that start with `control_`.
        #[arg(long)]
        control: Option<String>,
    },
    /// Answer JSON requests from stdin. The speed test uses this.
    Serve {
        #[arg(long)]
        iceberg: Option<PathBuf>,
        /// Another store, with table names that start with `control_`.
        #[arg(long)]
        control: Option<String>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Group {
    Model,
    Tool,
    Benchmark,
}

async fn show(ctx: &SessionContext, sql: &str, params: &[(&str, ScalarValue)]) -> Result<()> {
    let params: Vec<_> = params
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let mut rows = tables::query(ctx, sql, &params)
        .await?
        .execute_stream()
        .await?;
    let mut out = BufWriter::new(std::io::stdout().lock());
    let mut text = Vec::new();
    tsv::write_header(&rows.schema(), &mut text);
    out.write_all(&text)?;
    while let Some(batch) = rows.next().await {
        text.clear();
        tsv::write_rows(&batch?, &mut text)?;
        out.write_all(&text)?;
    }
    Ok(out.flush()?)
}

/// Iceberg names a snapshot with a metadata.json file. Other sources are Parquet.
fn is_iceberg(path: &Path) -> bool {
    path.extension().is_some_and(|end| end == "json")
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Action::Build {
        from,
        whole_inputs,
        layout,
    } = &cli.command
    {
        ensure!(
            !cli.store.contains("://"),
            "Build the store in a local folder, then copy it"
        );
        let out = Path::new(&cli.store);
        let mut manifest = storage::Manifest {
            source: from.canonicalize()?.display().to_string(),
            shared_messages: !whole_inputs,
            ..Default::default()
        };
        if let Some(path) = layout {
            manifest.layout = serde_json::from_slice(&std::fs::read(path)?)?;
        }
        let done = if is_iceberg(from) {
            let snapshot = Snapshot::open(from).await?;
            manifest.snapshot = snapshot.id;
            storage::build(snapshot.rows().await?, out, manifest).await?
        } else {
            storage::build(files::rows(files::list(from)?), out, manifest).await?
        };
        println!("{}", serde_json::to_string_pretty(&done)?);
        return Ok(());
    }

    let ctx = tables::limited_session(match cli.command {
        Action::Http { memory_mb, .. } => Some(memory_mb << 20),
        _ => None,
    })?;
    let list = tables::add_place(&ctx, &Place::open(&cli.store)?, "").await?;
    let sql = |text: &str| text.replace("{table}", "spans");
    match cli.command {
        Action::Build { .. } => unreachable!("handled above"),
        Action::Verify { from } => {
            let rows = if is_iceberg(&from) {
                let snapshot = Snapshot::open(&from).await?;
                ensure!(
                    list.parts.len() > 1 || snapshot.id == list.parts[0].manifest.snapshot,
                    "The store came from another snapshot"
                );
                tables::verify(&ctx, &snapshot).await?
            } else {
                let source = files::rows(files::list(&from)?);
                tables::verify_rows(&ctx, &list.parts[0].manifest.layout, source).await?
            };
            ensure!(rows as u64 == list.rows(), "Expected {} rows", list.rows());
            println!("All fields match in {rows} steps. The summary matches too.");
            Ok(())
        }
        Action::Trace { id, full } => {
            let text = match full {
                true => include_str!("../queries/full.sql"),
                false => include_str!("../queries/trace.sql"),
            };
            show(&ctx, &sql(text), &[("trace", id.into())]).await
        }
        Action::Stats { by, limit } => {
            let (field, op) = match by {
                Group::Model => ("model", "chat"),
                Group::Tool => ("tool", "execute_tool"),
                Group::Benchmark => ("benchmark", ""),
            };
            let text = sql(include_str!("../queries/stats.sql")).replace("{dimension}", field);
            show(&ctx, &text, &[("op", op.into()), ("limit", limit.into())]).await
        }
        Action::Sessions { limit } => {
            let text = sql(include_str!("../queries/sessions.sql"));
            show(&ctx, &text, &[("limit", limit.into())]).await
        }
        Action::Window { start, end } => {
            let text = include_str!("../queries/window.sql").replace("{table}", "summary");
            show(&ctx, &text, &[("start", start.into()), ("end", end.into())]).await
        }
        Action::Search { word, limit } => {
            let text = sql(include_str!("../queries/token.sql"));
            show(
                &ctx,
                &text,
                &[("text", word.into()), ("limit", limit.into())],
            )
            .await
        }
        Action::Sql { query, iceberg } => {
            if let Some(path) = iceberg {
                tables::add_iceberg(&ctx, &path).await?;
            }
            show(&ctx, &query, &[]).await
        }
        Action::Http {
            listen,
            queries,
            waiting,
            control,
            ..
        } => {
            if let Some(path) = control {
                tables::add_place(&ctx, &Place::open(&path)?, "control_").await?;
            }
            http::listen(ctx, listen, http::Limits { queries, waiting }).await
        }
        Action::Serve { iceberg, control } => {
            if let Some(path) = iceberg {
                tables::add_iceberg(&ctx, &path).await?;
            }
            if let Some(path) = control {
                tables::add_place(&ctx, &Place::open(&path)?, "control_").await?;
            }
            serve(&ctx, std::io::stdin().lock(), std::io::stdout().lock()).await
        }
    }
}
