use anyhow::{Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use tracestore::write::{self, Source};
use tracestore::{serve::serve, snapshot::Snapshot, storage, tables, tsv};

/// Store repeated conversation messages once per run and query them with DataFusion.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// Folder that holds the store.
    #[arg(long, global = true, default_value = ".local/store")]
    store: PathBuf,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Copy one Iceberg snapshot into a new store.
    Build {
        /// The snapshot's metadata.json file. Steps must be sorted by run.
        #[arg(long)]
        from: PathBuf,
        /// Keep every input whole. Use this copy to measure what sharing messages saves.
        #[arg(long)]
        whole_inputs: bool,
    },
    /// Add new steps as one more part. They can come in any order.
    Append {
        /// Leave all merging to the compact command.
        #[arg(long)]
        no_auto_merge: bool,
        /// Parquet files, or one Iceberg metadata.json file. The fields must match the store.
        #[arg(long, required = true, num_args = 1..)]
        from: Vec<PathBuf>,
    },
    /// Merge parts into one. Queries and appends can continue.
    Compact {
        /// Merge only the parts that are smaller than this many megabytes.
        #[arg(long)]
        below: Option<u64>,
    },
    /// Check that all parts agree with their totals and hold no step twice.
    Verify {
        /// Also compare every field with the source. Name one Iceberg metadata.json file,
        /// or all Parquet files that the store came from.
        #[arg(long, num_args = 1..)]
        from: Vec<PathBuf>,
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
    /// Answer JSON requests from stdin. The speed test uses this.
    Serve {
        #[arg(long)]
        iceberg: Option<PathBuf>,
        /// Another store, with table names that start with `control_`.
        #[arg(long)]
        control: Option<PathBuf>,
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

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Action::Build { from, whole_inputs } = &cli.command {
        let snapshot = Snapshot::open(from).await?;
        let manifest = storage::Manifest {
            source: from.canonicalize()?.display().to_string(),
            snapshot: snapshot.id,
            shared_messages: !whole_inputs,
            ..Default::default()
        };
        let done = storage::build(snapshot.rows().await?, &cli.store, manifest).await?;
        println!("{}", serde_json::to_string_pretty(&done)?);
        return Ok(());
    }

    match &cli.command {
        Action::Append {
            from,
            no_auto_merge,
        } => {
            let source = Source::open(from).await?;
            let done = if *no_auto_merge {
                write::append_only(&cli.store, &source).await?
            } else {
                write::append(&cli.store, &source).await?
            };
            println!("{}", serde_json::to_string(&done)?);
            return Ok(());
        }
        Action::Compact { below } => {
            let below = below.map(|megabytes| megabytes * 1_000_000);
            let done = write::compact(&cli.store, below).await?;
            println!("{}", serde_json::to_string(&done)?);
            return Ok(());
        }
        _ => {}
    }

    if let Action::Serve { iceberg, control } = &cli.command {
        let ctx = tables::session();
        if let Some(path) = iceberg {
            tables::add_iceberg(&ctx, path).await?;
        }
        if let Some(path) = control {
            tables::add_store(&ctx, path, "control_").await?;
        }
        let mut store = tables::Live::open(ctx, &cli.store).await?;
        let input = std::io::stdin().lock();
        return serve(&mut store, input, std::io::stdout().lock()).await;
    }

    let ctx = tables::session();
    let list = tables::add_store(&ctx, &cli.store, "").await?;
    let sql = |text: &str| text.replace("{table}", "spans");
    match cli.command {
        Action::Build { .. }
        | Action::Append { .. }
        | Action::Compact { .. }
        | Action::Serve { .. } => unreachable!("handled above"),
        Action::Verify { from } => {
            let rows = tables::check(&ctx, &list).await?;
            println!("All {rows} steps agree with the totals and the summary.");
            if from.is_empty() {
                return Ok(());
            }
            // One snapshot is in run order already. Read other sources into memory first.
            let compared = match from.as_slice() {
                [path] if path.extension().is_some_and(|end| end == "json") => {
                    let snapshot = Snapshot::open(path).await?;
                    tables::verify(&ctx, snapshot.rows().await?).await?
                }
                paths => write::verify(&ctx, &cli.store, &list, paths).await?,
            };
            ensure!(
                compared == rows,
                "Compared {compared} steps, expected {rows}"
            );
            println!("All fields match the source in {rows} steps.");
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
    }
}
