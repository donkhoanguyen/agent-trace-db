use anyhow::{Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use tracestore::storage::{self, Layout};
use tracestore::write::{self, Source};
use tracestore::{files, http, remote::Place, serve::serve, snapshot::Snapshot, tables, tsv};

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
        /// Skip the word index for this initial build.
        #[arg(long)]
        no_index: bool,
        /// A JSON file that names the run, order, message and summary columns.
        #[arg(long)]
        layout: Option<PathBuf>,
    },
    /// Build missing word indexes for local parts that share messages.
    Index,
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
        /// The Parquet files are in run order. Compare them without reading all into memory.
        #[arg(long)]
        sorted: bool,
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

/// Only a local store can change.
fn local(store: &str) -> Result<&Path> {
    ensure!(
        !store.contains("://"),
        "A store on S3 is read-only. Change a local copy, then upload it"
    );
    Ok(Path::new(store))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Action::Build {
        from,
        whole_inputs,
        no_index,
        layout,
    } = &cli.command
    {
        let out = local(&cli.store)?;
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
            storage::build_with_index(snapshot.rows().await?, out, manifest, !no_index).await?
        } else {
            storage::build_with_index(files::rows(files::list(from)?), out, manifest, !no_index)
                .await?
        };
        println!("{}", serde_json::to_string_pretty(&done)?);
        return Ok(());
    }

    match &cli.command {
        Action::Index => {
            let store = local(&cli.store)?;
            let writer = storage::publish::Writer::open(store).await?;
            ensure!(
                writer.list.shared_messages(),
                "Indexing requires shared messages"
            );
            for (part, folder) in writer.list.parts.iter().zip(writer.list.folders(store)) {
                if !folder.join("words.parquet").try_exists()? {
                    tracestore::search::index::build(&folder, &part.manifest.layout)?;
                    storage::publish::sync_folder(&folder)?;
                }
            }
            return Ok(());
        }
        Action::Append {
            from,
            no_auto_merge,
        } => {
            let store = local(&cli.store)?;
            let source = Source::open(from).await?;
            let done = if *no_auto_merge {
                write::append_only(store, &source).await?
            } else {
                write::append(store, &source).await?
            };
            println!("{}", serde_json::to_string(&done)?);
            return Ok(());
        }
        Action::Compact { below } => {
            let below = below.map(|megabytes| megabytes * 1_000_000);
            let done = write::compact(local(&cli.store)?, below).await?;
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
            tables::add_place(&ctx, &Place::open(path)?, "control_").await?;
        }
        let mut store = tables::Live::open(ctx, Place::open(&cli.store)?).await?;
        let input = std::io::stdin().lock();
        return serve(&mut store, input, std::io::stdout().lock()).await;
    }

    if let Action::Http {
        listen,
        queries,
        waiting,
        memory_mb,
        control,
    } = &cli.command
    {
        ensure!(*memory_mb > 0, "The memory limit must be positive");
        let bytes = memory_mb
            .checked_mul(1 << 20)
            .ok_or_else(|| anyhow::anyhow!("The memory limit is too large"))?;
        let ctx = tables::limited_session(bytes)?;
        if let Some(path) = control {
            tables::add_place(&ctx, &Place::open(path)?, "control_").await?;
        }
        let store = tables::Live::open(ctx, Place::open(&cli.store)?).await?;
        let limits = http::Limits {
            queries: *queries,
            waiting: *waiting,
        };
        return http::listen(store, *listen, limits).await;
    }

    let ctx = tables::session();
    let list = tables::add_place(&ctx, &Place::open(&cli.store)?, "").await?;
    let sql = |text: &str| text.replace("{table}", "spans");
    match cli.command {
        Action::Build { .. }
        | Action::Index
        | Action::Append { .. }
        | Action::Compact { .. }
        | Action::Http { .. }
        | Action::Serve { .. } => unreachable!("handled above"),
        Action::Verify { from, sorted } => {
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
                paths if sorted || list.parts[0].manifest.layout != Layout::default() => {
                    let paths = paths.iter().map(|path| files::list(path));
                    let paths = paths.collect::<Result<Vec<_>>>()?.concat();
                    let layout = &list.parts[0].manifest.layout;
                    tables::verify_rows(&ctx, layout, files::rows(paths)).await?
                }
                paths => write::verify(&ctx, local(&cli.store)?, &list, paths).await?,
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
