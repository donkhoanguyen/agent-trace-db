mod clickhouse;
mod explore;
mod ingest;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Use the first shard and isolated sample tables.
    #[arg(long, global = true)]
    sample: bool,
    /// Physical ordering for read commands.
    #[arg(long, global = true, value_enum, default_value = "trace")]
    layout: Layout,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Summarize model calls, tool calls, benchmarks or most expensive sessions.
    Stats {
        #[arg(long, value_enum, default_value = "model")]
        by: explore::Group,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Print one trace in chronological order.
    Trace {
        id: String,
        /// Stream the stored payloads and metadata as JSON lines.
        #[arg(long)]
        full: bool,
    },
    /// Search payloads for a literal, case-sensitive substring.
    Search {
        text: String,
        /// Match one whole token using the text index on the trace layout.
        #[arg(long)]
        token: bool,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// Replace both layouts with a verified dataset.
    Ingest { dataset: Dataset },
}

#[derive(Clone, Copy, ValueEnum)]
enum Layout {
    Time,
    Trace,
}

#[derive(Clone, Copy, ValueEnum)]
enum Dataset {
    Exgentic,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let prefix = if cli.sample { "sample" } else { "spans" };
    let layout = match cli.layout {
        Layout::Time => "time",
        Layout::Trace => "trace",
    };
    let table = format!("{prefix}_{layout}");
    match cli.command {
        Action::Stats { by, limit } => explore::stats(&table, by, limit),
        Action::Trace { id, full } => explore::trace(&table, &id, full),
        Action::Search { text, token, limit } => explore::search(&table, &text, token, limit),
        Action::Ingest {
            dataset: Dataset::Exgentic,
        } => ingest::load(prefix, cli.sample),
    }
}
