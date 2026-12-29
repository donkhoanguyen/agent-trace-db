mod clickhouse;
mod ingest;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Use the first shard and isolated sample tables.
    #[arg(long, global = true)]
    sample: bool,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Replace both layouts with a verified dataset.
    Ingest { dataset: Dataset },
}

#[derive(Clone, Copy, ValueEnum)]
enum Dataset {
    Exgentic,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let prefix = if cli.sample { "sample" } else { "spans" };
    match cli.command {
        Action::Ingest {
            dataset: Dataset::Exgentic,
        } => ingest::load(prefix, cli.sample),
    }
}
