//! The list of parts. One file, `store.json`, names every part that a reader may use.
//!
//! A part is one complete folder: `steps.parquet`, `pieces.parquet`, `summary.parquet`
//! and any index over them. A part never changes after it is in the list. Piece numbers
//! belong to one part. One run may have steps in several parts.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

use super::Manifest;

/// The file that names every part. A reader needs no folder listing.
pub const LIST: &str = "store.json";
/// The folder name of a store from before parts, whose files are in the store itself.
pub const ROOT: &str = ".";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Part {
    /// Where the files are, seen from the store: `.` or `parts/<name>`.
    pub folder: String,
    /// The same facts as the part's own `store.json`, so opening reads one list.
    pub manifest: Manifest,
}

impl Part {
    /// The path of one of its files, seen from the store.
    pub fn file(&self, name: &str) -> String {
        match self.folder.as_str() {
            ROOT => name.to_owned(),
            folder => format!("{folder}/{name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartList {
    /// 1 is a store with one part and no list. 2 is a list of parts.
    pub version: u32,
    /// Goes up by one with each published list.
    pub generation: u64,
    pub parts: Vec<Part>,
}

impl PartList {
    /// Understand `store.json` of a store with one part or with many.
    pub fn parse(text: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Version {
            version: u32,
        }
        let Version { version } = serde_json::from_slice(text)?;
        let list = match version {
            1 => Self {
                version,
                generation: 0,
                parts: vec![Part {
                    folder: ROOT.into(),
                    manifest: serde_json::from_slice(text)?,
                }],
            },
            2 => serde_json::from_slice(text)?,
            _ => anyhow::bail!("Unknown store version {version}"),
        };
        let shared = |part: &Part| part.manifest.shared_messages;
        let first = list.parts.first().context("The store has no parts")?;
        ensure!(
            list.parts.iter().all(|part| shared(part) == shared(first)),
            "Some parts share messages and some do not"
        );
        let layout = |part: &Part| part.manifest.layout.clone();
        ensure!(
            list.parts.iter().all(|part| layout(part) == layout(first)),
            "The parts have different layouts"
        );
        Ok(list)
    }

    pub fn read(store: &Path) -> Result<Self> {
        let path = store.join(LIST);
        let text = fs::read(&path)
            .with_context(|| format!("{} is missing. Build the store first", path.display()))?;
        Self::parse(&text).with_context(|| path.display().to_string())
    }

    pub fn rows(&self) -> u64 {
        self.parts.iter().map(|part| part.manifest.rows).sum()
    }

    pub fn shared_messages(&self) -> bool {
        self.parts[0].manifest.shared_messages
    }

    pub fn folders(&self, store: &Path) -> Vec<PathBuf> {
        let folder = |part: &Part| match part.folder.as_str() {
            ROOT => store.to_owned(),
            folder => store.join(folder),
        };
        self.parts.iter().map(folder).collect()
    }
}
