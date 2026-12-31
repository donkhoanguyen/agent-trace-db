//! Change the list of parts, and delete files that no reader can need.
//!
//! Rules:
//! - One writer at a time changes the list. It holds `append.lock` and reads the list
//!   after it has the lock, so it never replaces another writer's work.
//! - Only one merge runs at a time. It holds `compact.lock`. It takes `append.lock`
//!   only to publish, so new steps can arrive during a merge.
//! - A new list replaces the old one with one rename.
//! - A reader holds a shared lock on `steps.parquet` in each part that it has open.
//! - A folder may be deleted only if the current list does not name it, no merge or
//!   append is building it, and no reader holds its lock.
//!
//! The system drops the locks of a process that stops, so a killed one blocks nobody.
use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use super::Manifest;
use super::parts::{LIST, Part, PartList, ROOT};

const PARTS: &str = "parts";
const NEW_LIST: &str = "store.json.new";
const APPEND: &str = "append.lock";
const COMPACT: &str = "compact.lock";
/// The file that readers lock. Every part has one.
const HELD: &str = "steps.parquet";

/// Make a new or renamed file in this folder survive a power cut.
pub fn sync_folder(folder: &Path) -> Result<()> {
    let folder = if folder.as_os_str().is_empty() {
        Path::new(".")
    } else {
        folder
    };
    File::open(folder)?
        .sync_all()
        .with_context(|| folder.display().to_string())
}

fn lock_file(store: &Path, name: &str) -> Result<File> {
    let path = store.join(name);
    let mut options = File::options();
    options.create(true).truncate(false).write(true);
    options
        .open(&path)
        .with_context(|| path.display().to_string())
}

/// Wait on another thread. The task that holds the lock may need this one to finish.
async fn wait_for(file: File) -> Result<File> {
    let wait = move || file.lock().map(|()| file);
    Ok(tokio::task::spawn_blocking(wait).await??)
}

/// Read the list and lock its parts. Try again if a merge replaced the list meanwhile.
/// `known` says which parts the caller already holds.
pub fn hold(store: &Path, known: impl Fn(&Part) -> bool) -> Result<(PartList, Vec<Option<File>>)> {
    loop {
        let list = PartList::read(store)?;
        let locks = list.parts.iter().zip(list.folders(store));
        let locks = locks.map(|(part, folder)| {
            if known(part) {
                return Ok(None);
            }
            let file = File::open(folder.join(HELD))?;
            file.lock_shared()?;
            Ok(Some(file))
        });
        let locks: std::io::Result<Vec<_>> = locks.collect();
        // A part cannot be deleted while the list names it. So if the list is still
        // the same, every lock was in time.
        if PartList::read(store)? != list {
            continue;
        }
        let locks = locks.with_context(|| format!("{}: a part is missing", store.display()))?;
        return Ok((list, locks));
    }
}

/// The right to change the list. Other writers wait until it is dropped.
pub struct Writer {
    store: PathBuf,
    pub list: PartList,
    _lock: File,
}

impl Writer {
    pub async fn open(store: &Path) -> Result<Self> {
        // Do not leave a lock file in a folder that is not a store.
        PartList::read(store)?;
        let lock = wait_for(lock_file(store, APPEND)?).await?;
        Ok(Self {
            store: store.into(),
            list: PartList::read(store)?,
            _lock: lock,
        })
    }

    /// Replace these folders with one new part. Every other part stays.
    pub fn publish(
        &mut self,
        replaced: &[String],
        folder: String,
        manifest: Manifest,
    ) -> Result<()> {
        let mut parts = self.list.parts.clone();
        parts.retain(|part| !replaced.contains(&part.folder));
        ensure!(
            parts.len() + replaced.len() == self.list.parts.len(),
            "Another program changed the parts during the merge"
        );
        parts.push(Part { folder, manifest });
        let list = PartList {
            version: 2,
            generation: self.list.generation + 1,
            parts,
        };
        let new = self.store.join(NEW_LIST);
        fs::write(&new, serde_json::to_vec_pretty(&list)?)?;
        File::open(&new)?.sync_all()?;
        // `build` has already synced the part and the folder that holds it.
        sync_folder(&self.store)?;
        fs::rename(&new, self.store.join(LIST))?;
        sync_folder(&self.store)?;
        self.list = list;
        Ok(())
    }

    /// Delete what a merge or a stopped writer left behind, unless a merge runs now.
    pub fn clean_if_idle(&self) -> Result<Cleaned> {
        match lock_file(&self.store, COMPACT)?.try_lock() {
            Ok(()) => self.clean(),
            Err(TryLockError::WouldBlock) => Ok(Cleaned::default()),
            Err(TryLockError::Error(error)) => Err(error.into()),
        }
    }

    /// The caller must hold `compact.lock`, so that no unlisted folder is in use by a merge.
    pub fn clean(&self) -> Result<Cleaned> {
        let listed: HashSet<_> = self.list.parts.iter().map(|p| p.folder.as_str()).collect();
        let mut done = Cleaned::default();
        let mut remove = |folder: &Path, files: Vec<PathBuf>| -> Result<()> {
            // Keep the lock until the last file is gone. A reader that waits for it
            // finds a new list and starts again.
            let lock = match File::open(folder.join(HELD)) {
                Ok(file) => match file.try_lock() {
                    Ok(()) => Some(file),
                    Err(TryLockError::WouldBlock) => {
                        done.in_use += 1;
                        return Ok(());
                    }
                    Err(TryLockError::Error(error)) => return Err(error.into()),
                },
                Err(error) if error.kind() == ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            for path in files.iter().filter(|path| !path.ends_with(HELD)) {
                match path.is_dir() {
                    true => fs::remove_dir_all(path)?,
                    false => fs::remove_file(path)?,
                }
            }
            if lock.is_some() {
                fs::remove_file(folder.join(HELD))?;
            }
            done.deleted += 1;
            Ok(())
        };
        let entries = |folder: &Path| -> Result<Vec<PathBuf>> {
            let entries = fs::read_dir(folder)?.map(|entry| Ok(entry?.path()));
            entries.collect()
        };
        if !listed.contains(ROOT) {
            // The root may also contain files that do not belong to the store.
            let data = [HELD, "pieces.parquet", "summary.parquet", "words.parquet"];
            let files: Vec<_> = entries(&self.store)?
                .into_iter()
                .filter(|path| path.is_file() && data.iter().any(|name| path.ends_with(name)))
                .collect();
            if !files.is_empty() {
                remove(&self.store, files)?;
            }
        }
        let parts = self.store.join(PARTS);
        if parts.exists() {
            for folder in entries(&parts)? {
                if !folder.symlink_metadata()?.is_dir() {
                    continue;
                }
                let name = folder.file_name().context("name")?.to_string_lossy();
                if !listed.contains(format!("{PARTS}/{name}").as_str()) {
                    remove(&folder, entries(&folder)?)?;
                    // Not empty if a reader still holds it.
                    if entries(&folder)?.is_empty() {
                        fs::remove_dir(&folder)?;
                    }
                }
            }
        }
        Ok(done)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, serde::Serialize)]
pub struct Cleaned {
    pub deleted: usize,
    /// Folders that wait for a reader. The next append or merge tries again.
    pub in_use: usize,
}

/// The right to merge. A second merge waits.
pub async fn lock_compact(store: &Path) -> Result<File> {
    PartList::read(store)?;
    wait_for(lock_file(store, COMPACT)?).await
}

/// A folder name that no part has had before. Caches may remember files by name.
pub fn new_folder() -> Result<String> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    Ok(format!("{PARTS}/{now}-{}", std::process::id()))
}
