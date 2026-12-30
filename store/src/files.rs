//! Read sorted Parquet files as a source for a store.
use anyhow::{Context, Result, ensure};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use futures::Stream;
use std::fs::File;
use std::path::{Path, PathBuf};

/// One Parquet file, or every `.parquet` file of a folder in name order.
pub fn list(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.into()]);
    }
    let entries = path
        .read_dir()
        .with_context(|| path.display().to_string())?;
    let mut files = entries
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<Vec<_>>>()?;
    files.retain(|file| file.extension().is_some_and(|end| end == "parquet"));
    files.sort();
    ensure!(!files.is_empty(), "{} has no Parquet files", path.display());
    Ok(files)
}

/// Every row in file order. The builder checks that the rows are sorted.
pub fn rows(files: Vec<PathBuf>) -> impl Stream<Item = Result<RecordBatch>> + Unpin {
    let batches = files.into_iter().flat_map(|path| match open(&path) {
        Ok(batches) => batches,
        Err(error) => Box::new(std::iter::once(Err(error))),
    });
    futures::stream::iter(batches)
}

type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

fn open(path: &Path) -> Result<Batches> {
    let file = File::open(path).with_context(|| path.display().to_string())?;
    // Long messages make rows large, so keep the batches short.
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.with_batch_size(256);
    Ok(Box::new(reader.build()?.map(|batch| Ok(batch?))))
}
