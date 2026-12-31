//! One Parquet file of a store, with its page index kept in memory.
use datafusion::common::Result;
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelection,
};
use datafusion::parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct StoredFile {
    path: PathBuf,
    metadata: ArrowReaderMetadata,
}

impl StoredFile {
    pub fn open(path: &Path) -> Result<Self> {
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let metadata = ArrowReaderMetadata::load(&File::open(path)?, options)?;
        Ok(Self {
            path: path.into(),
            metadata,
        })
    }

    pub fn metadata(&self) -> &ParquetMetaData {
        self.metadata.metadata()
    }

    pub fn rows(&self) -> usize {
        self.metadata().file_metadata().num_rows() as usize
    }

    /// The rows of each row group.
    pub fn groups(&self) -> impl Iterator<Item = Range<usize>> + '_ {
        let groups = self.metadata().row_groups().iter();
        groups.scan(0, |first, group| {
            let start = *first;
            *first += group.num_rows() as usize;
            Some(start..*first)
        })
    }

    /// Read the top-level columns `names`. The selection counts rows from the start of
    /// the first of these row groups. The reader skips pages without a selected row.
    pub fn read(
        &self,
        names: &[&str],
        groups: Vec<usize>,
        select: Option<RowSelection>,
        batch: usize,
    ) -> Result<ParquetRecordBatchReader> {
        let file = File::open(&self.path)?;
        let metadata = self.metadata.clone();
        let mut reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata);
        let columns = ProjectionMask::columns(reader.parquet_schema(), names.iter().copied());
        if let Some(select) = select {
            reader = reader.with_row_selection(select);
        }
        Ok(reader
            .with_projection(columns)
            .with_row_groups(groups)
            .with_batch_size(batch)
            .build()?)
    }
}
