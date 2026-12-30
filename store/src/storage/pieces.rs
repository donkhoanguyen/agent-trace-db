//! Read any range of stored messages without decoding the rest of the file.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringViewArray};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, internal_err};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};

/// Decode this many pieces at a time, so one block of text stays below 2 GB.
const READ_ROWS: usize = 8192;

/// Every distinct message, in run order. Row N holds piece N.
#[derive(Debug)]
pub struct PieceFile {
    path: PathBuf,
    metadata: ArrowReaderMetadata,
}

impl PieceFile {
    pub fn open(path: &Path) -> Result<Self> {
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let metadata = ArrowReaderMetadata::load(&File::open(path)?, options)?;
        Ok(Self {
            path: path.into(),
            metadata,
        })
    }

    pub fn len(&self) -> i64 {
        self.metadata.metadata().file_metadata().num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Read only the pages that hold these pieces.
    pub fn read(&self, want: Range<i64>) -> Result<StringViewArray> {
        let rows = self.len();
        if want.start < 0 || want.end > rows {
            return internal_err!("Asked for pieces {want:?}, but the file has {rows}");
        }
        if want.is_empty() {
            return Ok(StringViewArray::new_null(0));
        }
        let (mut groups, mut select, mut first) = (Vec::new(), Vec::new(), 0);
        for (i, group) in self.metadata.metadata().row_groups().iter().enumerate() {
            let end = first + group.num_rows();
            let (from, to) = (want.start.max(first), want.end.min(end));
            if from < to {
                groups.push(i);
                select.push(RowSelector::skip((from - first) as usize));
                select.push(RowSelector::select((to - from) as usize));
                select.push(RowSelector::skip((end - to) as usize));
            }
            first = end;
        }
        let metadata = self.metadata.clone();
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(File::open(&self.path)?, metadata);
        let text = ProjectionMask::columns(builder.parquet_schema(), ["text"]);
        let reader = builder
            .with_projection(text)
            .with_row_groups(groups)
            .with_row_selection(RowSelection::from(select))
            .with_batch_size(READ_ROWS.min((want.end - want.start) as usize))
            .build()?;
        let parts = reader
            .map(|batch| Ok(cast(batch?.column(0), &DataType::Utf8View)?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
        let text = concat(&parts)?;
        if text.len() as i64 != want.end - want.start {
            return internal_err!("Expected pieces {want:?}, found {}", text.len());
        }
        Ok(text.as_string_view().clone())
    }
}
