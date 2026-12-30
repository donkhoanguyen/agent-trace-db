//! Read any range of stored messages without decoding the rest of the file.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringViewArray};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, internal_err};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use std::ops::Range;
use std::path::Path;

use super::file::StoredFile;

/// Decode this many pieces at a time, so one block of text stays below 2 GB.
const READ_ROWS: usize = 8192;

/// Every distinct message, in run order. Row N holds piece N.
#[derive(Debug)]
pub struct PieceFile {
    pub file: StoredFile,
}

impl PieceFile {
    pub fn open(path: &Path) -> Result<Self> {
        let file = StoredFile::open(path)?;
        Ok(Self { file })
    }

    /// Read only the pages that hold these pieces.
    pub fn read(&self, want: Range<i64>) -> Result<StringViewArray> {
        let rows = self.file.rows() as i64;
        if want.start < 0 || want.end > rows {
            return internal_err!("Asked for pieces {want:?}, but the file has {rows}");
        }
        if want.is_empty() {
            return Ok(StringViewArray::new_null(0));
        }
        let (from, to) = (want.start as usize, want.end as usize);
        let (mut groups, mut select) = (Vec::new(), Vec::new());
        for (i, group) in self.file.groups().enumerate() {
            let (first, last) = (from.max(group.start), to.min(group.end));
            if first < last {
                groups.push(i);
                select.push(RowSelector::skip(first - group.start));
                select.push(RowSelector::select(last - first));
                select.push(RowSelector::skip(group.end - last));
            }
        }
        let select = Some(RowSelection::from(select));
        let reader = self
            .file
            .read(&["text"], groups, select, READ_ROWS.min(to - from))?;
        let parts = reader
            .map(|batch| Ok(cast(batch?.column(0), &DataType::Utf8View)?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
        let text = concat(&parts)?;
        if text.len() != to - from {
            return internal_err!("Expected pieces {want:?}, found {}", text.len());
        }
        Ok(text.as_string_view().clone())
    }
}
