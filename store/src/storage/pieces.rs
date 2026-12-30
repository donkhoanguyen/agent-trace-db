//! Read any range of stored messages without decoding the rest of the file.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringViewArray};
use datafusion::arrow::compute::{cast, concat};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Result, internal_err};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    RowSelection, RowSelector,
};
use datafusion::parquet::arrow::async_reader::{
    ParquetObjectReader, ParquetRecordBatchStreamBuilder,
};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, path::Path as Key};
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::runtime::Handle;

/// Decode this many pieces at a time, so one block of text stays below 2 GB.
const READ_ROWS: usize = 8192;

#[derive(Debug)]
enum Source {
    Local(PathBuf),
    Remote(ParquetObjectReader),
}

/// Every distinct message, in run order. Row N holds piece N.
#[derive(Debug)]
pub struct PieceFile {
    source: Source,
    metadata: ArrowReaderMetadata,
}

impl PieceFile {
    pub fn open(path: &Path) -> Result<Self> {
        let metadata = ArrowReaderMetadata::load(&File::open(path)?, options())?;
        Ok(Self {
            source: Source::Local(path.into()),
            metadata,
        })
    }

    pub async fn open_remote(client: Arc<dyn ObjectStore>, key: Key, size: u64) -> Result<Self> {
        let mut reader = ParquetObjectReader::new(client, key)
            .with_file_size(size)
            .with_footer_size_hint(512 * 1024);
        let metadata = ArrowReaderMetadata::load_async(&mut reader, options()).await?;
        Ok(Self {
            source: Source::Remote(reader),
            metadata,
        })
    }

    pub fn len(&self) -> i64 {
        self.metadata.metadata().file_metadata().num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Read only the pages that hold these pieces. This blocks, so call it from a
    /// blocking task.
    pub fn read(&self, want: Range<i64>) -> Result<StringViewArray> {
        let rows = self.len();
        if want.start < 0 || want.end > rows {
            return internal_err!("Asked for pieces {want:?}, but the file has {rows}");
        }
        if want.is_empty() {
            return Ok(StringViewArray::new_null(0));
        }
        let metadata = self.metadata.clone();
        let batches: Vec<RecordBatch> = match &self.source {
            Source::Local(path) => {
                let file = File::open(path)?;
                let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata);
                self.narrow(builder, &want)
                    .build()?
                    .collect::<Result<_, _>>()?
            }
            Source::Remote(reader) => {
                let builder =
                    ParquetRecordBatchStreamBuilder::new_with_metadata(reader.clone(), metadata);
                let stream = self.narrow(builder, &want).build()?;
                Handle::current().block_on(stream.boxed().try_collect())?
            }
        };
        let parts = batches
            .iter()
            .map(|batch| Ok(cast(batch.column(0), &DataType::Utf8View)?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
        let text = concat(&parts)?;
        if text.len() as i64 != want.end - want.start {
            return internal_err!("Expected pieces {want:?}, found {}", text.len());
        }
        Ok(text.as_string_view().clone())
    }

    /// Select the text of these pieces and nothing else.
    fn narrow<T>(
        &self,
        builder: ArrowReaderBuilder<T>,
        want: &Range<i64>,
    ) -> ArrowReaderBuilder<T> {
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
        let text = ProjectionMask::columns(builder.parquet_schema(), ["text"]);
        builder
            .with_projection(text)
            .with_row_groups(groups)
            .with_row_selection(RowSelection::from(select))
            .with_batch_size(READ_ROWS.min((want.end - want.start) as usize))
    }
}

fn options() -> ArrowReaderOptions {
    ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required)
}
