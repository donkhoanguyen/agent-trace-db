//! Write a store from steps that arrive one run at a time.
pub mod file;
pub mod pieces;
pub mod split;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, Int64Builder, ListBuilder, StringArray, StringBuilder,
    TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{SortColumn, cast, concat_batches, lexsort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, Encoding, ZstdLevel};
use datafusion::parquet::file::properties::{
    EnabledStatistics, WriterProperties, WriterPropertiesBuilder,
};
use datafusion::parquet::schema::types::ColumnPath;
use futures::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use crate::search;
use split::split;

pub const INPUT: &str = "input_messages";
pub const PIECES: &str = "input_pieces";
/// The same eight fields as ClickHouse's small table in study/split/schema.sql.
pub const SUMMARY: [&str; 8] = [
    "start_time",
    "trace_id",
    "span_id",
    "operation",
    "model",
    "status_code",
    "input_tokens",
    "output_tokens",
];
pub const LONG_TEXT: [&str; 4] = [INPUT, "output_messages", "tool_arguments", "tool_result"];

/// What the store holds. Written last, so a store without it is incomplete.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub source: String,
    pub snapshot: i64,
    /// False for the control copy that keeps every input whole.
    pub shared_messages: bool,
    pub rows: u64,
    pub runs: u64,
    pub inputs: u64,
    pub input_bytes: u64,
    pub piece_uses: u64,
    pub pieces: u64,
    pub piece_bytes: u64,
}

impl Manifest {
    pub fn read(store: &Path) -> Result<Self> {
        let path = store.join("store.json");
        let text = fs::read(&path)
            .with_context(|| format!("{} is missing. Build the store first", path.display()))?;
        let manifest: Self = serde_json::from_slice(&text)?;
        ensure!(
            manifest.version == 1,
            "Unknown store version {}",
            manifest.version
        );
        Ok(manifest)
    }
}

/// Small pages let a reader open one run without decoding its neighbours.
/// On the full data, row groups of 16,384 rows gave faster searches than 65,536
/// rows, and the files were almost the same size.
fn properties() -> WriterPropertiesBuilder {
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_write_batch_size(128)
        .set_data_page_row_count_limit(2048)
        .set_max_row_group_row_count(Some(16_384))
        .set_statistics_enabled(EnabledStatistics::Page);
    for name in LONG_TEXT.into_iter().chain(["text"]) {
        let column = ColumnPath::from(name);
        // Statistics would copy message text into the file's metadata.
        props = props
            .set_column_dictionary_enabled(column.clone(), false)
            .set_column_statistics_enabled(column.clone(), EnabledStatistics::None)
            .set_column_data_page_size_limit(column, 256 * 1024);
    }
    for path in [vec![PIECES, "list", "element"], vec!["piece_id"]] {
        let column = ColumnPath::new(path.into_iter().map(String::from).collect());
        props = props
            .set_column_dictionary_enabled(column.clone(), false)
            .set_column_encoding(column, Encoding::DELTA_BINARY_PACKED);
    }
    props
}

fn writer(path: &Path, schema: SchemaRef) -> Result<ArrowWriter<File>> {
    let mut props = properties();
    for name in ["start_time", "end_time"] {
        if schema.index_of(name).is_ok() {
            let column = ColumnPath::from(name);
            props = props
                .set_column_dictionary_enabled(column.clone(), false)
                .set_column_encoding(column, Encoding::DELTA_BINARY_PACKED);
        }
    }
    let file = File::create_new(path).with_context(|| path.display().to_string())?;
    Ok(ArrowWriter::try_new(file, schema, Some(props.build()))?)
}

/// The full steps, with the input text replaced by the numbers of its pieces.
fn steps_schema(source: &Schema, shared: bool) -> SchemaRef {
    let fields = source.fields().iter().map(|field| {
        let kind = match field.data_type() {
            _ if shared && field.name() == INPUT => {
                DataType::List(Arc::new(Field::new("element", DataType::Int64, false)))
            }
            DataType::Timestamp(..) => DataType::Timestamp(TimeUnit::Microsecond, None),
            kind => kind.clone(),
        };
        let name = if shared && field.name() == INPUT {
            PIECES
        } else {
            field.name()
        };
        Field::new(name, kind, field.is_nullable())
    });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

struct Pieces {
    writer: ArrowWriter<File>,
    schema: SchemaRef,
    /// Distinct pieces of the current run. The key is the text itself, so two
    /// different messages can never share a number.
    run: HashMap<Box<str>, i64>,
    ids: StringBuilder,
    numbers: Int64Builder,
    text: StringBuilder,
    next: i64,
}

impl Pieces {
    fn new(path: &Path) -> Result<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("trace_id", DataType::Utf8, false),
            Field::new("piece_id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        Ok(Self {
            writer: writer(path, schema.clone())?,
            schema,
            run: HashMap::new(),
            ids: StringBuilder::new(),
            numbers: Int64Builder::new(),
            text: StringBuilder::new(),
            next: 0,
        })
    }

    fn add(&mut self, run: &str, piece: &str, manifest: &mut Manifest) -> Result<i64> {
        if let Some(id) = self.run.get(piece) {
            return Ok(*id);
        }
        let id = self.next;
        self.next += 1;
        self.run.insert(piece.into(), id);
        self.ids.append_value(run);
        self.numbers.append_value(id);
        self.text.append_value(piece);
        manifest.pieces += 1;
        manifest.piece_bytes += piece.len() as u64;
        if self.text.values_slice().len() >= 8 << 20 || self.numbers.len() == 8192 {
            self.flush()?;
        }
        Ok(id)
    }

    fn flush(&mut self) -> Result<()> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.ids.finish()),
            Arc::new(self.numbers.finish()),
            Arc::new(self.text.finish()),
        ];
        self.writer
            .write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        Ok(())
    }

    fn close(mut self) -> Result<()> {
        self.flush()?;
        self.writer.close()?;
        Ok(())
    }
}

/// Refuse values that the store would change or could not put in order.
fn check(batch: &RecordBatch) -> Result<()> {
    for name in ["trace_id", "span_id", "start_time"] {
        let column = batch
            .column_by_name(name)
            .with_context(|| format!("No {name} column"))?;
        ensure!(column.null_count() == 0, "{name} is missing in some steps");
    }
    for field in batch.schema().fields() {
        ensure!(
            !matches!(
                field.data_type(),
                DataType::Timestamp(TimeUnit::Nanosecond, _)
            ),
            "{} is finer than a microsecond",
            field.name()
        );
    }
    Ok(())
}

/// Write the store beside its final place, then rename it. A failed build
/// never looks complete. Rows must be in (trace_id, start_time, span_id) order.
pub async fn build(
    mut source: impl Stream<Item = Result<RecordBatch>> + Unpin,
    out: &Path,
    mut manifest: Manifest,
) -> Result<Manifest> {
    ensure!(!out.exists(), "{} already exists", out.display());
    let mut partial = out.as_os_str().to_owned();
    partial.push(".partial");
    let partial = Path::new(&partial);
    fs::create_dir_all(out.parent().context("The store needs a parent folder")?)?;
    fs::create_dir(partial)
        .with_context(|| format!("Remove {} after a failed build", partial.display()))?;

    manifest.version = 1;
    let mut pieces = match manifest.shared_messages {
        true => Some(Pieces::new(&partial.join("pieces.parquet"))?),
        false => None,
    };
    let mut steps: Option<ArrowWriter<File>> = None;
    let mut small = Vec::new();
    let mut last: Option<(String, i64, String)> = None;
    while let Some(batch) = source.next().await {
        let batch = batch?;
        check(&batch)?;
        let text = |name: &str| -> Result<StringArray> {
            let column = batch.column_by_name(name).context(name.to_owned())?;
            Ok(cast(column, &DataType::Utf8)?.as_string().clone())
        };
        let (runs, spans, inputs) = (text("trace_id")?, text("span_id")?, text(INPUT)?);
        let start = batch.column_by_name("start_time").context("start_time")?;
        let start = cast(start, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
        let start: &TimestampMicrosecondArray = start.as_primitive();
        let mut lists = ListBuilder::new(Int64Builder::new()).with_field(Field::new(
            "element",
            DataType::Int64,
            false,
        ));
        for row in 0..batch.num_rows() {
            let run = runs.value(row);
            let new_run = last.as_ref().is_none_or(|(id, ..)| id != run);
            if let Some((id, time, span)) = &last {
                ensure!(
                    (id.as_str(), *time, span.as_str()) < (run, start.value(row), spans.value(row)),
                    "Steps are out of order or repeated in run {run}"
                );
            }
            last = Some((run.into(), start.value(row), spans.value(row).into()));
            if new_run {
                manifest.runs += 1;
                if let Some(pieces) = &mut pieces {
                    pieces.run.clear();
                }
            }
            if inputs.is_null(row) {
                lists.append_null();
                continue;
            }
            let input = inputs.value(row);
            manifest.inputs += 1;
            manifest.input_bytes += input.len() as u64;
            if let Some(pieces) = &mut pieces {
                for piece in split(input) {
                    let id = pieces.add(run, piece, &mut manifest)?;
                    lists.values().append_value(id);
                    manifest.piece_uses += 1;
                }
                lists.append(true);
            }
        }
        manifest.rows += batch.num_rows() as u64;

        let schema = steps_schema(&batch.schema(), manifest.shared_messages);
        let mut lists = manifest
            .shared_messages
            .then(|| Arc::new(lists.finish()) as ArrayRef);
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(column, field)| {
                if field.name() == PIECES {
                    return Ok(lists.take().expect("one input column"));
                }
                Ok(cast(column, field.data_type())?)
            });
        let batch = RecordBatch::try_new(schema.clone(), columns.collect::<Result<_>>()?)?;
        let keep = SUMMARY.map(|name| schema.index_of(name));
        let keep = keep.into_iter().collect::<Result<Vec<_>, _>>()?;
        small.push(batch.project(&keep)?);
        if steps.is_none() {
            steps = Some(writer(&partial.join("steps.parquet"), schema)?);
        }
        steps.as_mut().expect("just opened").write(&batch)?;
    }
    steps.context("The source has no rows")?.close()?;
    if let Some(pieces) = pieces {
        pieces.close()?;
    }
    write_summary(&partial.join("summary.parquet"), &small)?;
    if manifest.shared_messages {
        search::index::build(partial)?;
    }
    fs::write(
        partial.join("store.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    fs::rename(partial, out)?;
    Ok(manifest)
}

/// One short row per step, in time order.
fn write_summary(path: &Path, batches: &[RecordBatch]) -> Result<()> {
    let schema = batches[0].schema();
    let all = concat_batches(&schema, batches)?;
    // SUMMARY starts with the three sort columns.
    let keys = all.columns()[..3].iter().map(|c| SortColumn {
        values: c.clone(),
        options: None,
    });
    let order = lexsort_to_indices(&keys.collect::<Vec<_>>(), None)?;
    let columns = all.columns().iter().map(|c| take(c, &order, None));
    let sorted = RecordBatch::try_new(schema.clone(), columns.collect::<Result<_, _>>()?)?;
    let mut out = writer(path, schema)?;
    out.write(&sorted)?;
    out.close()?;
    Ok(())
}
