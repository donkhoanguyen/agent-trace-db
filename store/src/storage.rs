//! Write a store from steps that arrive one run at a time.
pub mod batch;
pub mod file;
pub mod parts;
pub mod pieces;
pub mod publish;
pub mod split;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, Int64Builder, ListArray, ListBuilder, StringArray,
    StringBuilder, StringViewArray,
};
use datafusion::arrow::compute::{SortColumn, cast, concat_batches, lexsort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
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

use publish::sync_folder;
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

/// Which columns of the source play which part. The default is the Exgentic layout.
/// Other data sets have other names, or no times and span IDs at all.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Layout {
    /// Text that names the run of a step. A repeated message is saved once per run.
    pub run: String,
    /// Columns that put the steps of one run in order. The last one names the step, so
    /// it must be different for each step of a run.
    pub order: Vec<String>,
    /// The column whose messages are saved once.
    pub shared: String,
    /// Columns of the small table. The first three set its order.
    pub summary: Vec<String>,
    /// Columns with long text. The files keep no statistics for them.
    pub long_text: Vec<String>,
}

impl Default for Layout {
    fn default() -> Self {
        let own = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
        Self {
            run: "trace_id".into(),
            order: own(&["start_time", "span_id"]),
            shared: INPUT.into(),
            summary: own(&SUMMARY),
            long_text: own(&[INPUT, "output_messages", "tool_arguments", "tool_result"]),
        }
    }
}

impl Layout {
    /// The columns that name one step.
    pub fn key(&self) -> Vec<&str> {
        let step = self.order.last().map(String::as_str);
        [self.run.as_str()].into_iter().chain(step).collect()
    }

    /// The order of the steps file.
    pub fn by_run(&self) -> Vec<&str> {
        let order = self.order.iter().map(String::as_str);
        std::iter::once(self.run.as_str()).chain(order).collect()
    }

    /// The order of the summary file.
    pub fn by_time(&self) -> Vec<&str> {
        self.summary.iter().take(3).map(String::as_str).collect()
    }

    fn check(&self, source: &Schema) -> Result<()> {
        ensure!(
            self.summary.len() >= 3 && !self.order.is_empty(),
            "The layout needs an order and at least three summary columns"
        );
        // A merge brings lists of pieces instead of the text.
        let shared = match source.index_of(PIECES) {
            Ok(_) => PIECES,
            Err(_) => &self.shared,
        };
        let names = self.by_run().into_iter().chain([shared]);
        for name in names.chain(self.summary.iter().map(String::as_str)) {
            source
                .index_of(name)
                .with_context(|| format!("No {name} column"))?;
        }
        let is_text = matches!(
            source.field_with_name(&self.run)?.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        );
        ensure!(is_text, "{} must be text", self.run);
        Ok(())
    }
}

/// What the store holds. Written last, so a store without it is incomplete.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub source: String,
    pub snapshot: i64,
    /// False for the control copy that keeps every input whole.
    pub shared_messages: bool,
    #[serde(default)]
    pub layout: Layout,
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
fn properties(long_text: &[String]) -> WriterPropertiesBuilder {
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_write_batch_size(128)
        .set_data_page_row_count_limit(2048)
        .set_max_row_group_row_count(Some(16_384))
        .set_statistics_enabled(EnabledStatistics::Page);
    for name in long_text.iter().map(String::as_str).chain(["text"]) {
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

fn writer(path: &Path, schema: SchemaRef, long_text: &[String]) -> Result<ArrowWriter<File>> {
    let mut props = properties(long_text);
    for field in schema.fields() {
        if matches!(field.data_type(), DataType::Timestamp(..)) {
            let column = ColumnPath::from(field.name().as_str());
            props = props
                .set_column_dictionary_enabled(column.clone(), false)
                .set_column_encoding(column, Encoding::DELTA_BINARY_PACKED);
        }
    }
    let file = File::create_new(path).with_context(|| path.display().to_string())?;
    Ok(ArrowWriter::try_new(file, schema, Some(props.build()))?)
}

/// The full steps, with the input text replaced by the numbers of its pieces.
pub(crate) fn steps_schema(source: &Schema, shared: Option<&str>) -> SchemaRef {
    let fields = source.fields().iter().map(|field| {
        let is_shared = shared.is_some_and(|name| name == field.name());
        let kind = match field.data_type() {
            _ if is_shared => {
                DataType::List(Arc::new(Field::new("element", DataType::Int64, false)))
            }
            DataType::Timestamp(..) => DataType::Timestamp(TimeUnit::Microsecond, None),
            kind => kind.clone(),
        };
        let name = if is_shared { PIECES } else { field.name() };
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
            writer: writer(path, schema.clone(), &[])?,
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
pub(crate) fn check(batch: &RecordBatch, layout: &Layout) -> Result<()> {
    layout.check(&batch.schema())?;
    for name in layout.by_run().into_iter().chain(layout.by_time()) {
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

/// Steps on the way into a part.
pub struct Rows {
    /// The input is text, or a list of places in `texts` in the column `input_pieces`.
    pub batch: RecordBatch,
    /// Input text that is already cut into pieces. Two runs never share a place here.
    pub texts: Option<StringViewArray>,
}

/// Write one part from steps with whole inputs. See `build_rows`.
pub async fn build(
    source: impl Stream<Item = Result<RecordBatch>> + Unpin,
    out: &Path,
    manifest: Manifest,
) -> Result<Manifest> {
    build_with_index(source, out, manifest, true).await
}

/// Set index to false to measure the cost of indexing the initial build.
pub async fn build_with_index(
    source: impl Stream<Item = Result<RecordBatch>> + Unpin,
    out: &Path,
    manifest: Manifest,
    index: bool,
) -> Result<Manifest> {
    let whole = |batch: Result<RecordBatch>| {
        let texts = None;
        batch.map(|batch| Rows { batch, texts })
    };
    write_part(source.map(whole), out, manifest, index).await
}

/// Write the part beside its final place, then rename it. A failed build
/// never looks complete. Rows must be in the order of `Layout::by_run`.
/// A first build, an append and a merge all end here. The same steps in the same
/// order give the same files.
pub async fn build_rows(
    source: impl Stream<Item = Result<Rows>> + Unpin,
    out: &Path,
    manifest: Manifest,
) -> Result<Manifest> {
    write_part(source, out, manifest, true).await
}

async fn write_part(
    mut source: impl Stream<Item = Result<Rows>> + Unpin,
    out: &Path,
    mut manifest: Manifest,
    index: bool,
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
    let layout = manifest.layout.clone();
    let shared = manifest.shared_messages.then_some(layout.shared.as_str());
    let mut keys: Option<RowConverter> = None;
    // The run and the comparable key of the previous step.
    let mut last: Option<(String, OwnedRow)> = None;
    let mut seen = std::collections::HashSet::new();
    while let Some(batch) = source.next().await {
        let Rows { batch, texts } = batch?;
        ensure!(
            texts.is_none() || manifest.shared_messages,
            "A store with whole inputs has no pieces"
        );
        check(&batch, &layout)?;
        let schema = steps_schema(&batch.schema(), shared);
        let text = |name: &str| -> Result<StringArray> {
            let column = batch.column_by_name(name).context(name.to_owned())?;
            Ok(cast(column, &DataType::Utf8)?.as_string().clone())
        };
        let runs = text(&layout.run)?;
        let inputs = match &texts {
            None => Inputs::Whole(text(&layout.shared)?),
            Some(texts) => {
                let lists = batch.column_by_name(PIECES).context(PIECES)?;
                Inputs::Cut(lists.as_list().clone(), texts)
            }
        };
        // The number in this part for each place in `texts`.
        let mut placed: HashMap<i64, i64> = HashMap::new();
        // Compare the stored values, so times with different units compare correctly.
        let order = layout.by_run().into_iter().map(|name| {
            let kind = schema.field_with_name(name)?.data_type();
            Ok(cast(batch.column_by_name(name).context("checked")?, kind)?)
        });
        let order = order.collect::<Result<Vec<_>>>()?;
        if keys.is_none() {
            let kinds = order.iter().map(|c| SortField::new(c.data_type().clone()));
            keys = Some(RowConverter::new(kinds.collect())?);
        }
        let step = order.last().context("Missing step key")?;
        let order = keys.as_ref().expect("just made").convert_columns(&order)?;
        let mut lists = ListBuilder::new(Int64Builder::new()).with_field(Field::new(
            "element",
            DataType::Int64,
            false,
        ));
        for row in 0..batch.num_rows() {
            let run = runs.value(row);
            let new_run = last.as_ref().is_none_or(|(id, _)| id != run);
            if let Some((_, key)) = &last {
                ensure!(
                    key.row() < order.row(row),
                    "Steps are out of order or repeated in run {run}"
                );
            }
            last = Some((run.into(), order.row(row).owned()));
            if new_run {
                seen.clear();
                manifest.runs += 1;
                if let Some(pieces) = &mut pieces {
                    pieces.run.clear();
                }
            }
            ensure!(
                seen.insert(datafusion::common::ScalarValue::try_from_array(step, row)?),
                "Repeated {} in run {run}",
                layout.order.last().context("Missing step key")?
            );
            match &inputs {
                Inputs::Whole(inputs) if inputs.is_valid(row) => {
                    let input = inputs.value(row);
                    manifest.input_bytes += input.len() as u64;
                    if let Some(pieces) = &mut pieces {
                        for piece in split(input) {
                            let id = pieces.add(run, piece, &mut manifest)?;
                            lists.values().append_value(id);
                            manifest.piece_uses += 1;
                        }
                    }
                }
                Inputs::Cut(cut, texts) if cut.is_valid(row) => {
                    let pieces = pieces.as_mut().expect("checked above");
                    for place in cut.value(row).as_primitive::<Int64Type>().values() {
                        let text = texts.value(*place as usize);
                        let id = match placed.get(place) {
                            Some(id) => *id,
                            None => pieces.add(run, text, &mut manifest)?,
                        };
                        placed.insert(*place, id);
                        lists.values().append_value(id);
                        manifest.input_bytes += text.len() as u64;
                        manifest.piece_uses += 1;
                    }
                }
                _ => {
                    lists.append_null();
                    continue;
                }
            }
            manifest.inputs += 1;
            lists.append(true);
        }
        manifest.rows += batch.num_rows() as u64;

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
        let keep = layout.summary.iter().map(|name| schema.index_of(name));
        let keep = keep.collect::<Result<Vec<_>, _>>()?;
        small.push(batch.project(&keep)?);
        if steps.is_none() {
            steps = Some(writer(
                &partial.join("steps.parquet"),
                schema,
                &layout.long_text,
            )?);
        }
        steps.as_mut().expect("just opened").write(&batch)?;
    }
    steps.context("The source has no rows")?.close()?;
    if let Some(pieces) = pieces {
        pieces.close()?;
    }
    write_summary(&partial.join("summary.parquet"), &small)?;
    if index && manifest.shared_messages {
        crate::search::index::build(partial, &layout)?;
    }
    fs::write(
        partial.join("store.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    // Put every file on disk before the part gets its real name. Otherwise a power
    // cut could leave a part that looks complete and is not.
    for file in fs::read_dir(partial)? {
        File::open(file?.path())?.sync_all()?;
    }
    sync_folder(partial)?;
    fs::rename(partial, out)?;
    sync_folder(out.parent().context("The store needs a parent folder")?)?;
    Ok(manifest)
}

/// The inputs of one batch.
enum Inputs<'a> {
    Whole(StringArray),
    Cut(ListArray, &'a StringViewArray),
}

/// One short row per step, in time order.
fn write_summary(path: &Path, batches: &[RecordBatch]) -> Result<()> {
    let schema = batches[0].schema();
    let all = concat_batches(&schema, batches)?;
    // The summary columns start with the three sort columns.
    let keys = all.columns()[..3].iter().map(|c| SortColumn {
        values: c.clone(),
        options: None,
    });
    let order = lexsort_to_indices(&keys.collect::<Vec<_>>(), None)?;
    let columns = all.columns().iter().map(|c| take(c, &order, None));
    let sorted = RecordBatch::try_new(schema.clone(), columns.collect::<Result<_, _>>()?)?;
    let mut out = writer(path, schema, &[])?;
    out.write(&sorted)?;
    out.close()?;
    Ok(())
}
