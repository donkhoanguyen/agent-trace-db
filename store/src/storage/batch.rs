//! Read new steps in any order, share their messages, and hand them out in run order.
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BooleanArray, Int64Builder, ListBuilder, RecordBatch,
    StringArray, StringViewArray, StringViewBuilder, TimestampMicrosecondArray, make_comparator,
};
use datafusion::arrow::compute::{
    CastOptions, SortOptions, cast, cast_with_options, filter_record_batch, interleave_record_batch,
};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use futures::{Stream, StreamExt};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use super::split::split;
use super::{INPUT, Layout, PIECES, Rows, check, steps_schema};

/// Rows in one batch on the way to the new part.
const ROWS: usize = 1024;

/// The fields of the store, as the first part wrote them. Later parts must match.
#[derive(Clone)]
pub struct Shape {
    /// With the whole input text, like the source.
    pub fields: SchemaRef,
}

impl Shape {
    pub fn read(steps: &Path) -> Result<Self> {
        let file = File::open(steps).with_context(|| steps.display().to_string())?;
        let found = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
        let fields = found.schema().fields().iter().map(|field| {
            if field.name() == PIECES {
                return Field::new(INPUT, DataType::Utf8, field.is_nullable());
            }
            Field::new(field.name(), field.data_type().clone(), field.is_nullable())
        });
        Ok(Self {
            fields: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
        })
    }

    /// Put the columns in the store's order. Refuse any change that could lose a value.
    pub fn fit(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        check(batch, &Layout::default())?;
        for field in batch.schema().fields() {
            let known = self.fields.index_of(field.name()).is_ok();
            ensure!(known, "The store has no field {}", field.name());
        }
        let columns = self.fields.fields().iter().map(|field| {
            let name = field.name();
            let column = batch
                .column_by_name(name)
                .with_context(|| format!("The new steps have no field {name}"))?;
            let (from, to) = (column.data_type(), field.data_type());
            let same_kind = match (from, to) {
                (DataType::Dictionary(_, value), _) => value.is_string() && to.is_string(),
                (DataType::Timestamp(..), DataType::Timestamp(..)) => true,
                (DataType::Float16 | DataType::Float32, DataType::Float64) => true,
                _ => {
                    from == to
                        || (from.is_string() && to.is_string())
                        || (from.is_integer() && to.is_integer())
                        || from.is_null()
                }
            };
            ensure!(same_kind, "{name} is {from} but the store has {to}");
            let options = CastOptions {
                safe: false,
                ..Default::default()
            };
            Ok(cast_with_options(column, to, &options)?)
        });
        let columns = columns.collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(self.fields.clone(), columns)?)
    }
}

/// All new steps, in memory. Each run keeps one copy of a repeated message, so this
/// needs much less memory than the input text.
pub struct Batch {
    shared: bool,
    rows: Vec<RecordBatch>,
    /// Where each step is, in (trace_id, start_time, span_id) order.
    order: Vec<(usize, usize)>,
    texts: StringViewArray,
    /// Steps that came twice with the same content.
    pub repeated: usize,
}

struct Keys {
    run: StringArray,
    start: TimestampMicrosecondArray,
    span: StringArray,
}

impl Keys {
    fn new(batch: &RecordBatch) -> Result<Self> {
        let get = |name: &str| batch.column_by_name(name).context(name.to_owned());
        let text =
            |name| -> Result<_> { Ok(cast(get(name)?, &DataType::Utf8)?.as_string().clone()) };
        let time = DataType::Timestamp(TimeUnit::Microsecond, None);
        Ok(Self {
            run: text("trace_id")?,
            start: cast(get("start_time")?, &time)?.as_primitive().clone(),
            span: text("span_id")?,
        })
    }

    fn of(&self, row: usize) -> (&str, i64, &str) {
        (
            self.run.value(row),
            self.start.value(row),
            self.span.value(row),
        )
    }
}

impl Batch {
    pub async fn read(
        mut source: impl Stream<Item = Result<RecordBatch>> + Unpin,
        shape: &Shape,
        shared: bool,
    ) -> Result<Self> {
        let (mut rows, mut keys) = (Vec::new(), Vec::new());
        // For each run, the place of each message in `texts`.
        let mut runs: HashMap<String, HashMap<Box<str>, i64>> = HashMap::new();
        let mut texts = StringViewBuilder::new();
        while let Some(batch) = source.next().await {
            let mut batch = shape.fit(&batch?)?;
            if batch.num_rows() == 0 {
                continue;
            }
            let found = Keys::new(&batch)?;
            if shared {
                let at = shape.fields.index_of(INPUT)?;
                let inputs = batch.column(at).as_string::<i32>();
                let item = Field::new("element", DataType::Int64, false);
                let mut lists = ListBuilder::new(Int64Builder::new()).with_field(item);
                for row in 0..batch.num_rows() {
                    if inputs.is_null(row) {
                        lists.append_null();
                        continue;
                    }
                    let run = found.run.value(row);
                    if !runs.contains_key(run) {
                        runs.insert(run.into(), HashMap::new());
                    }
                    let run = runs.get_mut(run).expect("just added");
                    for piece in split(inputs.value(row)) {
                        let id = match run.get(piece) {
                            Some(id) => *id,
                            None => {
                                let id = texts.len() as i64;
                                texts.append_value(piece);
                                run.insert(piece.into(), id);
                                id
                            }
                        };
                        lists.values().append_value(id);
                    }
                    lists.append(true);
                }
                let mut columns = batch.columns().to_vec();
                columns[at] = Arc::new(lists.finish());
                batch = RecordBatch::try_new(steps_schema(&shape.fields, Some(INPUT)), columns)?;
            }
            rows.push(batch);
            keys.push(found);
        }
        drop(runs);
        let mut order: Vec<(usize, usize)> = rows
            .iter()
            .enumerate()
            .flat_map(|(i, batch)| (0..batch.num_rows()).map(move |row| (i, row)))
            .collect();
        let key = |at: &(usize, usize)| keys[at.0].of(at.1);
        order.sort_unstable_by(|a, b| key(a).cmp(&key(b)));

        // The same step twice must be the same in every field. Equal inputs of one run
        // have equal lists here, so there is no need to join them.
        let before = order.len();
        let mut spans: HashSet<&str> = HashSet::new();
        let mut kept: Vec<(usize, usize)> = Vec::with_capacity(before);
        for at in order {
            let (run, start, span) = key(&at);
            let last = kept.last().map(key);
            if last == Some((run, start, span)) {
                let last = kept.last().expect("not empty");
                if let Some(name) = difference(&rows[last.0], last.1, &rows[at.0], at.1)? {
                    bail!("Step {span} of run {run} came twice, with a different {name}");
                }
                continue;
            }
            if last.is_none_or(|last| last.0 != run) {
                spans.clear();
            }
            ensure!(
                spans.insert(span),
                "Step {span} of run {run} came twice, with a different start_time"
            );
            kept.push(at);
        }
        Ok(Self {
            shared,
            repeated: before - kept.len(),
            order: kept,
            rows,
            texts: texts.finish(),
        })
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// The run ID and span ID of every step, in run order.
    pub fn keys(&self) -> impl Iterator<Item = Result<RecordBatch>> {
        self.sorted().map(|rows| {
            let batch = rows?.batch;
            let keep = ["trace_id", "span_id"].map(|name| batch.schema().index_of(name));
            let keep = keep.into_iter().collect::<Result<Vec<_>, _>>()?;
            Ok(batch.project(&keep)?)
        })
    }

    /// Steps in run order, ready for `build_rows`.
    pub fn sorted(&self) -> impl Iterator<Item = Result<Rows>> {
        self.order.chunks(ROWS).map(|chunk| {
            let all: Vec<&RecordBatch> = self.rows.iter().collect();
            Ok(Rows {
                batch: interleave_record_batch(&all, chunk)?,
                texts: self.shared.then(|| self.texts.clone()),
            })
        })
    }

    /// Steps in run order with their inputs put back together.
    pub fn whole(&self) -> impl Iterator<Item = Result<RecordBatch>> {
        self.sorted().flat_map(|rows| match rows.and_then(whole) {
            Ok(batches) => batches.into_iter().map(Ok).collect(),
            Err(error) => vec![Err(error)],
        })
    }

    /// Keep only the steps whose key is in `known`, or only the others.
    pub fn select(&self, known: &HashSet<(String, String)>, keep: bool) -> Result<Self> {
        let mut order = Vec::new();
        let keys = self.rows.iter().map(Keys::new);
        let keys = keys.collect::<Result<Vec<_>>>()?;
        for at in &self.order {
            let (run, _, span) = keys[at.0].of(at.1);
            if known.contains(&(run.to_owned(), span.to_owned())) == keep {
                order.push(*at);
            }
        }
        Ok(Self {
            shared: self.shared,
            rows: self.rows.clone(),
            order,
            texts: self.texts.clone(),
            repeated: 0,
        })
    }
}

/// The first field that differs between two steps.
fn difference(a: &RecordBatch, i: usize, b: &RecordBatch, j: usize) -> Result<Option<String>> {
    for (at, field) in a.schema().fields().iter().enumerate() {
        let compare = make_comparator(a.column(at), b.column(at), SortOptions::default())?;
        if compare(i, j) != Ordering::Equal {
            let name = if field.name() == PIECES {
                INPUT
            } else {
                field.name()
            };
            return Ok(Some(name.to_owned()));
        }
    }
    Ok(None)
}

fn whole(rows: Rows) -> Result<Vec<RecordBatch>> {
    let Some(texts) = rows.texts else {
        return Ok(vec![rows.batch]);
    };
    let schema = rows.batch.schema();
    let at = schema.index_of(PIECES)?;
    let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
    fields[at] = Arc::new(Field::new(INPUT, DataType::Utf8, true));
    let schema = Arc::new(Schema::new(fields));
    let mut out = Vec::new();
    // Inputs are long. Keep each batch of text far below the 2 GB limit.
    for start in (0..rows.batch.num_rows()).step_by(128) {
        let part = rows
            .batch
            .slice(start, 128.min(rows.batch.num_rows() - start));
        let lists = part.column(at).as_list::<i32>();
        let text = lists.iter().map(|list| {
            let list = list?;
            let ids = list.as_primitive::<Int64Type>().values().iter();
            Some(ids.map(|id| texts.value(*id as usize)).collect::<String>())
        });
        let text: ArrayRef = Arc::new(text.collect::<StringArray>());
        let mut columns = part.columns().to_vec();
        columns[at] = text;
        out.push(RecordBatch::try_new(schema.clone(), columns)?);
    }
    Ok(out)
}

/// Keep the rows whose key is in `known`.
pub fn only(batch: &RecordBatch, known: &HashSet<(String, String)>) -> Result<RecordBatch> {
    let keys = Keys::new(batch)?;
    let keep = (0..batch.num_rows()).map(|row| {
        let (run, _, span) = keys.of(row);
        Some(known.contains(&(run.to_owned(), span.to_owned())))
    });
    Ok(filter_record_batch(batch, &keep.collect::<BooleanArray>())?)
}
