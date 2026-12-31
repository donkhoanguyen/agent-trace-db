//! The `spans` table: every stored field, with inputs put back together on demand.
use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, ListArray, StringArray, StringViewArray};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::projection::ProjectionMapping;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::{Stream, StreamExt, TryStreamExt, stream::BoxStream};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use crate::search::{Search, Words};
use crate::storage::PIECES;
use crate::storage::pieces::PieceFile;
use crate::tsv;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};

/// Give one thread about this much input text to join.
const JOB_BYTES: usize = 4 << 20;
/// Join this many jobs at once in each partition.
const JOBS: usize = 4;
/// Short runs are read together until they need this many pieces.
const READ_PIECES: i64 = 4096;

/// Pieces already in memory, starting at piece number `first`.
struct Loaded {
    _memory: MemoryReservation,
    first: i64,
    text: StringViewArray,
}

impl Loaded {
    fn covers(&self, want: &Range<i64>) -> bool {
        self.first <= want.start && want.end <= self.first + self.text.len() as i64
    }

    /// Places of these pieces in `text`.
    fn places<'a>(&self, ids: &'a [i64]) -> impl Iterator<Item = usize> + use<'a> {
        let first = self.first;
        ids.iter().map(move |id| (id - first) as usize)
    }
}

/// The pieces that one input needs. None if the input is missing.
fn needs(lists: &ListArray, row: usize) -> Option<Range<i64>> {
    if lists.is_null(row) {
        return None;
    }
    let ids = lists.value(row);
    let ids = ids.as_primitive::<Int64Type>().values();
    Some(*ids.iter().min()?..ids.iter().max()? + 1)
}

/// Find the pieces to read for this step and the steps after it. Pieces of one
/// run sit together, so an input that overlaps the range belongs to the same run.
fn plan_read(lists: &ListArray, row: usize) -> Option<Range<i64>> {
    let mut range = needs(lists, row)?;
    for next in (row + 1..lists.len()).filter_map(|row| needs(lists, row)) {
        let joined = range.start.min(next.start)..range.end.max(next.end);
        let overlaps = next.start < range.end && range.start < next.end;
        if !overlaps && joined.end - joined.start > READ_PIECES {
            break;
        }
        range = joined;
    }
    Some(range)
}

/// One batch of steps. `row` is the next step that has no job yet.
struct Work {
    memory: MemoryReservation,
    batch: RecordBatch,
    row: usize,
    loaded: Option<Arc<Loaded>>,
    prepare: fn(StringViewArray) -> StringViewArray,
}

/// Steps next to each other, with all the pieces that they need.
struct Job {
    memory: MemoryReservation,
    steps: RecordBatch,
    bytes: usize,
    pieces: Option<Arc<Loaded>>,
}

impl Work {
    /// Take the next steps, up to about JOB_BYTES of input text. Read their pieces
    /// if they are not in memory. The caller repeats until no steps are left.
    fn next(&mut self, column: usize, pieces: &PieceFile) -> Result<Job> {
        let lists = self.batch.column(column).as_list::<i32>().clone();
        let (start, mut bytes) = (self.row, 0);
        while self.row < lists.len() && bytes < JOB_BYTES {
            if let Some(want) = needs(&lists, self.row) {
                if !self.loaded.as_ref().is_some_and(|l| l.covers(&want)) {
                    if self.row > start {
                        break;
                    }
                    let range = plan_read(&lists, self.row).expect("this input has pieces");
                    self.loaded = None;
                    let text = (self.prepare)(pieces.read(range.clone())?);
                    let memory = self.memory.new_empty();
                    memory.try_grow(text.get_buffer_memory_size())?;
                    self.loaded = Some(Arc::new(Loaded {
                        _memory: memory,
                        first: range.start,
                        text,
                    }));
                }
                let loaded = self.loaded.as_ref().expect("just read");
                let ids = lists.value(self.row);
                let lengths = loaded.places(ids.as_primitive::<Int64Type>().values());
                // The low 32 bits of a view hold the length of its text.
                bytes += lengths
                    .map(|at| loaded.text.views()[at] as u32 as usize)
                    .sum::<usize>();
            }
            self.row += 1;
        }
        let memory = self.memory.new_empty();
        memory.try_grow(bytes)?;
        Ok(Job {
            memory,
            steps: self.batch.slice(start, self.row - start),
            bytes,
            pieces: self.loaded.clone(),
        })
    }
}

impl Job {
    /// Write the steps as text. The pieces are already escaped.
    fn write(&self, column: usize) -> Result<Vec<u8>> {
        let lists = self.steps.column(column).as_list::<i32>();
        let ids = lists.values().as_primitive::<Int64Type>().values();
        let ends = lists.value_offsets();
        let input = |row: usize, out: &mut Vec<u8>| {
            if let Some(loaded) = &self.pieces {
                let ids = &ids[ends[row] as usize..ends[row + 1] as usize];
                for at in loaded.places(ids) {
                    out.extend_from_slice(loaded.text.value(at).as_bytes());
                }
            }
        };
        let mut out = Vec::with_capacity(self.bytes + tsv::size(&self.steps));
        tsv::write_joined(&self.steps, (column, input), &mut out)
            .map_err(|e| DataFusionError::External(e.into()))?;
        Ok(out)
    }

    /// Join the pieces of each input.
    fn build(&self, column: usize, schema: SchemaRef) -> Result<RecordBatch> {
        let lists = self.steps.column(column).as_list::<i32>();
        let mut text = Vec::with_capacity(self.bytes);
        let mut ends = vec![0i32];
        for row in 0..lists.len() {
            if lists.is_valid(row) {
                let ids = lists.value(row);
                let ids = ids.as_primitive::<Int64Type>().values();
                let loaded = self.pieces.as_ref().expect("the job has its pieces");
                for at in loaded.places(ids) {
                    text.extend_from_slice(loaded.text.value(at).as_bytes());
                }
            }
            ends.push(
                i32::try_from(text.len())
                    .map_err(|_| exec_datafusion_err!("One input is larger than 2 GB"))?,
            );
        }
        let text = StringArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(ends)),
            text.into(),
            lists.nulls().cloned(),
        )?;
        let mut columns = self.steps.columns().to_vec();
        columns[column] = Arc::new(text);
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Reading, decompressing and copying would block the async workers.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let task = tokio::task::spawn_blocking(work);
    task.await
        .map_err(|e| DataFusionError::External(Box::new(e)))?
}

/// Replaces the list of piece numbers with the original input text.
#[derive(Debug)]
struct RebuildExec {
    steps: Arc<dyn ExecutionPlan>,
    column: usize,
    /// What the rebuilt column is called.
    name: Arc<str>,
    pieces: Arc<PieceFile>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RebuildExec {
    fn try_new(
        steps: Arc<dyn ExecutionPlan>,
        name: Arc<str>,
        pieces: Arc<PieceFile>,
    ) -> Result<Self> {
        let source = steps.schema();
        let column = source.index_of(PIECES)?;
        let schema = whole(&source, &name);
        // Rows keep their order, so carry over what we know about the other columns.
        let same = source
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != column);
        let same = same.map(|(i, field)| {
            let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
            (expr, field.name().clone(), i)
        });
        let known = steps.equivalence_properties();
        let mapping = ProjectionMapping::from_iter(same.map(|(expr, name, i)| {
            let target: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&name, i));
            (expr, vec![(target, i)].into())
        }));
        let properties = PlanProperties::new(
            known.project(&mapping, schema),
            steps.output_partitioning().clone(),
            steps.pipeline_behavior(),
            steps.boundedness(),
        );
        let metrics = ExecutionPlanMetricsSet::new();
        Ok(Self {
            steps,
            column,
            name,
            pieces,
            properties: Arc::new(properties),
            metrics,
        })
    }
}

impl DisplayAs for RebuildExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RebuildExec: {PIECES} -> {}", self.name)
    }
}

impl ExecutionPlan for RebuildExec {
    fn name(&self) -> &str {
        "RebuildExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.steps]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::try_new(
            children.remove(0),
            self.name.clone(),
            self.pieces.clone(),
        )?))
    }

    /// Filters on other columns can skip steps before we read their messages.
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(filters, &self.children())
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (column, schema) = (self.column, self.schema());
        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let time = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
        let output = schema.clone();
        let jobs = self.jobs(partition, context, |text| text)?;
        let built = jobs.map_ok(move |job| {
            let (schema, rows, time) = (schema.clone(), rows.clone(), time.clone());
            blocking(move || {
                let _timer = time.timer();
                let batch = job.build(column, schema)?;
                rows.add(batch.num_rows());
                Ok((batch, job.memory))
            })
        });
        // The jobs finish in any order, but the batches leave in the order of the steps.
        let stream = built
            .try_buffered(JOBS)
            .map_ok(|(batch, _memory)| batch)
            .boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(output, stream)))
    }
}

impl RebuildExec {
    /// Read the steps and their pieces, and cut the work into jobs. `prepare` changes
    /// each piece once, before many inputs use it.
    fn jobs(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        prepare: fn(StringViewArray) -> StringViewArray,
    ) -> Result<impl Stream<Item = Result<Job>> + Send + use<>> {
        let memory = MemoryConsumer::new("RebuildExec").register(context.memory_pool());
        let steps = self.steps.execute(partition, context)?;
        let (pieces, column) = (self.pieces.clone(), self.column);
        let time = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
        let jobs = steps.map_ok(move |batch| {
            let (pieces, time) = (pieces.clone(), time.clone());
            let work = Work {
                memory: memory.new_empty(),
                batch,
                row: 0,
                loaded: None,
                prepare,
            };
            futures::stream::try_unfold(work, move |mut work| {
                let (pieces, time) = (pieces.clone(), time.clone());
                async move {
                    if work.row == work.batch.num_rows() {
                        return Ok(None);
                    }
                    let next = move || {
                        let _timer = time.timer();
                        Ok(Some((work.next(column, &pieces)?, work)))
                    };
                    blocking(next).await
                }
            })
        });
        Ok(jobs.try_flatten())
    }

    /// The same rows as `execute`, as tab-separated text. An answer repeats its pieces
    /// many times. This escapes each piece once and never joins an input in memory.
    fn lines(&self, context: Arc<TaskContext>) -> Result<Lines> {
        let column = self.column;
        let written = self
            .jobs(0, context, tsv::escape)?
            .map_ok(move |job| async move {
                let rows = job.steps.num_rows();
                let write = move || {
                    job.memory.try_grow(tsv::size(&job.steps))?;
                    let text = job.write(column)?;
                    job.memory.try_resize(text.capacity())?;
                    Ok(((rows, text), job.memory))
                };
                blocking(write).await
            });
        Ok(written
            .try_buffered(JOBS)
            .map_ok(|(answer, _memory)| answer)
            .boxed())
    }
}

/// A row count and the text of those rows, in the order of the answer.
pub type Lines = BoxStream<'static, Result<(usize, Vec<u8>)>>;

/// Write the answer straight from the pieces. None if the plan changes the joined
/// inputs or never asks for them.
pub fn lines(plan: &Arc<dyn ExecutionPlan>, context: Arc<TaskContext>) -> Result<Option<Lines>> {
    match plan.downcast_ref::<RebuildExec>() {
        Some(rebuild) if plan.output_partitioning().partition_count() == 1 => {
            rebuild.lines(context).map(Some)
        }
        _ => Ok(None),
    }
}

/// Merge the steps first, then join their inputs. DataFusion plans the merge last, and
/// that copies every joined input again.
#[derive(Debug)]
pub struct RebuildLast;

impl PhysicalOptimizerRule for RebuildLast {
    fn name(&self) -> &str {
        "RebuildLast"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let swap = |plan: Arc<dyn ExecutionPlan>| {
            let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(rebuild) = merge.input().downcast_ref::<RebuildExec>() else {
                return Ok(Transformed::no(plan));
            };
            // Every other column keeps its place, so the sort keys stay valid.
            let keys = merge
                .expr()
                .iter()
                .flat_map(|key| collect_columns(&key.expr));
            if keys.into_iter().any(|key| key.index() == rebuild.column) {
                return Ok(Transformed::no(plan));
            }
            // A single sorted stream can go straight to the jobs. Splitting and
            // immediately merging it adds no parallel work. The merge needs sorted
            // input, so a single stream is already in order. A merge can also hold a
            // row limit. Keep that one.
            let merged = match rebuild.steps.downcast_ref::<RepartitionExec>() {
                Some(split)
                    if merge.fetch().is_none()
                        && split.input().output_partitioning().partition_count() == 1 =>
                {
                    split.input().clone()
                }
                _ => plan
                    .clone()
                    .with_new_children(vec![rebuild.steps.clone()])?,
            };
            let rebuild =
                RebuildExec::try_new(merged, rebuild.name.clone(), rebuild.pieces.clone())?;
            Ok(Transformed::yes(Arc::new(rebuild) as Arc<dyn ExecutionPlan>))
        };
        plan.transform_up(swap).data()
    }
}

/// The same columns in the same places, with text instead of piece numbers.
fn whole(steps: &Schema, name: &str) -> SchemaRef {
    let fields = steps
        .fields()
        .iter()
        .map(|field| match field.name() == PIECES {
            true => Arc::new(Field::new(name, DataType::Utf8, true)),
            false => field.clone(),
        });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

#[derive(Debug)]
pub struct Spans {
    steps: Arc<dyn TableProvider>,
    name: Arc<str>,
    pieces: Arc<PieceFile>,
    search: Option<Arc<Search>>,
    schema: SchemaRef,
}

impl Spans {
    /// `name` is the column that the pieces belong to.
    pub fn new(
        steps: Arc<dyn TableProvider>,
        name: &str,
        pieces: PieceFile,
        search: Option<Search>,
    ) -> Self {
        let schema = whole(&steps.schema(), name);
        Self {
            steps,
            name: name.into(),
            pieces: Arc::new(pieces),
            search: search.map(Arc::new),
            schema,
        }
    }
}

#[async_trait]
impl TableProvider for Spans {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let on_input = |filter: &Expr| filter.column_refs().iter().any(|c| *c.name == *self.name);
        Ok(filters
            .iter()
            .map(
                |filter| match self.search.as_ref().and_then(|s| s.parse(filter)) {
                    Some(_) => TableProviderFilterPushDown::Exact,
                    None if on_input(filter) => TableProviderFilterPushDown::Unsupported,
                    None => TableProviderFilterPushDown::Inexact,
                },
            )
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let on_input = |filter: &Expr| filter.column_refs().iter().any(|c| *c.name == *self.name);
        let (mut words, mut others) = (Vec::new(), Vec::new());
        for filter in filters {
            match self.search.as_ref().and_then(|s| s.parse(filter)) {
                Some(found) => words.push(found),
                None if on_input(filter) => return internal_err!("Cannot apply {filter} here"),
                None => others.push(filter.clone()),
            }
        }
        // The reader could count skipped steps towards the limit.
        let limit = limit.filter(|_| words.is_empty());
        let mut steps = self.steps.scan(state, projection, &others, limit).await?;
        if !words.is_empty() {
            // Search first. Then read only the steps that match.
            let source = self.search.as_ref().expect("parsed by search");
            let search = source.clone();
            let memory =
                MemoryConsumer::new("Word search").register(&state.runtime_env().memory_pool);
            let find = move || search.find(&Words::All(words), &memory);
            steps = source.restrict(steps, &blocking(find).await?)?;
        }
        if let Some(search) = &self.search {
            steps = search.keep_run_together(steps, &others);
        }
        // Most questions never touch the inputs. Leave those plans alone.
        if steps.schema().index_of(PIECES).is_err() {
            return Ok(steps);
        }
        Ok(Arc::new(RebuildExec::try_new(
            steps,
            self.name.clone(),
            self.pieces.clone(),
        )?))
    }
}
