//! The `spans` table: every stored field, with inputs put back together on demand.
use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, ListArray, StringArray, StringViewArray};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::projection::ProjectionMapping;
use datafusion::physical_expr::{PhysicalExpr, expressions::Column};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::{StreamExt, TryStreamExt};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use crate::storage::PIECES;
use crate::storage::pieces::PieceFile;

/// Stop adding inputs to a batch once their text reaches this size.
const BATCH_BYTES: usize = 16 << 20;
/// Short runs are read together until they need this many pieces.
const READ_PIECES: i64 = 4096;

/// Pieces already in memory, starting at piece number `first`.
struct Loaded {
    first: i64,
    text: StringViewArray,
}

impl Loaded {
    fn covers(&self, want: &Range<i64>) -> bool {
        self.first <= want.start && want.end <= self.first + self.text.len() as i64
    }
}

/// One batch of steps. `row` is the next step to rebuild.
struct Work {
    batch: RecordBatch,
    row: usize,
    loaded: Option<Loaded>,
    /// Counts the loaded pieces and the rebuilt text against the session's limit.
    memory: MemoryReservation,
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

impl Work {
    /// Rebuild inputs until the batch is large enough. The caller repeats until
    /// no steps are left.
    fn next(
        &mut self,
        column: usize,
        pieces: &PieceFile,
        schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let lists = self.batch.column(column).as_list::<i32>().clone();
        let start = self.row;
        let (mut text, mut ends, mut present) = (Vec::new(), vec![0i32], Vec::new());
        while self.row < lists.len() && text.len() < BATCH_BYTES {
            let row = self.row;
            present.push(lists.is_valid(row));
            if let Some(want) = needs(&lists, row) {
                if !self
                    .loaded
                    .as_ref()
                    .is_some_and(|loaded| loaded.covers(&want))
                {
                    let range = plan_read(&lists, row).expect("this input has pieces");
                    self.loaded = None;
                    let first = range.start;
                    let found = pieces.read(range)?;
                    self.memory
                        .try_resize(found.get_buffer_memory_size() + text.len())?;
                    self.loaded = Some(Loaded { first, text: found });
                }
                let loaded = self.loaded.as_ref().expect("just read");
                for id in lists.value(row).as_primitive::<Int64Type>().values() {
                    text.extend_from_slice(
                        loaded.text.value((id - loaded.first) as usize).as_bytes(),
                    );
                }
            }
            ends.push(
                i32::try_from(text.len())
                    .map_err(|_| exec_datafusion_err!("One input is larger than 2 GB"))?,
            );
            self.row += 1;
        }
        let loaded = self.loaded.as_ref();
        let loaded = loaded.map_or(0, |loaded| loaded.text.get_buffer_memory_size());
        self.memory.try_resize(loaded + text.capacity())?;
        let text = StringArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(ends)),
            text.into(),
            Some(NullBuffer::from(present)),
        )?;
        let mut columns = self.batch.slice(start, self.row - start).columns().to_vec();
        columns[column] = Arc::new(text);
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }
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
        let consumer = MemoryConsumer::new("RebuildExec");
        let memory = consumer.register(context.memory_pool());
        let steps = self.steps.execute(partition, context)?;
        let (pieces, column, schema) = (self.pieces.clone(), self.column, self.schema());
        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let time = MetricBuilder::new(&self.metrics).elapsed_compute(partition);
        let output = schema.clone();
        let stream = steps.map_ok(move |batch| {
            let (pieces, schema) = (pieces.clone(), schema.clone());
            let (rows, time) = (rows.clone(), time.clone());
            let work = Work {
                batch,
                row: 0,
                loaded: None,
                memory: memory.new_empty(),
            };
            futures::stream::try_unfold(work, move |mut work| {
                let (pieces, schema) = (pieces.clone(), schema.clone());
                let (rows, time) = (rows.clone(), time.clone());
                async move {
                    if work.row == work.batch.num_rows() {
                        return Ok(None);
                    }
                    // Reading and decompressing would block the async workers.
                    let task = tokio::task::spawn_blocking(move || {
                        let _timer = time.timer();
                        let batch = work.next(column, &pieces, &schema)?;
                        rows.add(batch.num_rows());
                        Ok::<_, DataFusionError>(Some((batch, work)))
                    });
                    task.await
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                }
            })
        });
        let stream = stream.try_flatten().boxed();
        Ok(Box::pin(RecordBatchStreamAdapter::new(output, stream)))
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
    schema: SchemaRef,
}

impl Spans {
    /// `name` is the column that the pieces belong to.
    pub fn new(steps: Arc<dyn TableProvider>, name: &str, pieces: PieceFile) -> Self {
        let schema = whole(&steps.schema(), name);
        Self {
            steps,
            name: name.into(),
            pieces: Arc::new(pieces),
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
            .map(|filter| match on_input(filter) {
                true => TableProviderFilterPushDown::Unsupported,
                false => TableProviderFilterPushDown::Inexact,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let steps = self.steps.scan(state, projection, filters, limit).await?;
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
