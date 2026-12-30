//! Read one Iceberg snapshot, either with iceberg-rust or with DataFusion's own reader.
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::physical_plan::ExecutionPlan;
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use iceberg::spec::{DataContentType, PrimitiveLiteral, PrimitiveType, TableMetadata, Type};
use iceberg::table::{StaticTable, Table};
use iceberg::{TableIdent, scan::FileScanTask};
use iceberg_datafusion::IcebergStaticTableProvider;
use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

pub struct Snapshot {
    table: Table,
    pub id: i64,
    /// Data files in order of their smallest run ID.
    pub files: Vec<String>,
    /// Columns whose type we corrected. See `with_utc_times`.
    corrected: Vec<String>,
}

impl Snapshot {
    /// The path must name one metadata file, so the snapshot cannot change.
    pub async fn open(metadata: &Path) -> Result<Self> {
        let path = metadata
            .canonicalize()
            .with_context(|| metadata.display().to_string())?;
        let name = TableIdent::from_strs(["tracedb", "snapshot"])?;
        let io = FileIO::new_with_fs();
        let location = format!("file://{}", path.display());
        let table = StaticTable::from_metadata_file(&location, name.clone(), io.clone()).await?;
        let table = table.into_table();
        let id = table
            .metadata()
            .current_snapshot()
            .context("The table is empty")?
            .snapshot_id();
        let files = data_files(&table, id).await?;
        let (table, corrected) = match with_utc_times(table.metadata(), &files)? {
            Some((metadata, columns)) => (
                StaticTable::from_metadata(metadata, name, io)
                    .await?
                    .into_table(),
                columns,
            ),
            None => (table, Vec::new()),
        };
        Ok(Self {
            table,
            id,
            files,
            corrected,
        })
    }

    /// The table as iceberg-rust's DataFusion integration reads it.
    pub async fn provider(&self) -> Result<Arc<dyn TableProvider>> {
        let table = self.table.clone();
        let inner = IcebergStaticTableProvider::try_new_from_table_snapshot(table, self.id).await?;
        Ok(Arc::new(CheckedFilters {
            inner,
            keep: self.corrected.clone(),
        }))
    }

    /// Every row, one file after another. The builder checks the order.
    pub async fn rows(&self) -> Result<impl Stream<Item = Result<RecordBatch>> + Unpin + use<>> {
        let scan = self.table.scan().snapshot_id(self.id).build()?;
        let tasks: Vec<FileScanTask> = scan.plan_files().await?.try_collect().await?;
        let mut tasks: HashMap<String, FileScanTask> = tasks
            .into_iter()
            .map(|task| (task.data_file_path().to_owned(), task))
            .collect();
        ensure!(
            tasks.len() == self.files.len(),
            "The scan and the snapshot list different files"
        );
        let tasks = self
            .files
            .iter()
            .map(|path| tasks.remove(path).with_context(|| path.clone()))
            .collect::<Result<Vec<_>>>()?;
        // Long inputs make rows large, so keep the batches short.
        let reader = self
            .table
            .reader_builder()
            .with_data_file_concurrency_limit(1)
            .with_batch_size(256)
            .build();
        let tasks = futures::stream::iter(tasks.into_iter().map(Ok)).boxed();
        Ok(reader.read(tasks)?.stream().map_err(Into::into).boxed())
    }
}

/// The manifests still hold the old type of a corrected column. iceberg-rust finds that
/// no bound of the old type matches a filter of the new type, and skips every file.
/// DataFusion must check filters on these columns itself. Other filters pass through.
#[derive(Debug)]
struct CheckedFilters {
    inner: IcebergStaticTableProvider,
    keep: Vec<String>,
}

#[async_trait]
impl TableProvider for CheckedFilters {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        let mut answers = self.inner.supports_filters_pushdown(filters)?;
        for (filter, answer) in filters.iter().zip(&mut answers) {
            if filter
                .column_refs()
                .iter()
                .any(|column| self.keep.contains(&column.name))
            {
                *answer = TableProviderFilterPushDown::Unsupported;
            }
        }
        Ok(answers)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
    }
}

async fn data_files(table: &Table, id: i64) -> Result<Vec<String>> {
    let snapshot = table.metadata().snapshot_by_id(id).context("snapshot")?;
    let run = table
        .current_schema_ref()
        .field_id_by_name("trace_id")
        .context("trace_id")?;
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut files = Vec::new();
    for manifest in list.entries() {
        let manifest = table.manifest_reader().read(manifest).await?;
        for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
            let file = entry.data_file();
            ensure!(
                file.content_type() == DataContentType::Data,
                "Snapshots with deleted rows are not supported"
            );
            let first = file
                .lower_bounds()
                .get(&run)
                .map(|bound| bound.literal().clone());
            let Some(PrimitiveLiteral::String(first)) = first else {
                bail!("{} does not record its smallest run ID", file.file_path());
            };
            files.push((first, file.file_path().to_owned()));
        }
    }
    files.sort();
    Ok(files.into_iter().map(|(_, path)| path).collect())
}

/// ClickHouse writes UTC times to its Parquet files, but its Iceberg metadata says that
/// these times have no zone. iceberg-rust then treats the column as missing: it stops at
/// a required column and returns nulls for an optional one. If every file says UTC,
/// return metadata that says the same and the names of the corrected columns. The files
/// on disk do not change.
fn with_utc_times(
    metadata: &TableMetadata,
    files: &[String],
) -> Result<Option<(TableMetadata, Vec<String>)>> {
    let fields = metadata.current_schema().as_struct().fields().iter();
    let plain: Vec<_> = fields
        .filter(|field| *field.field_type == Type::Primitive(PrimitiveType::Timestamp))
        .map(|field| field.id)
        .collect();
    let mut utc: Option<Vec<i32>> = None;
    for path in files {
        let file =
            File::open(path.strip_prefix("file://").unwrap_or(path)).context(path.clone())?;
        let footer = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
        let mut found = Vec::new();
        for field in footer.schema().fields() {
            let id = field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(|id| id.parse::<i32>());
            if let (Some(id), DataType::Timestamp(_, Some(_))) =
                (id.transpose()?, field.data_type())
            {
                found.extend(plain.contains(&id).then_some(id));
            }
        }
        found.sort();
        let same = utc.as_ref().is_none_or(|earlier| *earlier == found);
        ensure!(
            same,
            "{path} uses another time zone setting than the other files"
        );
        utc = Some(found);
    }
    let utc = utc.unwrap_or_default();
    if utc.is_empty() {
        return Ok(None);
    }
    let mut json = serde_json::to_value(metadata)?;
    for schema in json["schemas"].as_array_mut().context("schemas")? {
        for field in schema["fields"].as_array_mut().context("fields")? {
            if utc.iter().any(|id| field["id"] == *id) && field["type"] == "timestamp" {
                field["type"] = "timestamptz".into();
            }
        }
    }
    let schema = metadata.current_schema();
    let names = utc
        .iter()
        .filter_map(|id| Some(schema.field_by_id(*id)?.name.clone()))
        .collect();
    Ok(Some((serde_json::from_value(json)?, names)))
}
