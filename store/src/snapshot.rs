//! Read one Iceberg snapshot, either with iceberg-rust or with DataFusion's own reader.
use anyhow::{Context, Result, ensure};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::io::FileIO;
use iceberg::spec::{DataContentType, PrimitiveLiteral};
use iceberg::table::{StaticTable, Table};
use iceberg::{TableIdent, scan::FileScanTask};
use iceberg_datafusion::IcebergStaticTableProvider;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

pub struct Snapshot {
    table: Table,
    pub id: i64,
}

impl Snapshot {
    /// The path must name one metadata file, so the snapshot cannot change.
    pub async fn open(metadata: &Path) -> Result<Self> {
        let path = metadata.canonicalize().with_context(|| metadata.display().to_string())?;
        let name = TableIdent::from_strs(["tracedb", "snapshot"])?;
        let files = FileIO::new_with_fs();
        let location = format!("file://{}", path.display());
        let table = StaticTable::from_metadata_file(&location, name, files).await?.into_table();
        let id = table.metadata().current_snapshot().context("The table is empty")?.snapshot_id();
        Ok(Self { table, id })
    }

    /// The table as iceberg-rust's DataFusion integration reads it.
    pub async fn provider(&self) -> Result<Arc<dyn TableProvider>> {
        let table = self.table.clone();
        Ok(Arc::new(IcebergStaticTableProvider::try_new_from_table_snapshot(table, self.id).await?))
    }

    /// Data files of this snapshot in order of their smallest run ID.
    pub async fn files(&self) -> Result<Vec<String>> {
        let snapshot = self.table.metadata().snapshot_by_id(self.id).context("snapshot")?;
        let schema = self.table.current_schema_ref();
        let run = schema.field_id_by_name("trace_id").context("trace_id")?;
        let list = self.table.manifest_list_reader(snapshot).load().await?;
        let mut files = Vec::new();
        for manifest in list.entries() {
            let manifest = self.table.manifest_reader().read(manifest).await?;
            for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
                let file = entry.data_file();
                ensure!(
                    file.content_type() == DataContentType::Data,
                    "Snapshots with deleted rows are not supported"
                );
                let first = file.lower_bounds().get(&run).map(|bound| bound.literal().clone());
                let Some(PrimitiveLiteral::String(first)) = first else {
                    anyhow::bail!("{} does not record its smallest run ID", file.file_path());
                };
                files.push((first, file.file_path().to_owned()));
            }
        }
        files.sort();
        Ok(files.into_iter().map(|(_, path)| path).collect())
    }

    /// Every row, one file after another. The builder checks the order.
    pub async fn rows(&self) -> Result<impl Stream<Item = Result<RecordBatch>> + Unpin + use<>> {
        let files = self.files().await?;
        let scan = self.table.scan().snapshot_id(self.id).build()?;
        let tasks: Vec<FileScanTask> = scan.plan_files().await?.try_collect().await?;
        let mut tasks: HashMap<String, FileScanTask> =
            tasks.into_iter().map(|task| (task.data_file_path().to_owned(), task)).collect();
        ensure!(tasks.len() == files.len(), "The scan and the snapshot list different files");
        let tasks = files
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
