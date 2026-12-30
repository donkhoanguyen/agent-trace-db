//! One table made of the same table in every part.
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;
use std::sync::Arc;

/// Each part plans its own scan, so it can use its own statistics, order and index.
/// With one part the plan is the same as before there were parts.
#[derive(Debug)]
pub struct Union {
    parts: Vec<Arc<dyn TableProvider>>,
}

impl Union {
    pub fn new(parts: Vec<Arc<dyn TableProvider>>) -> Result<Self> {
        let Some(first) = parts.first() else {
            return plan_err!("The store has no parts");
        };
        let kinds = |part: &Arc<dyn TableProvider>| -> Vec<_> {
            let schema = part.schema();
            let fields = schema.fields().iter();
            fields
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect()
        };
        for part in &parts[1..] {
            if kinds(part) != kinds(first) {
                return plan_err!("The parts have different fields");
            }
        }
        Ok(Self { parts })
    }
}

#[async_trait]
impl TableProvider for Union {
    fn schema(&self) -> SchemaRef {
        self.parts[0].schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.parts[0].supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut plans = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            plans.push(part.scan(state, projection, filters, limit).await?);
        }
        match plans.len() {
            1 => Ok(plans.remove(0)),
            _ => UnionExec::try_new(plans),
        }
    }
}
