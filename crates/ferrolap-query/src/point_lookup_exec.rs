//! Point-lookup physical source for primary-key equality / IN filters.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result as DfResult;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, ReplaceChildrenOptions,
};
use ferrolap_storage_api::{ResolvedSnapshot, TableHandle};
use futures::stream;

/// Physical plan that calls [`PointLookup::lookup`] with the statement-bound
/// snapshot and returns only the keys that were found.
pub(crate) struct PointLookupExec {
    schema: SchemaRef,
    handle: Arc<dyn TableHandle>,
    snapshot: Arc<ResolvedSnapshot>,
    keys: RecordBatch,
    projection: Vec<usize>,
    cache: Arc<PlanProperties>,
}

impl fmt::Debug for PointLookupExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PointLookupExec")
            .field("keys", &self.keys.num_rows())
            .field("projection", &self.projection)
            .finish_non_exhaustive()
    }
}

impl PointLookupExec {
    pub(crate) fn try_new(
        schema: SchemaRef,
        handle: Arc<dyn TableHandle>,
        snapshot: Arc<ResolvedSnapshot>,
        keys: RecordBatch,
        projection: Vec<usize>,
    ) -> DfResult<Self> {
        let keys = dedup_keys(keys)?;
        let cache = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Self {
            schema,
            handle,
            snapshot,
            keys,
            projection,
            cache,
        })
    }
}

impl DisplayAs for PointLookupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PointLookupExec: keys={}, projection={:?}",
            self.keys.num_rows(),
            self.projection
        )
    }
}

impl ExecutionPlan for PointLookupExec {
    fn name(&self) -> &'static str {
        "PointLookupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "PointLookupExec expects no children".into(),
            ));
        }
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "PointLookupExec only has partition 0, got {partition}"
            )));
        }
        let handle = Arc::clone(&self.handle);
        let snapshot = Arc::clone(&self.snapshot);
        let keys = self.keys.clone();
        let projection = self.projection.clone();
        let schema = self.schema.clone();
        let stream = stream::once(async move {
            let lookup = handle.point_lookup().ok_or_else(|| {
                DataFusionError::External(Box::new(ferrolap_common::Error::unsupported(
                    "point lookup is not available for this table format",
                )))
            })?;
            let (batch, found) = lookup
                .lookup(&keys, snapshot.as_ref(), &projection)
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let batch = filter_found(batch, &found)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let batch = ferrolap_types::align_batch_to_schema(batch, &schema)
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream,
        )))
    }
}

/// Drop repeated keys so duplicate IN keys yield each matching row once.
fn dedup_keys(keys: RecordBatch) -> DfResult<RecordBatch> {
    use datafusion::arrow::row::{RowConverter, SortField};

    if keys.num_rows() < 2 {
        return Ok(keys);
    }
    let fields = keys
        .schema()
        .fields()
        .iter()
        .map(|field| SortField::new(field.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields)?;
    let rows = converter.convert_columns(keys.columns())?;
    let mut seen = std::collections::HashSet::new();
    let keep = BooleanArray::from(
        (0..keys.num_rows())
            .map(|index| seen.insert(rows.row(index).as_ref().to_vec()))
            .collect::<Vec<_>>(),
    );
    if keep.true_count() == keys.num_rows() {
        return Ok(keys);
    }
    Ok(filter_record_batch(&keys, &keep)?)
}

fn filter_found(batch: RecordBatch, found: &BooleanArray) -> ferrolap_common::Result<RecordBatch> {
    if found.len() != batch.num_rows() {
        return Err(ferrolap_common::Error::internal(
            "point_lookup found mask length does not match batch rows",
        ));
    }
    if found.iter().all(|value| value == Some(true)) {
        return Ok(batch);
    }
    filter_record_batch(&batch, found).map_err(|error| {
        ferrolap_common::Error::internal(format!("filter point_lookup hits: {error}"))
    })
}
