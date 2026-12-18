use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, DataFusionError, Result as DfResult};
use datafusion::datasource::ViewTable;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::planner::object_name_to_table_reference;
use ferrolap_catalog::{KeysType, Orientation, ReadOptions, StoredView, TableMeta, table_head_key};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    ResolvedSnapshot, ScanRequest, SnapshotPinGuard, SnapshotSet, TableHandle, decode_table_head,
};
use ferrolap_types::{LogicalType, align_batch_to_schema, field_with_logical_type};
use futures::TryStreamExt;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use sqlparser::ast::{ObjectName, Query, Statement};

use super::float_cmp;
use super::information_schema;
use super::pk_lookup::point_lookup_keys;
use super::point_lookup_exec::PointLookupExec;
use super::pushdown::ScanColumns;
use super::scan_exec::StorageScanExec;
use super::{ParquetScan, QueryCatalog, identifiers, mysql_functions, query_error};

pub(super) type Schemas = BTreeMap<(String, String), SchemaRef>;

/// 已加载的外部表：键为解析后的物理表 (catalog, namespace, table)，
/// 值为加载时使用的快照选择器与 provider。
type ExternalTables =
    BTreeMap<(String, String, String), (crate::iceberg::SnapshotSelector, Arc<dyn TableProvider>)>;

/// 绑定栈元素：(表名, 版本子句选出的快照选择器, 视图展开路径)。
type PendingTable = (
    ObjectName,
    crate::iceberg::SnapshotSelector,
    Vec<(String, String)>,
);

pub(super) async fn bind_tables(
    session: &SessionContext,
    database: Option<&str>,
    source: QueryCatalog<'_>,
    references: crate::identifiers::TableRefs,
    candidate: Option<&CandidateView>,
) -> Result<(Schemas, SnapshotSet)> {
    let catalog = Arc::new(MemoryCatalogProvider::new());
    session.register_catalog("ferrolap", catalog.clone());

    let mut tables = BTreeMap::new();
    let mut views = BTreeMap::new();
    let mut information_schema_tables = BTreeSet::new();
    // 键是解析后的物理表 (catalog, namespace, table)，与引号写法无关；
    // 值同时记录加载该表时使用的快照选择器，用于发现同一物理表的冲突版本子句。
    let mut external_tables: ExternalTables = BTreeMap::new();
    // (表名, 版本子句选出的快照选择器, 视图展开路径)
    let mut stack: Vec<PendingTable> = references
        .into_iter()
        .map(|(name, selector)| (name, selector, Vec::new()))
        .collect();
    while let Some((name, selector, path)) = stack.pop() {
        let (mut db_name, mut table_name) = resolve_names(name.clone(), database)?;
        if information_schema::matches_schema_name(&db_name) {
            db_name = information_schema::SCHEMA_NAME.to_owned();
            if let Some(view) = information_schema::canonical_view_name(&table_name) {
                table_name = view.to_owned();
            }
        }
        let key = (db_name.clone(), table_name.clone());
        if path.iter().any(|existing| existing == &key) {
            return Err(view_cycle(&table_name));
        }
        if tables.contains_key(&key) || views.contains_key(&key) {
            continue;
        }
        if db_name == information_schema::SCHEMA_NAME {
            if selector != crate::iceberg::SnapshotSelector::Current {
                return Err(Error::unsupported(
                    "table version clause on information_schema is unsupported",
                ));
            }
            information_schema_tables.insert(table_name);
            continue;
        }
        if let Some((catalog_name, namespace)) = db_name.split_once(":::") {
            let key = (
                catalog_name.to_owned(),
                namespace.to_owned(),
                table_name.clone(),
            );
            if let Some((loaded_selector, _)) = external_tables.get(&key) {
                // 同一物理表再次出现：选择器相同可复用已加载的 provider；
                // 选择器不同（含不同引号写法、无版本子句与版本子句混用）必须报错，
                // 否则其中一个引用会静默读到另一个引用的快照。
                if *loaded_selector != selector {
                    return Err(Error::invalid_argument(format!(
                        "table '{catalog_name}.{namespace}.{table_name}' is referenced with conflicting version clauses in one statement"
                    )));
                }
                continue;
            }
            // M9-5B：外部表上的 `$snapshots` / `$refs` 后缀（大小写不敏感）表示元数据表。
            // 内部表不识别该后缀（上面的分支不会走到这里）。
            let provider = if let Some((base_table, kind)) =
                crate::iceberg::split_metadata_table_suffix(&table_name)
            {
                if selector != crate::iceberg::SnapshotSelector::Current {
                    return Err(Error::unsupported(format!(
                        "table version clause on metadata table '{catalog_name}.{namespace}.{table_name}' (${}) is unsupported",
                        kind.suffix()
                    )));
                }
                let metadata = crate::iceberg::load_external_table_metadata(
                    source.catalog,
                    catalog_name,
                    namespace,
                    base_table,
                )
                .await?;
                crate::iceberg::metadata_tables::metadata_table(
                    kind,
                    &format!("{catalog_name}.{namespace}.{base_table}"),
                    &metadata,
                )?
            } else {
                crate::iceberg::load_external_table_at(
                    source.catalog,
                    catalog_name,
                    namespace,
                    &table_name,
                    selector,
                )
                .await?
            };
            external_tables.insert(key, (selector, provider));
            continue;
        }
        if selector != crate::iceberg::SnapshotSelector::Current {
            return Err(Error::unsupported(
                "table version clause on an internal table is unsupported",
            ));
        }
        let db = source
            .catalog
            .database_by_name(&db_name)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DatabaseNotFound,
                    format!("database '{db_name}' not found"),
                )
            })?;
        let view = match candidate {
            // A view being validated shadows the published definition it would replace.
            Some(candidate)
                if candidate.database == db_name && candidate.view.name == table_name =>
            {
                candidate.view.clone()
            }
            _ => {
                if let Some(table) = source.catalog.table_by_name(db.id, &table_name).await? {
                    check_read_model(&table)?;
                    tables.insert(key, table);
                    continue;
                }
                source
                    .catalog
                    .view_by_name(db.id, &table_name)
                    .await?
                    .ok_or_else(|| table_not_found(&db_name, &table_name))?
            }
        };
        let mut next_path = path;
        next_path.push(key.clone());
        let mut query = parse_view_query(&view.query)?;
        // Unqualified names in a view belong to the view's database, not the caller's.
        for (dep, dep_selector) in identifiers::resolve_view_tables(&mut query, &db_name)? {
            stack.push((dep, dep_selector, next_path.clone()));
        }
        views.insert(key, view);
    }

    let mut schemas = BTreeMap::new();
    let mut snapshots = SnapshotSet::default();
    if !tables.is_empty() {
        // Resolve all heads at one metadata revision before opening any readers.
        let keys: Vec<_> = tables
            .values()
            .map(|table| table_head_key(table.id))
            .collect();
        let (_, heads) = source
            .metadata
            .get_many(&keys, ReadOptions::default())
            .await
            .map_err(|error| {
                Error::internal(format!("could not read table heads for SELECT: {error}"))
            })?;
        // 先为所有表头登记 pin，再加载任何 Snapshot，缩小登记与加载之间的窗口。
        let mut bound = Vec::new();
        for (((db, name), table), raw) in tables.into_iter().zip(heads) {
            let head = decode_table_head(&raw.ok_or_else(|| table_not_found(&db, &name))?)?;
            let pin = source
                .snapshot_pins
                .as_ref()
                .map(|registry| registry.pin(table.id, head.snapshot_path.clone()));
            bound.push((db, name, table, head, pin));
        }
        for (db, name, table, head, pin) in bound {
            let handle = source.format.open(&table, source.objects.clone())?;
            let snapshot = handle.load_snapshot(&head).await?;
            snapshots.by_table.insert(table.id, snapshot.clone());

            let provider = Arc::new(SnapshotTable::new(
                &table,
                handle,
                snapshot,
                source.parquet_scan,
                pin,
            ));
            register_provider(&catalog, &db, name.clone(), provider.clone())?;
            schemas.insert((db, name), provider.schema());
        }
    }

    for ((catalog_name, namespace, table_name), (_selector, provider)) in external_tables {
        let table_name_for_session = table_name.clone();
        let external_catalog = match session.catalog(&catalog_name) {
            Some(existing) => existing,
            None => {
                let created = Arc::new(MemoryCatalogProvider::new());
                session.register_catalog(&catalog_name, created.clone());
                created
            }
        };
        let schema = match external_catalog.schema(&namespace) {
            Some(schema) => schema,
            None => {
                let schema = Arc::new(MemorySchemaProvider::new());
                external_catalog
                    .register_schema(&namespace, schema.clone())
                    .map_err(query_error)?;
                schema
            }
        };
        if !schema.table_exist(&table_name) {
            schema
                .register_table(table_name.clone(), Arc::clone(&provider))
                .map_err(query_error)?;
        }
        schemas.insert(
            (format!("{catalog_name}.{namespace}"), table_name.clone()),
            provider.schema(),
        );
        // `USE <catalog>.<namespace>` 把当前库记为 `<catalog>:::<namespace>`，
        // 单段表名按默认 catalog `ferrolap` 下的该 schema 解析。把外部表同时登记到
        // 这里，使 `USE` 之后的单段引用（含 M9-5B 的 `<table>$snapshots` / `<table>$refs`）
        // 能找到已绑定的 provider。
        let session_schema_name = format!("{catalog_name}:::{namespace}");
        if database == Some(session_schema_name.as_str()) {
            register_provider(
                &catalog,
                &session_schema_name,
                table_name_for_session.clone(),
                Arc::clone(&provider),
            )?;
            schemas.insert(
                (session_schema_name, table_name_for_session),
                provider.schema(),
            );
        }
    }
    register_views(session, &catalog, &mut schemas, views).await?;
    information_schema::register(
        &catalog,
        source.catalog,
        &information_schema_tables,
        &mut schemas,
    )
    .await?;
    Ok((schemas, snapshots))
}

fn resolve_names(name: ObjectName, database: Option<&str>) -> Result<(String, String)> {
    let reference = object_name_to_table_reference(name, false).map_err(query_error)?;
    if let Some(catalog) = reference.catalog()
        && catalog != "ferrolap"
    {
        let schema = reference.schema().ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "external table '{catalog}.{}' is missing a namespace",
                    reference.table()
                ),
            )
        })?;
        return Ok((
            format!("{catalog}:::{schema}"),
            reference.table().to_owned(),
        ));
    }
    let db_name = reference
        .schema()
        .or(database)
        .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
    Ok((db_name.to_owned(), reference.table().to_owned()))
}

/// A view definition checked before CREATE VIEW publishes it.
pub(super) struct CandidateView {
    /// Database that will own the view.
    pub(super) database: String,
    /// Definition to validate.
    pub(super) view: StoredView,
}

fn parse_view_query(sql: &str) -> Result<Query> {
    let mut statements = parse_statements(sql)?;
    if statements.len() != 1 {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "view definition must be a single SELECT",
        ));
    }
    match statements.pop() {
        Some(ParsedStatement::Sql(statement)) => match *statement {
            Statement::Query(query) => {
                // Same read-only rule as a top-level SELECT.
                identifiers::check_read_only(&query)?;
                Ok(*query)
            }
            _ => Err(Error::new(
                ErrorKind::InvalidArgument,
                "view definition must be a SELECT",
            )),
        },
        _ => Err(Error::new(
            ErrorKind::InvalidArgument,
            "view definition must be a SELECT",
        )),
    }
}

fn view_cycle(name: &str) -> Error {
    Error::new(
        ErrorKind::InvalidArgument,
        format!("view '{name}' has a recursive definition"),
    )
}

fn register_provider(
    catalog: &MemoryCatalogProvider,
    db: &str,
    name: String,
    provider: Arc<dyn TableProvider>,
) -> Result<()> {
    let schema = match catalog.schema(db) {
        Some(schema) => schema,
        None => {
            let schema = Arc::new(MemorySchemaProvider::new());
            catalog
                .register_schema(db, schema.clone())
                .map_err(query_error)?;
            schema
        }
    };
    schema.register_table(name, provider).map_err(query_error)?;
    Ok(())
}

fn alias_view_columns(plan: LogicalPlan, columns: &[String]) -> Result<LogicalPlan> {
    let schema = plan.schema().clone();
    if columns.len() != schema.fields().len() {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!(
                "view column list has {} names, query has {} columns",
                columns.len(),
                schema.fields().len()
            ),
        ));
    }
    let exprs = (0..columns.len()).map(|index| {
        let (relation, field) = schema.qualified_field(index);
        Expr::Column(Column::new(relation.cloned(), field.name())).alias(&columns[index])
    });
    LogicalPlanBuilder::from(plan)
        .project(exprs)
        .and_then(|builder| builder.build())
        .map_err(query_error)
}

async fn register_views(
    session: &SessionContext,
    catalog: &MemoryCatalogProvider,
    schemas: &mut Schemas,
    mut views: BTreeMap<(String, String), StoredView>,
) -> Result<()> {
    while !views.is_empty() {
        let mut progressed = false;
        let keys: Vec<_> = views.keys().cloned().collect();
        for key in keys {
            let view = &views[&key];
            let mut query = parse_view_query(&view.query)?;
            mysql_functions::rewrite_intervals(&mut query)?;
            mysql_functions::rewrite_collate(&mut query)?;
            let pending_dep = identifiers::resolve_view_tables(&mut query, &key.0)?
                .into_iter()
                .any(|(name, _selector)| {
                    resolve_names(name, Some(&key.0))
                        .is_ok_and(|dep| views.contains_key(&dep) && dep != key)
                });
            if pending_dep {
                continue;
            }
            identifiers::rewrite(&mut query, Some(&key.0), schemas, &session.state())?;
            let statement = Statement::Query(Box::new(query));
            // Boxed: the planner future is large and views plan inside the caller's future.
            let state = session.state();
            let mut plan =
                Box::pin(state.statement_to_plan(DfStatement::Statement(Box::new(statement))))
                    .await
                    .map_err(query_error)?;
            if !view.columns.is_empty() {
                plan = alias_view_columns(plan, &view.columns)?;
            }
            let provider = Arc::new(ViewTable::new(plan, Some(view.query.clone())));
            register_provider(catalog, &key.0, key.1.clone(), provider.clone())?;
            schemas.insert(key.clone(), provider.schema());
            views.remove(&key);
            progressed = true;
        }
        if !progressed {
            let name = views
                .keys()
                .next()
                .map(|(_, name)| name.as_str())
                .unwrap_or("view");
            return Err(view_cycle(name));
        }
    }
    Ok(())
}

fn table_not_found(db: &str, table: &str) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("table '{db}.{table}' not found"),
    )
}

fn check_read_model(table: &TableMeta) -> Result<()> {
    match table.orientation {
        Orientation::Hybrid => Err(Error::unsupported(
            "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
        )),
        Orientation::Column
            if table.keys_type == KeysType::DupKeys && table.primary_key.is_empty() =>
        {
            Ok(())
        }
        Orientation::Row
            if matches!(
                table.keys_type,
                KeysType::PrimaryKeys | KeysType::UniqueKeys
            ) && !table.primary_key.is_empty() =>
        {
            Ok(())
        }
        Orientation::Column
            if matches!(
                table.keys_type,
                KeysType::PrimaryKeys | KeysType::UniqueKeys
            ) =>
        {
            Err(Error::unsupported(
                "column orientation with primary key / unique key tables is not implemented",
            ))
        }
        _ => Err(Error::unsupported(
            "this table model is not implemented for queries",
        )),
    }
}

/// 从目录列生成查询使用的 Arrow 模式。
///
/// 每个字段带 `PARQUET_FIELD_ID_META_KEY` = `ColumnId`，供列存扫描的
/// field-id 适配器在列改名后仍按 id 对齐（O8 / S12）。
pub fn table_schema(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|column| {
                let field =
                    field_with_logical_type(&column.name, &column.logical_type, column.nullable);
                let mut metadata = field.metadata().clone();
                metadata.insert(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    column.id.0.to_string(),
                );
                field.with_metadata(metadata)
            })
            .collect::<Vec<_>>(),
    ))
}

struct SnapshotTable {
    table: TableMeta,
    schema: SchemaRef,
    columns: Vec<ColumnId>,
    types: Vec<LogicalType>,
    handle: Arc<dyn TableHandle>,
    snapshot: Arc<ResolvedSnapshot>,
    parquet_scan: Option<ParquetScan>,
    /// 查询结束、本表 provider 释放时注销固定的 Snapshot。
    _pin: Option<SnapshotPinGuard>,
}

impl SnapshotTable {
    fn new(
        table: &TableMeta,
        handle: Arc<dyn TableHandle>,
        snapshot: Arc<ResolvedSnapshot>,
        parquet_scan: Option<ParquetScan>,
        pin: Option<SnapshotPinGuard>,
    ) -> Self {
        Self {
            table: table.clone(),
            schema: table_schema(table),
            columns: table.columns.iter().map(|column| column.id).collect(),
            types: table
                .columns
                .iter()
                .map(|column| column.logical_type.clone())
                .collect(),
            handle,
            snapshot,
            parquet_scan,
            _pin: pin,
        }
    }
}

impl SnapshotTable {
    /// 把下推到本表的过滤条件合成一个基于完整表 schema 的物理谓词，交给
    /// `ParquetSource` 做 row group / 页 / Bloom 裁剪；精确过滤仍在扫描之上。
    /// 浮点比较（含已改写的 IEEE 内部函数）不交给 Parquet 统计裁剪，以免
    /// 页 / row group 仍按 Arrow totalOrder 错跳；由残余 Filter 按数值序求值。
    fn physical_predicate(
        &self,
        state: &dyn Session,
        filters: &[Expr],
    ) -> DfResult<Option<Arc<dyn PhysicalExpr>>> {
        let Some(predicate) = conjunction(filters.iter().cloned()) else {
            return Ok(None);
        };
        // 表 schema 不带限定名，先去掉列引用上的表限定。
        let predicate = predicate
            .transform(|expr| {
                Ok(match expr {
                    Expr::Column(column) if column.relation.is_some() => {
                        Transformed::yes(Expr::Column(Column::new_unqualified(column.name)))
                    }
                    other => Transformed::no(other),
                })
            })?
            .data;
        let schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let Some(predicate) = float_cmp::strip_float_cmp_for_parquet(predicate, &schema)? else {
            return Ok(None);
        };
        state.create_physical_expr(predicate, &schema).map(Some)
    }

    fn scan_columns(&self) -> ScanColumns<'_> {
        ScanColumns {
            schema: &self.schema,
            ids: &self.columns,
            types: &self.types,
        }
    }
}

impl std::fmt::Debug for SnapshotTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotTable")
            .field("snapshot", &self.snapshot.snapshot_path)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for SnapshotTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// 查询层的下推契约（§9.3 S2）：能转换成存储 IR 的过滤条件一律向
    /// DataFusion 报 `Inexact`，不能转换的报 `Unsupported`；两种情况下
    /// DataFusion 都在扫描之上保留精确过滤。这与 `EXPLAIN` 中
    /// `StorageScanExec` 的 `pushdown` 列不是一回事：那一列由存储层按「是否
    /// 有统计或分桶可用」逐条判定，已转换的谓词在没有可用统计时仍显示
    /// `Unsupported`。
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let columns = self.scan_columns();
        Ok(filters
            .iter()
            .map(|filter| {
                if columns.convert_filter(filter).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(self.schema.project(indices)?),
            None => self.schema.clone(),
        };
        let projection_indices = match projection {
            Some(indices) => indices.clone(),
            None => (0..self.schema.fields().len()).collect::<Vec<_>>(),
        };
        if let Some(keys) = point_lookup_keys(&self.table, &self.schema, filters)
            .map_err(|error| DataFusionError::External(Box::new(error)))?
        {
            if self.handle.point_lookup().is_none() {
                return Err(DataFusionError::External(Box::new(Error::unsupported(
                    "point lookup is required for primary-key equality / IN on this table",
                ))));
            }
            // Point lookup consumes the PK predicates; residual filters are not allowed
            // by point_lookup_keys, so LIMIT can apply after the lookup via DataFusion.
            let _ = limit;
            return Ok(Arc::new(PointLookupExec::try_new(
                schema,
                Arc::clone(&self.handle),
                Arc::clone(&self.snapshot),
                keys,
                projection_indices,
            )?));
        }
        let columns = self.scan_columns();
        let predicates: Vec<_> = filters
            .iter()
            .filter_map(|filter| columns.convert_filter(filter))
            .collect();
        // 有残余过滤时不把 LIMIT 传给扫描（定案门禁 C / O9）。
        let scan_limit = limit.filter(|_| filters.is_empty());
        let request = ScanRequest {
            projection: projection
                .map(|indices| indices.iter().map(|&index| self.columns[index]).collect()),
            predicates,
            limit: scan_limit,
            buckets: None,
            target_partitions: 1,
        };
        let plan = self
            .handle
            .reader(self.snapshot.clone())
            .and_then(|reader| reader.plan(&request))
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        // S1-AB：parquet_scan 仅服务列存表；行存全表扫描走 TableReader，避免把
        // RowSegment 计划误交给 build_parquet_exec。
        if self.table.orientation == Orientation::Column
            && let Some(scan) = &self.parquet_scan
        {
            // 列存：DataFusion 直接读 Parquet，元数据走缓存读取工厂（§7、§9.4）。
            let predicate = self.physical_predicate(state, filters)?;
            let input = (scan.build)(
                &plan,
                self.schema.clone(),
                projection.map(Vec::as_slice),
                predicate,
                scan_limit,
                state.runtime_env(),
            )?;
            return Ok(Arc::new(StorageScanExec::new(
                input,
                plan.pruning,
                plan.pushdown,
                scan_limit,
            )));
        }
        let partition = SnapshotPartition {
            schema: schema.clone(),
            handle: self.handle.clone(),
            snapshot: self.snapshot.clone(),
            request,
        };
        let input = Arc::new(StreamingTableExec::try_new(
            schema,
            vec![Arc::new(partition)],
            None,
            None,
            false,
            scan_limit,
        )?);
        Ok(Arc::new(StorageScanExec::new(
            input,
            plan.pruning,
            plan.pushdown,
            scan_limit,
        )))
    }
}

struct SnapshotPartition {
    schema: SchemaRef,
    handle: Arc<dyn TableHandle>,
    snapshot: Arc<ResolvedSnapshot>,
    request: ScanRequest,
}

impl std::fmt::Debug for SnapshotPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotPartition")
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for SnapshotPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let stream = self
            .handle
            .reader(self.snapshot.clone())
            .and_then(|reader| reader.scan(self.request.clone()));
        // Storage batches carry the storage schema; re-label them with the
        // declared scan schema (logical-type metadata) without copying data.
        let schema = self.schema.clone();
        let batches = futures::stream::iter([stream])
            .try_flatten()
            .and_then(move |batch| futures::future::ready(align_batch_to_schema(batch, &schema)))
            .map_err(|error| DataFusionError::External(Box::new(error)));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}
