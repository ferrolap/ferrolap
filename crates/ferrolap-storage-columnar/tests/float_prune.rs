//! 门禁 C：文件级浮点裁剪等价矩阵。
//!
//! 同一批 SQL 的结果（行内容，不只行数）必须与在全部行上按 IEEE 数值序求值的
//! 预言一致，等价于关闭文件级浮点 min/max 裁剪后再做残余过滤。允许裁的用例
//! 须减少打开文件数；`<>` / `NOT (=)` / `NOT IN` / `isnan` 不得因 min/max 少打开
//! 文件。有残余过滤时 `LIMIT` 不得让扫描少打开文件。下推种类为 `Inexact`。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{Array, ArrayRef, Float32Array, Float64Array, Int64Array};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    BucketScheme, CatalogStore, ColumnMeta, CommitExtras, MemMetaStore, MetaCatalogStore,
    MetaStore, ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, SchedulingGroupId, TxnId};
use ferrolap_query::{DataFusionExecutor, ParquetScan, QueryCatalog, QueryContext};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    CmpOp, CommitOutcome, Committer, ScanPredicate, ScanRequest, StatValue, TableFormat,
    TableHandle, WriteOptions, WriteSource, decode_manifest, decode_snapshot, decode_table_head,
    encode_manifest, encode_snapshot, initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteOptions, build_parquet_exec};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio_util::sync::CancellationToken;

const QNAN: f64 = f64::NAN;
const PAYLOAD_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0001);
const NEG_NAN: f64 = f64::from_bits(0xFFF8_0000_0000_0000);
const SUBNORMAL: f64 = f64::from_bits(1);

#[derive(Clone, Debug)]
struct Row {
    id: i64,
    d: Option<f64>,
    f: Option<f32>,
}

fn col(id: u64, name: &str, logical_type: LogicalType) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable: true,
        comment: None,
    }
}

fn ieee_eq(left: f64, right: f64) -> bool {
    left == right
}

fn ieee_lt(left: f64, right: f64) -> bool {
    left < right
}

fn ieee_le(left: f64, right: f64) -> bool {
    left <= right
}

fn ieee_gt(left: f64, right: f64) -> bool {
    left > right
}

fn ieee_ge(left: f64, right: f64) -> bool {
    left >= right
}

struct Fixture {
    catalog: MetaCatalogStore<dyn MetaStore>,
    meta: Arc<dyn MetaStore>,
    format: ColumnarFormat,
    objects: Arc<dyn object_store::ObjectStore>,
    executor: Arc<DataFusionExecutor>,
    rows: Vec<Row>,
    parquet: AtomicBool,
    files: u32,
    table: TableMeta,
    all_nan: String,
    all_null: String,
    min_only: String,
    max_only: String,
    float_round: String,
}

impl Fixture {
    async fn new() -> Self {
        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let executor = Arc::new(DataFusionExecutor::new());
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let catalog = MetaCatalogStore::new(Arc::clone(&meta));
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(ColumnarWriteOptions::default());
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let mut table = TableMeta::duplicate_column(
            id,
            db,
            "t",
            vec![
                col(1, "id", LogicalType::BigInt),
                col(2, "d", LogicalType::Float64),
                col(3, "f", LogicalType::Float32),
            ],
        );
        table.clustering_key = vec![ColumnId(1)];
        table.bucket_scheme = BucketScheme::Hash {
            columns: vec![ColumnId(1)],
            buckets: 1,
        };
        let head = format.create(&table, Arc::clone(&objects)).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table.id, &head).unwrap(),
            )
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(
            table
                .columns
                .iter()
                .map(|c| Field::new(c.name.clone(), c.arrow_type(), true))
                .collect::<Vec<_>>(),
        ));

        // 每个提交一个文件，覆盖定案等价矩阵的数据形状。
        let groups: Vec<Vec<Row>> = vec![
            // 有限值与各类 NaN 混合，边界为有限。
            vec![
                row(1, Some(1.0), Some(1.0)),
                row(2, Some(2.0), Some(2.0)),
                row(3, Some(QNAN), Some(f32::NAN)),
                row(4, Some(PAYLOAD_NAN), Some(f32::from_bits(0x7FC0_0001))),
                row(5, Some(NEG_NAN), Some(f32::from_bits(0xFFC0_0000))),
                row(6, None, None),
            ],
            // 全 NaN：min/max 为 None，null_count < num_rows。
            vec![
                row(10, Some(QNAN), Some(f32::NAN)),
                row(11, Some(PAYLOAD_NAN), Some(f32::from_bits(0x7FC0_0001))),
                row(12, Some(NEG_NAN), Some(f32::from_bits(0xFFC0_0000))),
            ],
            // 全 NULL。
            vec![row(20, None, None), row(21, None, None)],
            // 有限值与 NULL 混合。
            vec![row(30, Some(10.0), Some(10.0)), row(31, None, None)],
            // ±0。
            vec![
                row(40, Some(0.0), Some(0.0)),
                row(41, Some(-0.0), Some(-0.0)),
            ],
            // +Inf。
            vec![row(50, Some(f64::INFINITY), Some(f32::INFINITY))],
            // -Inf。
            vec![row(60, Some(f64::NEG_INFINITY), Some(f32::NEG_INFINITY))],
            // 有限与 +Inf 混合（上界为 +Inf）。
            vec![
                row(70, Some(100.0), Some(100.0)),
                row(71, Some(f64::INFINITY), Some(f32::INFINITY)),
            ],
            // 次正规。
            vec![row(80, Some(SUBNORMAL), Some(f32::from_bits(1)))],
            // 同一有限值夹 NaN：<> 该值必须保留文件并返回 NaN 行。
            vec![
                row(90, Some(7.0), Some(7.0)),
                row(91, Some(QNAN), Some(f32::NAN)),
            ],
            // FLOAT 的 0.1：与双精度字面量 0.1 不相等。
            vec![row(100, Some(f64::from(0.1f32)), Some(0.1))],
            // 单侧边界（写入后去掉 max）：200 与 NaN。
            vec![
                row(110, Some(200.0), Some(200.0)),
                row(111, Some(QNAN), Some(f32::NAN)),
            ],
            // 单侧边界（写入后去掉 min）：-200 与 NaN。
            vec![
                row(120, Some(-200.0), Some(-200.0)),
                row(121, Some(QNAN), Some(f32::NAN)),
            ],
            // FLOAT 整数常量舍入：16777217 在 f32 中为 16777216。
            vec![row(130, Some(16_777_216.0), Some(16_777_216.0))],
        ];

        let mut rows = Vec::new();
        for (commit, group) in groups.iter().enumerate() {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(
                    group.iter().map(|r| Some(r.id)).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    group.iter().map(|r| r.d).collect::<Vec<_>>(),
                )),
                Arc::new(Float32Array::from(
                    group.iter().map(|r| r.f).collect::<Vec<_>>(),
                )),
            ];
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let handle = format.open(&table, Arc::clone(&objects)).unwrap();
            let mut writer = handle
                .writer(
                    TxnId(commit as u64 + 1),
                    WriteOptions {
                        expected_schema_version: 0,
                        source: WriteSource::Insert,
                        memory_quota: None,
                        deadline: None,
                    },
                )
                .await
                .unwrap();
            writer.write(batch).await.unwrap();
            let pending = writer.finish().await.unwrap();
            let outcome = format
                .committer(Arc::clone(&objects))
                .unwrap()
                .commit(table.id, pending, CommitExtras::default())
                .await
                .unwrap();
            assert!(matches!(outcome, CommitOutcome::Committed(_)));
            rows.extend(group.iter().cloned());
        }

        patch_one_sided_float_bounds(meta.as_ref(), table.id, objects.as_ref()).await;
        // 新的 Format 避免命中写入过程中缓存的 Snapshot。
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(ColumnarWriteOptions::default());

        let all_nan = file_path_for_ids(meta.as_ref(), table.id, objects.as_ref(), 10, 12).await;
        let all_null = file_path_for_ids(meta.as_ref(), table.id, objects.as_ref(), 20, 21).await;
        let min_only = file_path_for_ids(meta.as_ref(), table.id, objects.as_ref(), 110, 111).await;
        let max_only = file_path_for_ids(meta.as_ref(), table.id, objects.as_ref(), 120, 121).await;
        let float_round =
            file_path_for_ids(meta.as_ref(), table.id, objects.as_ref(), 130, 130).await;

        let fx = Self {
            catalog,
            meta,
            format,
            objects,
            executor,
            rows,
            parquet: AtomicBool::new(false),
            files: 0,
            table,
            all_nan,
            all_null,
            min_only,
            max_only,
            float_round,
        };
        let (_, _, _, files, _) = counts(&fx.explain("id >= 0").await);
        assert!(files >= 14, "expected one file per commit, got {files}");
        Self { files, ..fx }
    }

    fn use_parquet(&self, on: bool) {
        self.parquet.store(on, Ordering::SeqCst);
    }

    /// 同一批数据上关闭文件级浮点 min/max 裁剪：去掉已发布统计中的 `F64`
    /// 边界，保留 NULL 计数。仅用于门禁 C 开关对照，不是产品配置。
    async fn without_float_bounds(&self) -> Self {
        let objects = copy_objects(self.objects.as_ref()).await;
        strip_published_float_bounds(self.meta.as_ref(), self.table.id, objects.as_ref()).await;
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&self.meta))
            .with_write_options(ColumnarWriteOptions::default());
        Self {
            catalog: MetaCatalogStore::new(Arc::clone(&self.meta)),
            meta: Arc::clone(&self.meta),
            format,
            objects,
            executor: Arc::new(DataFusionExecutor::new()),
            rows: self.rows.clone(),
            parquet: AtomicBool::new(self.parquet.load(Ordering::SeqCst)),
            files: self.files,
            table: self.table.clone(),
            all_nan: self.all_nan.clone(),
            all_null: self.all_null.clone(),
            min_only: self.min_only.clone(),
            max_only: self.max_only.clone(),
            float_round: self.float_round.clone(),
        }
    }

    async fn sql(&self, sql: &str) -> Vec<RecordBatch> {
        let mut statements = parse_statements(sql).unwrap();
        let ParsedStatement::Sql(statement) = statements.remove(0) else {
            panic!("{sql}")
        };
        let ctx = QueryContext {
            query_id: 1,
            group: SchedulingGroupId::Default,
            memory_limit: None,
            memory_limit_percent: None,
            deadline: None,
            cancel: CancellationToken::new(),
            snapshots: Arc::default(),
        };
        let source = QueryCatalog {
            catalog: &self.catalog,
            metadata: self.meta.as_ref(),
            format: &self.format,
            objects: Arc::clone(&self.objects),
            parquet_scan: self.parquet.load(Ordering::SeqCst).then_some(ParquetScan {
                build: build_parquet_exec,
            }),
            snapshot_pins: None,
        };
        let (_, stream) = self
            .executor
            .execute_sql(*statement, ctx, Some("db"), source)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        stream.try_collect().await.unwrap()
    }

    async fn ids(&self, filter: &str) -> Vec<i64> {
        let batches = self
            .sql(&format!("SELECT id FROM t WHERE {filter} ORDER BY id"))
            .await;
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap())
            })
            .collect()
    }

    async fn explain_sql(&self, sql: &str) -> String {
        let batches = self.sql(sql).await;
        let mut text = String::new();
        for batch in &batches {
            let plans = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for row in 0..plans.len() {
                text.push_str(plans.value(row));
                text.push('\n');
            }
        }
        text
    }

    async fn explain(&self, filter: &str) -> String {
        self.explain_sql(&format!("EXPLAIN SELECT id FROM t WHERE {filter}"))
            .await
    }

    async fn explain_verbose(&self, filter: &str) -> String {
        self.explain_sql(&format!("EXPLAIN VERBOSE SELECT id FROM t WHERE {filter}"))
            .await
    }
    fn oracle(&self, keep: impl Fn(&Row) -> bool) -> Vec<i64> {
        let mut ids: Vec<i64> = self.rows.iter().filter(|r| keep(r)).map(|r| r.id).collect();
        ids.sort_unstable();
        ids
    }
}

fn row(id: i64, d: Option<f64>, f: Option<f32>) -> Row {
    Row { id, d, f }
}

fn f64_stat(value: f64) -> StatValue {
    StatValue::F64(value.to_bits())
}

fn compare_d(op: CmpOp, value: f64) -> ScanPredicate {
    ScanPredicate::Compare {
        col: ColumnId(2),
        op,
        value: f64_stat(value),
    }
}

async fn published_snapshot(
    meta: &dyn MetaStore,
    table_id: ferrolap_common::TableId,
    objects: &dyn ObjectStore,
) -> (
    ferrolap_storage_api::TableHead,
    ferrolap_storage_api::Snapshot,
) {
    let raw = meta
        .get(table_head_key(table_id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    let bytes = objects
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = decode_snapshot(&head.snapshot_path, &bytes).unwrap();
    (head, snapshot)
}

/// 复制对象存储，供「关闭浮点 min/max 裁剪」对照使用，不改生产数据。
async fn copy_objects(src: &dyn ObjectStore) -> Arc<dyn object_store::ObjectStore> {
    let dst: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let mut listing = src.list(None);
    while let Some(meta) = listing.try_next().await.unwrap() {
        let bytes = src
            .get(&meta.location)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        dst.put(&meta.location, bytes.into()).await.unwrap();
    }
    dst
}

fn clear_float_bounds_stats(stats: &mut ferrolap_storage_api::ColumnStats) {
    if matches!(stats.min, Some(StatValue::F64(_))) || matches!(stats.max, Some(StatValue::F64(_)))
    {
        stats.min = None;
        stats.max = None;
    }
}

fn clear_float_bounds_range(range: &mut ferrolap_storage_api::ColumnRange) {
    if matches!(range.min, Some(StatValue::F64(_))) || matches!(range.max, Some(StatValue::F64(_)))
    {
        range.min = None;
        range.max = None;
    }
}

/// 去掉已发布 Snapshot / Manifest 中的浮点 min/max，保留 NULL 计数。
async fn strip_published_float_bounds(
    meta: &dyn MetaStore,
    table_id: ferrolap_common::TableId,
    objects: &dyn ObjectStore,
) {
    let (head, mut snapshot) = published_snapshot(meta, table_id, objects).await;
    for manifest_ref in &mut snapshot.manifests {
        let path = ObjectPath::from(manifest_ref.path.as_str());
        let bytes = objects.get(&path).await.unwrap().bytes().await.unwrap();
        let mut manifest = decode_manifest(&manifest_ref.path, &bytes).unwrap();
        for file in &mut manifest.files {
            for stats in &mut file.columns {
                clear_float_bounds_stats(stats);
            }
        }
        objects
            .put(&path, encode_manifest(&manifest).unwrap().into())
            .await
            .unwrap();
        for stats in &mut manifest_ref.columns {
            clear_float_bounds_stats(stats);
        }
        for range in &mut manifest_ref.column_ranges {
            clear_float_bounds_range(range);
        }
    }
    objects
        .put(
            &ObjectPath::from(head.snapshot_path.as_str()),
            encode_snapshot(&snapshot).unwrap().into(),
        )
        .await
        .unwrap();
}

async fn file_path_for_ids(
    meta: &dyn MetaStore,
    table_id: ferrolap_common::TableId,
    objects: &dyn ObjectStore,
    id_min: i64,
    id_max: i64,
) -> String {
    let (_, snapshot) = published_snapshot(meta, table_id, objects).await;
    for manifest_ref in &snapshot.manifests {
        let bytes = objects
            .get(&ObjectPath::from(manifest_ref.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let manifest = decode_manifest(&manifest_ref.path, &bytes).unwrap();
        for file in &manifest.files {
            let id = file
                .columns
                .iter()
                .find(|stats| stats.column_id == ColumnId(1))
                .unwrap();
            if id.min == Some(StatValue::Int64(id_min)) && id.max == Some(StatValue::Int64(id_max))
            {
                return file.path.clone();
            }
        }
    }
    panic!("no file with id range [{id_min}, {id_max}]");
}

/// 把 id∈[110,111] 的文件改为只有 min，把 id∈[120,121] 的文件改为只有 max。
/// 同时改写 Snapshot 里 ManifestRef 的汇总统计，否则清单级裁剪仍会用两侧边界
/// 把整份 manifest 跳过。
async fn patch_one_sided_float_bounds(
    meta: &dyn MetaStore,
    table_id: ferrolap_common::TableId,
    objects: &dyn ObjectStore,
) {
    let (head, mut snapshot) = published_snapshot(meta, table_id, objects).await;
    let mut min_only_manifests = Vec::new();
    let mut max_only_manifests = Vec::new();
    for manifest_ref in &snapshot.manifests {
        let bytes = objects
            .get(&ObjectPath::from(manifest_ref.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mut manifest = decode_manifest(&manifest_ref.path, &bytes).unwrap();
        let mut changed = false;
        for file in &mut manifest.files {
            let id = file
                .columns
                .iter()
                .find(|stats| stats.column_id == ColumnId(1))
                .cloned()
                .unwrap();
            let drop_max =
                id.min == Some(StatValue::Int64(110)) && id.max == Some(StatValue::Int64(111));
            let drop_min =
                id.min == Some(StatValue::Int64(120)) && id.max == Some(StatValue::Int64(121));
            if !drop_max && !drop_min {
                continue;
            }
            for stats in &mut file.columns {
                if stats.column_id == ColumnId(2) || stats.column_id == ColumnId(3) {
                    assert!(stats.min.is_some() && stats.max.is_some(), "{stats:?}");
                    if drop_max {
                        stats.max = None;
                    } else {
                        stats.min = None;
                    }
                }
            }
            changed = true;
            if drop_max {
                min_only_manifests.push(manifest_ref.path.clone());
            } else {
                max_only_manifests.push(manifest_ref.path.clone());
            }
        }
        if changed {
            objects
                .put(
                    &ObjectPath::from(manifest_ref.path.as_str()),
                    encode_manifest(&manifest).unwrap().into(),
                )
                .await
                .unwrap();
        }
    }
    assert_eq!(min_only_manifests.len(), 1, "{min_only_manifests:?}");
    assert_eq!(max_only_manifests.len(), 1, "{max_only_manifests:?}");
    for manifest_ref in &mut snapshot.manifests {
        let drop_max = min_only_manifests
            .iter()
            .any(|path| path == &manifest_ref.path);
        let drop_min = max_only_manifests
            .iter()
            .any(|path| path == &manifest_ref.path);
        if !drop_max && !drop_min {
            continue;
        }
        for stats in &mut manifest_ref.columns {
            if stats.column_id == ColumnId(2) || stats.column_id == ColumnId(3) {
                if drop_max {
                    stats.max = None;
                } else {
                    stats.min = None;
                }
            }
        }
        for range in &mut manifest_ref.column_ranges {
            if range.column_id == ColumnId(2) || range.column_id == ColumnId(3) {
                if drop_max {
                    range.max = None;
                } else {
                    range.min = None;
                }
            }
        }
    }
    objects
        .put(
            &ObjectPath::from(head.snapshot_path.as_str()),
            encode_snapshot(&snapshot).unwrap().into(),
        )
        .await
        .unwrap();
}

impl Fixture {
    async fn kept_files(&self, predicate: ScanPredicate) -> Vec<String> {
        let handle: std::sync::Arc<dyn TableHandle> = self
            .format
            .open(&self.table, Arc::clone(&self.objects))
            .unwrap();
        let raw = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        let head = decode_table_head(&raw).unwrap();
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let plan = handle
            .reader(snapshot)
            .unwrap()
            .plan(&ScanRequest {
                projection: None,
                predicates: vec![predicate],
                limit: None,
                buckets: None,
                target_partitions: 1,
            })
            .unwrap();
        plan.file_groups
            .iter()
            .flatten()
            .map(|file| file.path.to_string())
            .collect()
    }

    /// Parquet 路径的 SQL EXPLAIN VERBOSE 会列出全部扫描文件；读路径的 StreamingTableExec 不列路径。
    fn sql_file_paths(explain: &str) -> Option<Vec<String>> {
        let line = explain
            .lines()
            .find(|line| line.contains("DataSourceExec:") && line.contains("file_groups="))?;
        let start = line.find("[[")?;
        let rest = &line[start + 2..];
        let end = rest.find("]]")?;
        Some(
            rest[..end]
                .split(',')
                .map(|item| item.trim().to_string())
                .filter(|item| !item.is_empty())
                .collect(),
        )
    }

    async fn assert_sql_keeps(&self, filter: &str, must_keep: &[&str], must_drop: &[&str]) {
        if !self.parquet.load(Ordering::SeqCst) {
            return;
        }
        let explain = self.explain_verbose(filter).await;
        let paths = Self::sql_file_paths(&explain)
            .unwrap_or_else(|| panic!("SQL plan has no file paths: {explain}"));
        for path in must_keep {
            assert!(
                paths.iter().any(|kept| kept == path),
                "{filter} SQL plan must keep {path}: {paths:?}
{explain}"
            );
        }
        for path in must_drop {
            assert!(
                !paths.iter().any(|kept| kept == path),
                "{filter} SQL plan must drop {path}: {paths:?}
{explain}"
            );
        }
    }
}

fn counts(explain: &str) -> (u32, u32, u32, u32, String) {
    let line = explain
        .lines()
        .find(|line| line.contains("StorageScanExec:"))
        .unwrap_or_else(|| panic!("{explain}"));
    let field = |name: &str| -> (u32, u32) {
        let start = line.find(&format!("{name}=")).unwrap() + name.len() + 1;
        let rest = &line[start..];
        let end = rest.find(',').unwrap();
        let (after, before) = rest[..end].split_once('/').unwrap();
        (after.parse().unwrap(), before.parse().unwrap())
    };
    let (ma, mb) = field("manifests");
    let (fa, fb) = field("files");
    let pushdown = line[line.find("pushdown=").unwrap()..].to_owned();
    (ma, mb, fa, fb, pushdown)
}

fn pushdown_all_inexact(shown: &str) -> bool {
    let Some(start) = shown.find("pushdown=") else {
        return false;
    };
    let body = shown[start + "pushdown=".len()..].trim();
    let Some(open) = body.find('[') else {
        return false;
    };
    let Some(close) = body[open + 1..].find(']') else {
        return false;
    };
    let items = &body[open + 1..open + 1 + close];
    !items.is_empty() && items.split(',').all(|item| item.trim() == "Inexact")
}

struct Case {
    filter: &'static str,
    oracle: Box<dyn Fn(&Row) -> bool>,
    /// 打开裁剪后是否必须减少打开的文件数。
    must_prune: bool,
    /// 比较 / IN / BETWEEN 应显示 Inexact；isnan 不进入 IR。
    inexact: bool,
}

fn d_is(row: &Row, pred: impl Fn(f64) -> bool) -> bool {
    row.d.is_some_and(pred)
}

fn f_is(row: &Row, pred: impl Fn(f32) -> bool) -> bool {
    row.f.is_some_and(pred)
}

#[tokio::test]
async fn float_prune_equivalence_matrix_reader_path() {
    let fx = Fixture::new().await;
    check_matrix(&fx).await;
}

#[tokio::test]
async fn float_prune_equivalence_matrix_parquet_path() {
    let fx = Fixture::new().await;
    fx.use_parquet(true);
    check_matrix(&fx).await;
}

async fn check_matrix(fx: &Fixture) {
    let all = fx.files;
    let fx_off = fx.without_float_bounds().await;
    let cases: Vec<Case> = vec![
        // 范围与等值：不相交可裁。全 NaN 文件没有边界，仍须保留。
        Case {
            filter: "d = 999",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 999.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d > 1000",
            oracle: Box::new(|r| d_is(r, |v| ieee_gt(v, 1000.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d < 0",
            oracle: Box::new(|r| d_is(r, |v| ieee_lt(v, 0.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d <= 2",
            oracle: Box::new(|r| d_is(r, |v| ieee_le(v, 2.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d >= 50",
            oracle: Box::new(|r| d_is(r, |v| ieee_ge(v, 50.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d > CAST('Infinity' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_gt(v, f64::INFINITY))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d < CAST('-Infinity' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_lt(v, f64::NEG_INFINITY))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = CAST('Infinity' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, f64::INFINITY))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = 7",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 7.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d BETWEEN 9 AND 11",
            oracle: Box::new(|r| d_is(r, |v| ieee_ge(v, 9.0) && ieee_le(v, 11.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d IN (7, 10)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 7.0) || ieee_eq(v, 10.0))),
            must_prune: true,
            inexact: true,
        },
        // ±0。
        Case {
            filter: "d = 0",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 0.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = CAST('-0.0' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, -0.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d > CAST('-0.0' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_gt(v, -0.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d < CAST('0.0' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_lt(v, 0.0))),
            must_prune: true,
            inexact: true,
        },
        // 次正规。
        Case {
            filter: "d > 1",
            oracle: Box::new(|r| d_is(r, |v| ieee_gt(v, 1.0))),
            must_prune: true,
            inexact: true,
        },
        // 保守：不得因 min/max 裁掉可能含 NaN 的文件。
        Case {
            filter: "d <> 7",
            oracle: Box::new(|r| d_is(r, |v| v != 7.0)),
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "d != 0",
            oracle: Box::new(|r| d_is(r, |v| v != 0.0)),
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "NOT (d = 7)",
            oracle: Box::new(|r| d_is(r, |v| v != 7.0)),
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "d NOT IN (7, 10)",
            oracle: Box::new(|r| d_is(r, |v| !ieee_eq(v, 7.0) && !ieee_eq(v, 10.0))),
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "d = CAST('NaN' AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, f64::NAN))),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "isnan(d)",
            oracle: Box::new(|r| d_is(r, |v| v.is_nan())),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "NOT isnan(d)",
            oracle: Box::new(|r| d_is(r, |v| !v.is_nan())),
            must_prune: false,
            inexact: false,
        },
        // 异型常量：整数 / FLOAT 对 DOUBLE 按执行器提升；DECIMAL、字符串不裁。
        Case {
            filter: "d = 10",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 10.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = CAST(0.1 AS FLOAT)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, f64::from(0.1f32)))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = CAST(0.1 AS DOUBLE)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 0.1f64))),
            must_prune: true,
            inexact: true,
        },
        // 异型 DECIMAL 常量不进入裁剪 IR（见 pushdown 单元测试）。
        // 把 DOUBLE 列 CAST 成 DECIMAL 再比时，执行器在 NaN 上行会溢出，
        // 不裁路径也同样失败，故不作为本矩阵的 SQL 用例。
        Case {
            filter: "d = '10.0'",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 10.0))),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "'10.0' = d",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 10.0))),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "'10.0' IN (d)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 10.0))),
            must_prune: false,
            inexact: false,
        },
        // '10.0' BETWEEN d AND 11  ⇔  d <= 10.0 且 10.0 <= 11。
        Case {
            filter: "'10.0' BETWEEN d AND 11",
            oracle: Box::new(|r| d_is(r, |v| ieee_le(v, 10.0))),
            must_prune: false,
            inexact: false,
        },
        // 混合精度：字符串边界不得在 TypeCoercion 之前收成 FLOAT 列宽。
        // 共同类型应为 DOUBLE，16777216.0f32 低于下界 16777217。
        Case {
            filter: "f BETWEEN '16777217' AND CAST(16777218 AS DOUBLE)",
            oracle: Box::new(|r| {
                f_is(r, |v| {
                    let x = f64::from(v);
                    ieee_ge(x, 16_777_217.0) && ieee_le(x, 16_777_218.0)
                })
            }),
            // 只有字符串下界不可裁；显式 DOUBLE 上界合取仍可按 Inexact 裁剪。
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "f IN ('16777217', CAST(16777218 AS DOUBLE))",
            oracle: Box::new(|r| {
                f_is(r, |v| {
                    let x = f64::from(v);
                    ieee_eq(x, 16_777_217.0) || ieee_eq(x, 16_777_218.0)
                })
            }),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "d BETWEEN '9' AND '11'",
            oracle: Box::new(|r| d_is(r, |v| ieee_ge(v, 9.0) && ieee_le(v, 11.0))),
            must_prune: false,
            inexact: false,
        },
        Case {
            filter: "d IN ('10.0', 7)",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 10.0) || ieee_eq(v, 7.0))),
            must_prune: false,
            inexact: false,
        },
        // 单侧边界：缺 max 时 d > 1000 必须保留该文件；缺 min 时 d < -1000 同理。
        Case {
            filter: "d < -1000",
            oracle: Box::new(|r| d_is(r, |v| ieee_lt(v, -1000.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = 200",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 200.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = -200",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, -200.0))),
            must_prune: true,
            inexact: true,
        },
        // FLOAT 列。
        Case {
            filter: "f = CAST(0.1 AS FLOAT)",
            oracle: Box::new(|r| f_is(r, |v| v == 0.1f32)),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "f = CAST(0.1 AS DOUBLE)",
            oracle: Box::new(|r| f_is(r, |v| f64::from(v) == 0.1f64)),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "f > 1000",
            oracle: Box::new(|r| f_is(r, |v| ieee_gt(f64::from(v), 1000.0))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "f <> 7",
            oracle: Box::new(|r| f_is(r, |v| v != 7.0)),
            must_prune: false,
            inexact: true,
        },
        Case {
            filter: "isnan(f)",
            oracle: Box::new(|r| f_is(r, |v| v.is_nan())),
            must_prune: false,
            inexact: false,
        },
        // FLOAT 列对整数常量须走 f32 舍入；DOUBLE 列则按 f64 直接提升。
        Case {
            filter: "f = 16777217",
            oracle: Box::new(|r| f_is(r, |v| v == (16_777_217_i64 as f32))),
            must_prune: true,
            inexact: true,
        },
        Case {
            filter: "d = 16777217",
            oracle: Box::new(|r| d_is(r, |v| ieee_eq(v, 16_777_217.0))),
            must_prune: true,
            inexact: true,
        },
    ];

    for case in &cases {
        let actual = fx.ids(case.filter).await;
        let off = fx_off.ids(case.filter).await;
        assert_eq!(actual, off, "on vs off rows: {}", case.filter);
        let expected = fx.oracle(|r| (case.oracle)(r));
        assert_eq!(actual, expected, "rows: {}", case.filter);
        let explain = fx.explain(case.filter).await;
        let (_, _, fa, fb, pushdown) = counts(&explain);
        assert_eq!(fb, all, "files_before {}: {explain}", case.filter);
        if case.must_prune {
            assert!(fa < fb, "should prune {}: {explain}", case.filter);
        } else if !case.inexact {
            // 字符串常量、= NaN、isnan 不进入裁剪 IR，不得减少计划文件数。
            assert_eq!(fa, fb, "must not prune files {}: {explain}", case.filter);
            assert!(
                pushdown.contains("pushdown=[]"),
                "must not push float bounds {}: {pushdown} {explain}",
                case.filter
            );
        } else if case.filter.contains("<>")
            || case.filter.contains("!=")
            || case.filter.contains("NOT (")
            || case.filter.contains("NOT IN")
        {
            // 全 NULL 文件仍可由 null_count 裁掉；不得因 min/max 再少打开文件。
            assert!(
                fa + 1 >= fb,
                "<> / NOT / NOT IN must not min/max-prune: {}: {explain}",
                case.filter
            );
        }
        if case.inexact {
            assert!(
                pushdown_all_inexact(&pushdown),
                "inexact {}: {pushdown} {explain}",
                case.filter
            );
        }
        assert!(
            explain.contains("FilterExec"),
            "residual filter {}: {explain}",
            case.filter
        );
    }

    // 混合精度 BETWEEN：字符串下界不得进入裁剪 IR。计划文件须与
    // 仅有显式 DOUBLE 上界的谓词一致；低于字符串下界的文件不得被裁掉。
    let mixed = "f BETWEEN '16777217' AND CAST(16777218 AS DOUBLE)";
    let upper_only = "f <= CAST(16777218 AS DOUBLE)";
    let mixed_explain = fx.explain(mixed).await;
    let upper_explain = fx.explain(upper_only).await;
    let (_, _, mixed_fa, _, _) = counts(&mixed_explain);
    let (_, _, upper_fa, _, _) = counts(&upper_explain);
    assert_eq!(
        mixed_fa, upper_fa,
        "string lower bound must not prune extra files: mixed={mixed_explain} upper={upper_explain}"
    );
    fx.assert_sql_keeps(mixed, &[&fx.float_round], &[]).await;
    if fx.parquet.load(Ordering::SeqCst) {
        let mixed_verbose = fx.explain_verbose(mixed).await;
        let upper_verbose = fx.explain_verbose(upper_only).await;
        let mixed_paths = Fixture::sql_file_paths(&mixed_verbose)
            .unwrap_or_else(|| panic!("SQL plan has no file paths: {mixed_verbose}"));
        let upper_paths = Fixture::sql_file_paths(&upper_verbose)
            .unwrap_or_else(|| panic!("SQL plan has no file paths: {upper_verbose}"));
        assert_eq!(
            mixed_paths, upper_paths,
            "string lower bound must not change SQL kept files"
        );
        assert!(
            mixed_paths.iter().any(|path| path == &fx.float_round),
            "file below the string lower bound must stay under mixed BETWEEN: {mixed_paths:?}"
        );
    }

    // 投影别名中的原始字符串不得在下推代回后折成可裁的浮点常量。
    let alias_select =
        "SELECT id FROM (SELECT id, d, '10.0' AS s FROM t) q WHERE d = s ORDER BY id";
    let alias_batches = fx.sql(alias_select).await;
    let alias_ids: Vec<i64> = alias_batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
        })
        .collect();
    let alias_expected = fx.oracle(|row| d_is(row, |value| ieee_eq(value, 10.0)));
    assert_eq!(alias_ids, alias_expected, "rows: alias string origin");
    let alias_off_batches = fx_off.sql(alias_select).await;
    let alias_off_ids: Vec<i64> = alias_off_batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
        })
        .collect();
    assert_eq!(
        alias_ids, alias_off_ids,
        "on vs off rows: alias string origin"
    );
    let alias_explain = fx
        .explain_sql("EXPLAIN SELECT id FROM (SELECT id, d, '10.0' AS s FROM t) q WHERE d = s")
        .await;
    let (_, _, alias_fa, alias_fb, alias_pushdown) = counts(&alias_explain);
    assert_eq!(
        alias_fb, all,
        "files_before alias string origin: {alias_explain}"
    );
    assert_eq!(
        alias_fa, alias_fb,
        "alias string origin must not prune files: {alias_explain}"
    );
    assert!(
        alias_pushdown.contains("pushdown=[]"),
        "alias string origin must not enter prune IR: {alias_pushdown} {alias_explain}"
    );
    let cast_filter = "d = CAST('10.0' AS DOUBLE)";
    let cast_ids = fx.ids(cast_filter).await;
    assert_eq!(cast_ids, alias_expected, "rows: explicit string CAST");
    assert_eq!(
        cast_ids,
        fx_off.ids(cast_filter).await,
        "on vs off rows: explicit string CAST"
    );
    let cast_explain = fx.explain(cast_filter).await;
    let (_, _, cast_fa, cast_fb, cast_pushdown) = counts(&cast_explain);
    assert_eq!(
        cast_fb, all,
        "files_before explicit string CAST: {cast_explain}"
    );
    assert!(
        cast_fa < cast_fb,
        "explicit string CAST may prune files: {cast_explain}"
    );
    assert!(
        pushdown_all_inexact(&cast_pushdown),
        "explicit string CAST should be inexact: {cast_pushdown} {cast_explain}"
    );

    // 夹 NaN 的文件：d <> 7 必须返回 7 以外的非 NULL 行，含 NaN。
    let not_seven = fx.ids("d <> 7").await;
    assert!(
        not_seven.contains(&91),
        "NaN row must survive <> 7: {not_seven:?}"
    );
    assert!(!not_seven.contains(&90), "{not_seven:?}");

    // 全 NaN 文件不得被当成空文件裁掉；单侧缺 max 的文件对 d = 999 也须保留。
    let eq_999 = fx.kept_files(compare_d(CmpOp::Eq, 999.0)).await;
    assert!(
        eq_999.iter().any(|path| path == &fx.all_nan),
        "all-NaN file must be kept for d = 999: {eq_999:?}"
    );
    assert!(
        eq_999.iter().any(|path| path == &fx.min_only),
        "min-only file must be kept for d = 999: {eq_999:?}"
    );
    assert!(
        !eq_999.iter().any(|path| path == &fx.max_only),
        "max-only file (max=-200) can be pruned for d = 999: {eq_999:?}"
    );
    assert!(
        !eq_999.iter().any(|path| path == &fx.all_null),
        "all-NULL file should be pruned for d = 999: {eq_999:?}"
    );
    fx.assert_sql_keeps(
        "d = 999",
        &[&fx.all_nan, &fx.min_only],
        &[&fx.max_only, &fx.all_null],
    )
    .await;

    // 单侧边界：缺的一侧按无界，不能证明与区间不相交则必须保留。
    let gt_1000 = fx.kept_files(compare_d(CmpOp::Gt, 1000.0)).await;
    assert!(
        gt_1000.iter().any(|path| path == &fx.min_only),
        "min-only file must be kept for d > 1000: {gt_1000:?}"
    );
    assert!(
        gt_1000.iter().any(|path| path == &fx.all_nan),
        "all-NaN file must be kept for d > 1000: {gt_1000:?}"
    );
    let lt_neg_1000 = fx.kept_files(compare_d(CmpOp::Lt, -1000.0)).await;
    assert!(
        lt_neg_1000.iter().any(|path| path == &fx.max_only),
        "max-only file must be kept for d < -1000: {lt_neg_1000:?}"
    );
    assert!(
        lt_neg_1000.iter().any(|path| path == &fx.all_nan),
        "all-NaN file must be kept for d < -1000: {lt_neg_1000:?}"
    );
    fx.assert_sql_keeps("d > 1000", &[&fx.min_only, &fx.all_nan], &[])
        .await;
    fx.assert_sql_keeps("d < -1000", &[&fx.max_only, &fx.all_nan], &[])
        .await;

    // FLOAT 整数舍入文件须被 f = 16777217 保留，且不得被 d = 16777217 误留为“相等”。
    let ids_f = fx.ids("f = 16777217").await;
    assert!(
        ids_f.contains(&130),
        "f = 16777217 must keep rounded f32 row: {ids_f:?}"
    );
    let kept_f = fx
        .kept_files(ScanPredicate::Compare {
            col: ColumnId(3),
            op: CmpOp::Eq,
            value: f64_stat(f64::from(16_777_217_i64 as f32)),
        })
        .await;
    assert!(
        kept_f.iter().any(|path| path == &fx.float_round),
        "FLOAT rounding file must be kept for f = 16777217: {kept_f:?}"
    );
    let ids_d = fx.ids("d = 16777217").await;
    assert!(
        !ids_d.contains(&130),
        "d = 16777217 must not match 16777216: {ids_d:?}"
    );

    // 有残余过滤时，LIMIT 不得传给扫描，也不得让扫描少打开文件。
    let ne_explain = fx.explain("d <> 0").await;
    let (_, _, ne_files, _, _) = counts(&ne_explain);
    let limit_batches = fx.sql("SELECT id FROM t WHERE d <> 0 LIMIT 1").await;
    let limit_rows: usize = limit_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(limit_rows, 1);
    let limit_explain = fx
        .sql("EXPLAIN SELECT id FROM t WHERE d <> 0 LIMIT 1")
        .await;
    let mut limit_text = String::new();
    for batch in &limit_explain {
        let plans = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for row in 0..plans.len() {
            limit_text.push_str(plans.value(row));
            limit_text.push('\n');
        }
    }
    let (_, _, limit_files, _, _) = counts(&limit_text);
    assert_eq!(
        limit_files, ne_files,
        "LIMIT must not reduce files under residual filter:\n{limit_text}\nvs\n{ne_explain}"
    );
    let scan_line = limit_text
        .lines()
        .find(|line| line.contains("StorageScanExec:"))
        .unwrap_or_else(|| panic!("{limit_text}"));
    assert!(
        scan_line.contains("scan_limit=none"),
        "scan must not receive a row limit with residual filter: {scan_line}"
    );
}

/// 独立数据组：只有有限值与 NULL，用于 DECIMAL 常量的端到端保守裁剪。
/// 主矩阵含 NaN，执行器把浮点 CAST 成 DECIMAL 时会溢出，故不混在同一张表。
#[tokio::test]
async fn float_prune_decimal_constant_sql_is_conservative() {
    for parquet in [false, true] {
        let fx = DecimalFixture::new().await;
        fx.use_parquet(parquet);
        let ids = fx.ids("d = CAST(10 AS DECIMAL(10, 0))").await;
        let off = fx.without_float_bounds().await;
        let off_ids = off.ids("d = CAST(10 AS DECIMAL(10, 0))").await;
        assert_eq!(ids, vec![201], "parquet={parquet}, ids={ids:?}");
        assert_eq!(ids, off_ids, "on vs off DECIMAL rows parquet={parquet}");
        let explain = fx.explain("d = CAST(10 AS DECIMAL(10, 0))").await;
        let (_, _, fa, fb, pushdown) = counts(&explain);
        assert_eq!(fb, fx.files, "files_before parquet={parquet}: {explain}");
        assert_eq!(
            fa, fb,
            "DECIMAL constant must not prune files parquet={parquet}: {explain}"
        );
        assert!(
            !pushdown_all_inexact(&pushdown),
            "DECIMAL constant must not enter prune IR parquet={parquet}: {pushdown} {explain}"
        );
        assert!(explain.contains("FilterExec"), "{explain}");
    }
}

struct DecimalFixture {
    catalog: MetaCatalogStore<dyn MetaStore>,
    meta: Arc<dyn MetaStore>,
    format: ColumnarFormat,
    objects: Arc<dyn object_store::ObjectStore>,
    executor: Arc<DataFusionExecutor>,
    parquet: AtomicBool,
    files: u32,
    table_id: ferrolap_common::TableId,
}

impl DecimalFixture {
    async fn new() -> Self {
        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let executor = Arc::new(DataFusionExecutor::new());
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let catalog = MetaCatalogStore::new(Arc::clone(&meta));
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(ColumnarWriteOptions::default());
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let mut table = TableMeta::duplicate_column(
            id,
            db,
            "tdec",
            vec![
                col(1, "id", LogicalType::BigInt),
                col(2, "d", LogicalType::Float64),
            ],
        );
        table.clustering_key = vec![ColumnId(1)];
        table.bucket_scheme = BucketScheme::Hash {
            columns: vec![ColumnId(1)],
            buckets: 1,
        };
        let head = format.create(&table, Arc::clone(&objects)).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table.id, &head).unwrap(),
            )
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(
            table
                .columns
                .iter()
                .map(|c| Field::new(c.name.clone(), c.arrow_type(), true))
                .collect::<Vec<_>>(),
        ));
        let groups: Vec<(i64, Option<f64>)> =
            vec![(201, Some(10.0)), (202, Some(1.0)), (203, None)];
        for (commit, (row_id, value)) in groups.iter().enumerate() {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![*row_id])),
                    Arc::new(Float64Array::from(vec![*value])),
                ],
            )
            .unwrap();
            let handle = format.open(&table, Arc::clone(&objects)).unwrap();
            let mut writer = handle
                .writer(
                    TxnId(commit as u64 + 1),
                    WriteOptions {
                        expected_schema_version: 0,
                        source: WriteSource::Insert,
                        memory_quota: None,
                        deadline: None,
                    },
                )
                .await
                .unwrap();
            writer.write(batch).await.unwrap();
            let pending = writer.finish().await.unwrap();
            let outcome = format
                .committer(Arc::clone(&objects))
                .unwrap()
                .commit(table.id, pending, CommitExtras::default())
                .await
                .unwrap();
            assert!(matches!(outcome, CommitOutcome::Committed(_)));
        }
        let fx = Self {
            catalog,
            meta,
            format,
            objects,
            executor,
            parquet: AtomicBool::new(false),
            files: 0,
            table_id: table.id,
        };
        let (_, _, _, files, _) = counts(&fx.explain("id >= 0").await);
        assert_eq!(files, 3, "expected one file per commit, got {files}");
        Self { files, ..fx }
    }

    async fn without_float_bounds(&self) -> Self {
        let objects = copy_objects(self.objects.as_ref()).await;
        strip_published_float_bounds(self.meta.as_ref(), self.table_id, objects.as_ref()).await;
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&self.meta))
            .with_write_options(ColumnarWriteOptions::default());
        Self {
            catalog: MetaCatalogStore::new(Arc::clone(&self.meta)),
            meta: Arc::clone(&self.meta),
            format,
            objects,
            executor: Arc::new(DataFusionExecutor::new()),
            parquet: AtomicBool::new(self.parquet.load(Ordering::SeqCst)),
            files: self.files,
            table_id: self.table_id,
        }
    }

    fn use_parquet(&self, on: bool) {
        self.parquet.store(on, Ordering::SeqCst);
    }

    async fn sql(&self, sql: &str) -> Vec<RecordBatch> {
        let mut statements = parse_statements(sql).unwrap();
        let ParsedStatement::Sql(statement) = statements.remove(0) else {
            panic!("{sql}")
        };
        let ctx = QueryContext {
            query_id: 1,
            group: SchedulingGroupId::Default,
            memory_limit: None,
            memory_limit_percent: None,
            deadline: None,
            cancel: CancellationToken::new(),
            snapshots: Arc::default(),
        };
        let source = QueryCatalog {
            catalog: &self.catalog,
            metadata: self.meta.as_ref(),
            format: &self.format,
            objects: Arc::clone(&self.objects),
            parquet_scan: self.parquet.load(Ordering::SeqCst).then_some(ParquetScan {
                build: build_parquet_exec,
            }),
            snapshot_pins: None,
        };
        let (_, stream) = self
            .executor
            .execute_sql(*statement, ctx, Some("db"), source)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        stream.try_collect().await.unwrap()
    }

    async fn ids(&self, filter: &str) -> Vec<i64> {
        let batches = self
            .sql(&format!("SELECT id FROM tdec WHERE {filter} ORDER BY id"))
            .await;
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap())
            })
            .collect()
    }

    async fn explain(&self, filter: &str) -> String {
        let batches = self
            .sql(&format!("EXPLAIN SELECT id FROM tdec WHERE {filter}"))
            .await;
        let mut text = String::new();
        for batch in &batches {
            let plans = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            for row in 0..plans.len() {
                text.push_str(plans.value(row));
                text.push('\n');
            }
        }
        text
    }
}
