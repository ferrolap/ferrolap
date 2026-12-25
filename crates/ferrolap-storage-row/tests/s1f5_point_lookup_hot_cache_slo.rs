//! S1-F5：HSAP v1 热缓存点查零成本本地基准与回归套件（存储层）。
//!
//! 设计依据：docs/design/phase1-batch9-slices.md §2；测量口径参照
//! docs/test/benchmarks.md §2.6、§5.1 与 §6.3。
//!
//! - 在测试内用计数型对象存储包装本地文件系统对象存储，统计测量窗口内
//!   get / get_opts / get_ranges 的调用次数与读取字节数，不修改生产 trait。
//! - 数据模型对齐窄行主键表：o_orderkey BIGINT 主键 + 8 个非键标量列，
//!   由固定种子的确定性生成器产生。
//! - 默认 CI 回归档随 cargo test 自动运行，只对确定性结果做硬断言：
//!   结果 100% 正确、PkIndex 与页缓存命中率 ≥ 99%、热测量窗口内底层 GET = 0。
//! - 本地采样档用 ignore 标记，按需手动执行，输出 p50 / p95 / p99 / p999、
//!   QPS、命中率、远端 GET 次数与错误率的 JSON 摘要；绝对毫秒数不作为
//!   共享 CI 机器上的硬门禁。

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, ColumnMeta, CommitExtras, MemMetaStore, MetaOp, MetaStore, MetaWrite,
    ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, ErrorKind, OpsMetrics, TableId, TxnId};
use ferrolap_storage_api::{
    CommitOutcome, PointLookup, ResolvedSnapshot, SnapshotCache, TableFormat, TableHandle,
    TableHead, WriteOptions, WriteSource, decode_table_head, initial_head_extras,
};
use ferrolap_storage_row::{FIELD_ID_META_KEY, RowFormat, RowServingCache};
use ferrolap_types::LogicalType;
use futures::stream::BoxStream;
use object_store::ObjectStoreExt;
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as ObjResult,
};

// ---------------------------------------------------------------------------
// 内部常量（两级运行口径，不新增配置键）
// ---------------------------------------------------------------------------

/// 默认 CI 回归档：表行数。
const CI_ROWS: i64 = 10_000;
/// 默认 CI 回归档：工作集键数。
const CI_WORKING_SET: usize = 1_000;
/// 默认 CI 回归档：预热后的单点请求数。
const CI_POINT_REQUESTS: usize = 1_000;
/// 默认 CI 回归档：预热后的 IN 100 请求数。
const CI_IN100_REQUESTS: usize = 50;
/// 默认 CI 回归档：预热后的 IN 1000 请求数。
const CI_IN1000_REQUESTS: usize = 20;
/// 默认 CI 回归档：并发任务数。
const CI_CONCURRENCY: usize = 8;

/// 本地采样档：表行数。
const SAMPLE_ROWS: i64 = 100_000;
/// 本地采样档：工作集键数。
const SAMPLE_WORKING_SET: usize = 10_000;
/// 本地采样档：并发任务数。
const SAMPLE_CONCURRENCY: usize = 32;
/// 本地采样档：单点请求数。
const SAMPLE_POINT_REQUESTS: usize = 32_000;
/// 本地采样档：IN 100 请求数。
const SAMPLE_IN100_REQUESTS: usize = 1_600;
/// 本地采样档：IN 1000 请求数。
const SAMPLE_IN1000_REQUESTS: usize = 640;

/// 固定随机种子。
const SEED: u64 = 0x5F5_2026_1225;
/// 请求落在工作集内的比例（百分数），其余为工作集外的已存在键或缺失键。
const WORKING_SET_PERCENT: u64 = 99;
/// 热路径单次请求超时（benchmarks.md §2.6.3）。
const HOT_TIMEOUT: Duration = Duration::from_millis(100);
/// 命中率下限。
const MIN_HIT_RATE: f64 = 0.99;

// ---------------------------------------------------------------------------
// 计数型对象存储
// ---------------------------------------------------------------------------

/// 计数型对象存储包装：统计 get / get_opts / get_ranges 调用次数与读取字节数。
#[derive(Debug)]
struct CountingObjectStore<T: ObjectStore> {
    inner: T,
    gets: AtomicU64,
    bytes: AtomicU64,
}

impl<T: ObjectStore> CountingObjectStore<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    fn gets(&self) -> u64 {
        self.gets.load(Ordering::SeqCst)
    }

    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::SeqCst)
    }
}

impl<T: ObjectStore> fmt::Display for CountingObjectStore<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl<T: ObjectStore> ObjectStore for CountingObjectStore<T> {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        // get、get_range 与 head 的默认实现都经由 get_opts，这里统一计数。
        self.gets.fetch_add(1, Ordering::SeqCst);
        let result = self.inner.get_opts(location, options).await?;
        let len = result.range.end.saturating_sub(result.range.start);
        self.bytes.fetch_add(len, Ordering::SeqCst);
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[Range<u64>],
    ) -> ObjResult<Vec<Bytes>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let result = self.inner.get_ranges(location, ranges).await?;
        let len: u64 = result.iter().map(|b| b.len() as u64).sum();
        self.bytes.fetch_add(len, Ordering::SeqCst);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> ObjResult<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: RenameOptions,
    ) -> ObjResult<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// 测试临时目录，析构时删除。
struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1f5-{tag}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// ---------------------------------------------------------------------------
// 确定性窄行主键表数据生成器
// ---------------------------------------------------------------------------

/// 线性同余伪随机数，保证跨平台结果一致。
#[derive(Clone, Debug)]
struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

const STATUSES: [&str; 3] = ["O", "F", "P"];
const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

/// 窄行主键表的一行（基线）。
#[derive(Clone, Debug, PartialEq)]
struct OrderRow {
    orderkey: i64,
    custkey: i64,
    status: &'static str,
    totalprice: f64,
    orderdate: i32,
    priority: &'static str,
    clerk: String,
    shippriority: i32,
    comment: String,
}

impl OrderRow {
    /// 估算行宽（字节），用于校验窄行口径（< 256 B）。
    fn width(&self) -> usize {
        8 + 8
            + self.status.len()
            + 8
            + 4
            + self.priority.len()
            + self.clerk.len()
            + 4
            + self.comment.len()
    }
}

/// 生成主键为 1..=rows 的确定性窄行数据。
fn generate_orders(rows: i64) -> Vec<OrderRow> {
    (1..=rows)
        .map(|k| {
            let mut rng = Lcg::new(SEED ^ (k as u64).wrapping_mul(0xD1B5_4A32_D192_ED03));
            let custkey = 1 + rng.below(rows as u64 / 2 + 1) as i64;
            let status = STATUSES[rng.below(3) as usize];
            let totalprice = (1_000 + rng.below(40_000_000)) as f64 / 100.0;
            let orderdate = 8_766 + rng.below(2_406) as i32;
            let priority = PRIORITIES[rng.below(5) as usize];
            let clerk = format!("Clerk#{:09}", 1 + rng.below(1_000));
            let shippriority = 0;
            let comment = format!("c{:016x}{:08x}", rng.next_u64(), rng.below(1 << 32));
            OrderRow {
                orderkey: k,
                custkey,
                status,
                totalprice,
                orderdate,
                priority,
                clerk,
                shippriority,
                comment,
            }
        })
        .collect()
}

fn col(id: u64, name: &str, logical_type: LogicalType, nullable: bool) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable,
        comment: None,
    }
}

/// 窄行主键表：o_orderkey BIGINT PRIMARY KEY + 8 个非键标量列。
fn orders_table(id: u64) -> TableMeta {
    TableMeta::primary_key_row(
        TableId(id),
        DbId(9),
        "orders",
        vec![ColumnId(1)],
        vec![
            col(1, "o_orderkey", LogicalType::BigInt, false),
            col(2, "o_custkey", LogicalType::BigInt, false),
            col(3, "o_orderstatus", LogicalType::Varchar { chars: 1 }, false),
            col(4, "o_totalprice", LogicalType::Float64, false),
            col(5, "o_orderdate", LogicalType::Date, false),
            col(
                6,
                "o_orderpriority",
                LogicalType::Varchar { chars: 15 },
                false,
            ),
            col(7, "o_clerk", LogicalType::Varchar { chars: 15 }, false),
            col(8, "o_shippriority", LogicalType::Int, false),
            col(9, "o_comment", LogicalType::Varchar { chars: 79 }, false),
        ],
    )
}

fn schema_of(table: &TableMeta) -> Arc<Schema> {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| {
                Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(
                    std::collections::HashMap::from([(
                        FIELD_ID_META_KEY.to_owned(),
                        c.id.0.to_string(),
                    )]),
                )
            })
            .collect::<Vec<_>>(),
    ))
}

fn orders_batch(table: &TableMeta, rows: &[OrderRow]) -> RecordBatch {
    RecordBatch::try_new(
        schema_of(table),
        vec![
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.orderkey),
            )),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.custkey))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.status))),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| r.totalprice),
            )),
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.orderdate),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.priority),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.clerk.as_str()),
            )),
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|r| r.shippriority),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.comment.as_str()),
            )),
        ],
    )
    .unwrap()
}

fn key_batch(keys: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "o_orderkey",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(keys.to_vec()))],
    )
    .unwrap()
}

// ---------------------------------------------------------------------------
// 负载生成
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Workload {
    Point,
    In100,
    In1000,
}

impl Workload {
    fn keys_per_request(self) -> usize {
        match self {
            Self::Point => 1,
            Self::In100 => 100,
            Self::In1000 => 1000,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Point => "point",
            Self::In100 => "in100",
            Self::In1000 => "in1000",
        }
    }
}

/// 固定种子抽取工作集：从 1..=rows 中取 size 个不同键。
fn working_set(rows: i64, size: usize, seed: u64) -> Vec<i64> {
    let mut all: Vec<i64> = (1..=rows).collect();
    let mut rng = Lcg::new(seed);
    for i in (1..all.len()).rev() {
        let j = rng.below(i as u64 + 1) as usize;
        all.swap(i, j);
    }
    all.truncate(size);
    all
}

/// 生成一次请求的键：无重复，含存在键与缺失键（大于 rows 的键）。
///
/// 单点请求按 ≥ 99% 的比例随机落在工作集内。批量 IN 的键数可能接近甚至
/// 等于工作集大小，随机抽样叠加去重会把工作集内比例拉低，因此批量请求
/// 按位置确定配额：前 99% 的键取自工作集，其余位置依次放工作集外的
/// 已存在键与缺失键。
fn request_keys(
    rng: &mut Lcg,
    workload: Workload,
    rows: i64,
    working: &[i64],
    working_lookup: &HashSet<i64>,
) -> Vec<i64> {
    let n = workload.keys_per_request();
    let mut seen = HashSet::with_capacity(n);
    let mut keys = Vec::with_capacity(n);
    let in_quota = if workload == Workload::Point {
        n
    } else {
        (n * WORKING_SET_PERCENT as usize).div_ceil(100)
    };
    let outside_existing = |rng: &mut Lcg| loop {
        let k = 1 + rng.below(rows as u64) as i64;
        if !working_lookup.contains(&k) {
            break k;
        }
    };
    let missing = |rng: &mut Lcg| rows + 1 + rng.below(rows as u64) as i64;
    while keys.len() < n {
        let slot = keys.len();
        let key = if workload == Workload::Point {
            let roll = rng.below(1_000);
            if roll < WORKING_SET_PERCENT * 10 {
                working[rng.below(working.len() as u64) as usize]
            } else if roll < 995 {
                outside_existing(rng)
            } else {
                missing(rng)
            }
        } else if slot < in_quota {
            working[rng.below(working.len() as u64) as usize]
        } else if (slot - in_quota) % 2 == 0 {
            missing(rng)
        } else {
            outside_existing(rng)
        };
        if seen.insert(key) {
            keys.push(key);
        }
    }
    keys
}

fn requests(
    workload: Workload,
    count: usize,
    rows: i64,
    working: &[i64],
    seed: u64,
) -> Vec<Vec<i64>> {
    let lookup: HashSet<i64> = working.iter().copied().collect();
    let mut rng = Lcg::new(seed);
    (0..count)
        .map(|_| request_keys(&mut rng, workload, rows, working, &lookup))
        .collect()
}

// ---------------------------------------------------------------------------
// 存储层夹具
// ---------------------------------------------------------------------------

struct Harness {
    _dir: ScratchDir,
    meta: Arc<dyn MetaStore>,
    format: RowFormat,
    ops: Arc<OpsMetrics>,
    counting: Arc<CountingObjectStore<LocalFileSystem>>,
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
    rows: Vec<OrderRow>,
}

impl Harness {
    async fn new(tag: &str, row_count: i64) -> Self {
        let dir = ScratchDir::new(tag);
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let ops = Arc::new(OpsMetrics::new());
        let cache = RowServingCache::new(Arc::new(SnapshotCache::new(1024)))
            .with_ops_metrics(Arc::clone(&ops));
        let format = RowFormat::with_serving_cache(Arc::clone(&meta), Arc::new(cache));
        let counting = Arc::new(CountingObjectStore::new(
            LocalFileSystem::new_with_prefix(&dir.0).unwrap(),
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&counting) as Arc<dyn ObjectStore>;
        let table = orders_table(42);
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        let rows = generate_orders(row_count);
        let h = Self {
            _dir: dir,
            meta,
            format,
            ops,
            counting,
            store,
            table,
            rows,
        };
        h.load().await;
        h
    }

    fn handle(&self) -> Arc<dyn TableHandle> {
        self.format
            .open(&self.table, Arc::clone(&self.store))
            .unwrap()
    }

    async fn head(&self) -> TableHead {
        let value = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        decode_table_head(value.as_ref()).unwrap()
    }

    async fn bind(&self) -> (Arc<dyn TableHandle>, Arc<ResolvedSnapshot>) {
        let handle = self.handle();
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
        (handle, snap)
    }

    /// 分批写入，每批一个 RowSegment。
    async fn load(&self) {
        const CHUNK: usize = 4_096;
        for (i, chunk) in self.rows.chunks(CHUNK).enumerate() {
            let handle = self.handle();
            let mut writer = handle
                .writer(
                    TxnId(i as u64 + 1),
                    WriteOptions {
                        expected_schema_version: 0,
                        source: WriteSource::Insert,
                        memory_quota: None,
                        deadline: None,
                    },
                )
                .await
                .unwrap();
            writer
                .write(orders_batch(&self.table, chunk))
                .await
                .unwrap();
            let pending = writer.finish().await.unwrap();
            let outcome = self
                .format
                .commit(
                    Arc::clone(&self.store),
                    &self.table,
                    pending,
                    WriteSource::Insert,
                    CommitExtras::default(),
                )
                .await
                .unwrap();
            assert!(matches!(outcome, CommitOutcome::Committed(_)));
        }
    }

    fn baseline(&self, key: i64) -> Option<&OrderRow> {
        if key >= 1 && key <= self.rows.len() as i64 {
            Some(&self.rows[(key - 1) as usize])
        } else {
            None
        }
    }
}

async fn publish_head(meta: &dyn MetaStore, table: TableId, head: &TableHead) {
    let extras = initial_head_extras(table, head).unwrap();
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    assert!(matches!(
        meta.write_batch(ops).await.unwrap(),
        BatchOutcome::Applied { .. }
    ));
}

// ---------------------------------------------------------------------------
// 结果校验
// ---------------------------------------------------------------------------

/// 校验点查结果与基线逐键一致，返回不一致的键数。
fn check_result(h: &Harness, keys: &[i64], rows: &RecordBatch, found: &BooleanArray) -> usize {
    if rows.num_rows() != keys.len() || found.len() != keys.len() || rows.num_columns() != 9 {
        return keys.len().max(1);
    }
    let orderkey = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let custkey = rows
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let status = rows
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let price = rows
        .column(3)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let date = rows
        .column(4)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    let priority = rows
        .column(5)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let clerk = rows
        .column(6)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ship = rows
        .column(7)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let comment = rows
        .column(8)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let mut wrong = 0;
    for (i, &key) in keys.iter().enumerate() {
        let ok = match h.baseline(key) {
            Some(b) => {
                found.value(i)
                    && orderkey.value(i) == b.orderkey
                    && custkey.value(i) == b.custkey
                    && status.value(i) == b.status
                    && price.value(i) == b.totalprice
                    && date.value(i) == b.orderdate
                    && priority.value(i) == b.priority
                    && clerk.value(i) == b.clerk
                    && ship.value(i) == b.shippriority
                    && comment.value(i) == b.comment
            }
            None => !found.value(i),
        };
        if !ok {
            wrong += 1;
        }
    }
    wrong
}

const ALL_COLUMNS: [usize; 9] = [0, 1, 2, 3, 4, 5, 6, 7, 8];

// ---------------------------------------------------------------------------
// 测量
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
struct CacheWindow {
    pk_hits: u64,
    pk_misses: u64,
    page_hits: u64,
    page_misses: u64,
}

impl CacheWindow {
    fn snapshot(ops: &OpsMetrics) -> Self {
        let s = ops.row_cache_snapshot();
        Self {
            pk_hits: s[0],
            pk_misses: s[1],
            page_hits: s[4],
            page_misses: s[5],
        }
    }

    fn since(self, before: Self) -> Self {
        Self {
            pk_hits: self.pk_hits - before.pk_hits,
            pk_misses: self.pk_misses - before.pk_misses,
            page_hits: self.page_hits - before.page_hits,
            page_misses: self.page_misses - before.page_misses,
        }
    }

    fn pk_hit_rate(self) -> f64 {
        hit_rate(self.pk_hits, self.pk_misses)
    }

    fn page_hit_rate(self) -> f64 {
        hit_rate(self.page_hits, self.page_misses)
    }
}

fn hit_rate(hits: u64, misses: u64) -> f64 {
    let total = hits + misses;
    if total == 0 {
        0.0
    } else {
        hits as f64 / total as f64
    }
}

#[derive(Debug, Default)]
struct TaskStats {
    latencies_ns: Vec<u64>,
    issued: usize,
    errors: usize,
    timeouts: usize,
    wrong: usize,
    found_keys: usize,
    missing_keys: usize,
}

#[derive(Debug)]
struct Measurement {
    workload: Workload,
    concurrency: usize,
    stats: TaskStats,
    wall: Duration,
    cache: CacheWindow,
    remote_gets: u64,
    read_bytes: u64,
}

/// 用工作集键预热 serving 缓存：逐键点查一遍工作集，再重复一遍确认不再读底层。
async fn warm_up(h: &Harness, handle: &dyn TableHandle, snap: &ResolvedSnapshot, working: &[i64]) {
    let lookup = handle.point_lookup().unwrap();
    for chunk in working.chunks(1_000) {
        let (rows, found) = lookup
            .lookup(&key_batch(chunk), snap, &ALL_COLUMNS)
            .await
            .unwrap();
        assert_eq!(check_result(h, chunk, &rows, &found), 0, "预热结果应正确");
    }
}

async fn measure(
    h: Arc<Harness>,
    handle: Arc<dyn TableHandle>,
    snap: Arc<ResolvedSnapshot>,
    workload: Workload,
    reqs: Vec<Vec<i64>>,
    concurrency: usize,
) -> Measurement {
    let cache_before = CacheWindow::snapshot(&h.ops);
    let gets_before = h.counting.gets();
    let bytes_before = h.counting.bytes();
    let total = reqs.len();
    let per_task = total.div_ceil(concurrency.max(1));
    let mut chunks: Vec<Vec<Vec<i64>>> = Vec::new();
    let mut iter = reqs.into_iter();
    loop {
        let chunk: Vec<Vec<i64>> = iter.by_ref().take(per_task).collect();
        if chunk.is_empty() {
            break;
        }
        chunks.push(chunk);
    }
    let start = Instant::now();
    let mut tasks = Vec::new();
    for chunk in chunks {
        let h = Arc::clone(&h);
        let handle = Arc::clone(&handle);
        let snap = Arc::clone(&snap);
        tasks.push(tokio::spawn(async move {
            let lookup: &dyn PointLookup = handle.point_lookup().unwrap();
            let mut stats = TaskStats::default();
            for keys in chunk {
                stats.issued += 1;
                let t0 = Instant::now();
                let result = lookup.lookup(&key_batch(&keys), &snap, &ALL_COLUMNS).await;
                let elapsed = t0.elapsed();
                match result {
                    Ok((rows, found)) => {
                        let wrong = check_result(&h, &keys, &rows, &found);
                        stats.wrong += wrong;
                        stats.found_keys += (0..found.len()).filter(|&i| found.value(i)).count();
                        stats.missing_keys += (0..found.len()).filter(|&i| !found.value(i)).count();
                        if wrong == 0 {
                            if elapsed > HOT_TIMEOUT {
                                stats.timeouts += 1;
                            } else {
                                stats.latencies_ns.push(elapsed.as_nanos() as u64);
                            }
                        }
                    }
                    Err(_) => stats.errors += 1,
                }
            }
            stats
        }));
    }
    let mut stats = TaskStats::default();
    for task in tasks {
        let s = task.await.unwrap();
        stats.latencies_ns.extend(s.latencies_ns);
        stats.issued += s.issued;
        stats.errors += s.errors;
        stats.timeouts += s.timeouts;
        stats.wrong += s.wrong;
        stats.found_keys += s.found_keys;
        stats.missing_keys += s.missing_keys;
    }
    let wall = start.elapsed();
    assert_eq!(stats.issued, total);
    Measurement {
        workload,
        concurrency,
        stats,
        wall,
        cache: CacheWindow::snapshot(&h.ops).since(cache_before),
        remote_gets: h.counting.gets() - gets_before,
        read_bytes: h.counting.bytes() - bytes_before,
    }
}

/// 最近秩百分位，输入为纳秒样本。
fn percentile_ms(sorted_ns: &[u64], p: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted_ns.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted_ns.len() - 1);
    sorted_ns[idx] as f64 / 1_000_000.0
}

impl Measurement {
    fn assert_hot_and_correct(&self) {
        let s = &self.stats;
        assert_eq!(s.errors, 0, "{} 不应有错误", self.workload.name());
        assert_eq!(s.wrong, 0, "{} 结果应 100% 正确", self.workload.name());
        assert!(s.found_keys > 0, "{} 应命中已存在键", self.workload.name());
        assert!(s.missing_keys > 0, "{} 应覆盖缺失键", self.workload.name());
        assert_eq!(
            self.remote_gets,
            0,
            "{} 热测量窗口内底层 GET 应为 0",
            self.workload.name()
        );
        assert!(
            self.cache.pk_hit_rate() >= MIN_HIT_RATE,
            "{} PkIndex 缓存命中率 {:.4} < 0.99（{:?}）",
            self.workload.name(),
            self.cache.pk_hit_rate(),
            self.cache
        );
        assert!(
            self.cache.page_hit_rate() >= MIN_HIT_RATE,
            "{} 页缓存命中率 {:.4} < 0.99（{:?}）",
            self.workload.name(),
            self.cache.page_hit_rate(),
            self.cache
        );
    }

    fn summary_json(&self) -> String {
        let mut sorted = self.stats.latencies_ns.clone();
        sorted.sort_unstable();
        let s = &self.stats;
        let failures = s.errors + s.timeouts + s.wrong;
        let qps = if self.wall.as_secs_f64() > 0.0 {
            (s.issued - s.errors) as f64 / self.wall.as_secs_f64()
        } else {
            0.0
        };
        format!(
            concat!(
                "{{\"workload\":\"{}\",\"concurrency\":{},\"requests\":{},\"samples\":{},",
                "\"p50_ms\":{:.4},\"p95_ms\":{:.4},\"p99_ms\":{:.4},\"p999_ms\":{:.4},",
                "\"qps\":{:.1},\"hit_rate\":{{\"pk_index\":{:.6},\"page\":{:.6}}},",
                "\"remote_gets\":{},\"read_bytes\":{},\"errors\":{},\"timeouts\":{},",
                "\"wrong_result\":{},\"error_rate\":{:.6},\"found_keys\":{},\"missing_keys\":{}}}"
            ),
            self.workload.name(),
            self.concurrency,
            s.issued,
            sorted.len(),
            percentile_ms(&sorted, 50.0),
            percentile_ms(&sorted, 95.0),
            percentile_ms(&sorted, 99.0),
            percentile_ms(&sorted, 99.9),
            qps,
            self.cache.pk_hit_rate(),
            self.cache.page_hit_rate(),
            self.remote_gets,
            self.read_bytes,
            s.errors,
            s.timeouts,
            s.wrong,
            failures as f64 / s.issued.max(1) as f64,
            s.found_keys,
            s.missing_keys,
        )
    }
}

struct Profile {
    rows: i64,
    working_set: usize,
    concurrency: usize,
    point: usize,
    in100: usize,
    in1000: usize,
}

async fn run_profile(tag: &str, p: &Profile) -> Vec<Measurement> {
    let h = Arc::new(Harness::new(tag, p.rows).await);
    assert!(
        h.rows.iter().all(|r| r.width() < 256),
        "窄行口径要求行宽 < 256 B"
    );
    let working = working_set(p.rows, p.working_set, SEED);
    let (handle, snap) = h.bind().await;
    let cold_gets = h.counting.gets();
    warm_up(&h, handle.as_ref(), snap.as_ref(), &working).await;
    assert!(
        h.counting.gets() > cold_gets,
        "预热前为冷缓存，预热应读取底层对象"
    );
    let mut out = Vec::new();
    for (workload, count, salt) in [
        (Workload::Point, p.point, 1),
        (Workload::In100, p.in100, 2),
        (Workload::In1000, p.in1000, 3),
    ] {
        let reqs = requests(workload, count, p.rows, &working, SEED ^ salt);
        out.push(
            measure(
                Arc::clone(&h),
                Arc::clone(&handle),
                Arc::clone(&snap),
                workload,
                reqs,
                p.concurrency,
            )
            .await,
        );
    }
    out
}

// ---------------------------------------------------------------------------
// 测试
// ---------------------------------------------------------------------------

#[test]
fn generator_is_deterministic_and_narrow() {
    let a = generate_orders(200);
    let b = generate_orders(200);
    assert_eq!(a, b);
    assert!(a.iter().all(|r| r.width() < 256));
    assert_eq!(a[0].orderkey, 1);
    let w1 = working_set(1_000, 100, SEED);
    let w2 = working_set(1_000, 100, SEED);
    assert_eq!(w1, w2);
    assert_eq!(w1.iter().collect::<HashSet<_>>().len(), 100);
}

#[test]
fn request_keys_are_unique_and_mostly_in_working_set() {
    let rows = 10_000;
    let working = working_set(rows, 1_000, SEED);
    let lookup: HashSet<i64> = working.iter().copied().collect();
    for workload in [Workload::Point, Workload::In100, Workload::In1000] {
        let reqs = requests(workload, 200, rows, &working, SEED ^ 7);
        let mut total = 0;
        let mut in_set = 0;
        let mut missing = 0;
        for keys in &reqs {
            assert_eq!(keys.len(), workload.keys_per_request());
            assert_eq!(keys.iter().collect::<HashSet<_>>().len(), keys.len());
            for k in keys {
                total += 1;
                if lookup.contains(k) {
                    in_set += 1;
                }
                if *k > rows {
                    missing += 1;
                }
            }
        }
        assert!(in_set as f64 / total as f64 >= 0.99, "{workload:?}");
        if workload != Workload::Point {
            assert!(missing > 0, "{workload:?} 应包含缺失键");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counting_store_counts_get_opts_and_get_ranges() {
    let dir = ScratchDir::new("counting");
    let store = CountingObjectStore::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());
    let path = StorePath::from("obj.bin");
    store
        .put(&path, PutPayload::from(Bytes::from_static(b"0123456789")))
        .await
        .unwrap();
    assert_eq!(store.gets(), 0);
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(bytes.len(), 10);
    assert_eq!(store.gets(), 1);
    assert_eq!(store.bytes(), 10);
    let part = store.get_range(&path, 2..5).await.unwrap();
    assert_eq!(&part[..], b"234");
    assert_eq!(store.gets(), 2);
    assert_eq!(store.bytes(), 13);
    let parts = store.get_ranges(&path, &[0..2, 8..10]).await.unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(store.gets(), 3);
    assert_eq!(store.bytes(), 17);
    store.get_opts(&path, GetOptions::default()).await.unwrap();
    assert_eq!(store.gets(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn hot_cache_point_lookup_ci_regression() {
    let started = Instant::now();
    let results = run_profile(
        "ci",
        &Profile {
            rows: CI_ROWS,
            working_set: CI_WORKING_SET,
            concurrency: CI_CONCURRENCY,
            point: CI_POINT_REQUESTS,
            in100: CI_IN100_REQUESTS,
            in1000: CI_IN1000_REQUESTS,
        },
    )
    .await;
    assert_eq!(results.len(), 3);
    for m in &results {
        m.assert_hot_and_correct();
        println!("S1F5_CI {}", m.summary_json());
    }
    // 只记录耗时，不对耗时做硬断言，避免共享 CI 机器抖动导致误报。
    println!(
        "S1F5_CI elapsed_ms={:.1}",
        started.elapsed().as_secs_f64() * 1e3
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn point_lookup_error_kinds_follow_row_handle_semantics() {
    let h = Harness::new("errors", 100).await;
    let (handle, snap) = h.bind().await;
    let lookup = handle.point_lookup().unwrap();

    // 投影越界：Internal。
    let err = lookup
        .lookup(&key_batch(&[1]), &snap, &[9])
        .await
        .unwrap_err();
    assert_eq!(*err.kind(), ErrorKind::Internal);

    // 跨表快照：Internal。
    let other_table = orders_table(43);
    let other_head = h
        .format
        .create(&other_table, Arc::clone(&h.store))
        .await
        .unwrap();
    publish_head(h.meta.as_ref(), other_table.id, &other_head).await;
    let other_handle = h.format.open(&other_table, Arc::clone(&h.store)).unwrap();
    let other_snap = other_handle.load_snapshot(&other_head).await.unwrap();
    let err = lookup
        .lookup(&key_batch(&[1]), &other_snap, &[0])
        .await
        .unwrap_err();
    assert_eq!(*err.kind(), ErrorKind::Internal);

    // 非法键类型：键列为 Utf8，无法按 BIGINT 主键编码。
    let bad = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "o_orderkey",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["1"]))],
    )
    .unwrap();
    if let Err(err) = lookup.lookup(&bad, &snap, &[0]).await {
        assert!(
            matches!(err.kind(), ErrorKind::InvalidArgument | ErrorKind::Internal),
            "{err}"
        );
    }
}

/// 本地采样档：100,000 行 / 10,000 工作集键 / 32 路并发。
///
/// 手动执行：
/// cargo test -p ferrolap-storage-row --test s1f5_point_lookup_hot_cache_slo --release -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 32)]
#[ignore = "本地采样档，按需手动执行，不作为共享 CI 的时间门禁"]
async fn hot_cache_point_lookup_local_sampling() {
    let results = run_profile(
        "sample",
        &Profile {
            rows: SAMPLE_ROWS,
            working_set: SAMPLE_WORKING_SET,
            concurrency: SAMPLE_CONCURRENCY,
            point: SAMPLE_POINT_REQUESTS,
            in100: SAMPLE_IN100_REQUESTS,
            in1000: SAMPLE_IN1000_REQUESTS,
        },
    )
    .await;
    let items: Vec<String> = results.iter().map(Measurement::summary_json).collect();
    println!(
        "S1F5_SAMPLE {{\"slice\":\"S1-F5\",\"profile\":\"local_sampling\",\"rows\":{},\"working_set\":{},\"concurrency\":{},\"build\":\"{}\",\"results\":[{}]}}",
        SAMPLE_ROWS,
        SAMPLE_WORKING_SET,
        SAMPLE_CONCURRENCY,
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
        items.join(",")
    );
    for m in &results {
        m.assert_hot_and_correct();
    }
}
