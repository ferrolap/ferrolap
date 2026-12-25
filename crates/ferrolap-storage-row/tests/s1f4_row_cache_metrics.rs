//! S1-F4 行存冷段整段页填充与缓存指标验收。
//!
//! 设计依据：docs/design/phase1-batch7-slices.md §2.3。
//! 直接编码多页 RowSegment 写入内存对象存储，用计数包装统计 GET 次数，
//! 经测试入口 load_page_for_test 调用 RowServingCache::load_page。

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_common::{ErrorKind, OpsMetrics};
use ferrolap_storage_api::SnapshotCache;
use ferrolap_storage_row::{
    FIELD_ID_META_KEY, RowServingCache, decode_row_segment, encode_row_segment,
};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as ObjResult,
};

/// 计数型对象存储包装：统计 GET 次数。
#[derive(Debug)]
struct CountingStore {
    inner: Arc<InMemory>,
    gets: AtomicUsize,
}

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            gets: AtomicUsize::new(0),
        }
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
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
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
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

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            FIELD_ID_META_KEY.to_owned(),
            "1".to_owned(),
        )])),
        Field::new("v", DataType::Int64, true).with_metadata(HashMap::from([(
            FIELD_ID_META_KEY.to_owned(),
            "2".to_owned(),
        )])),
    ]))
}

/// 写入一个每页 1 行、共 pages 页的 RowSegment。
async fn put_segment(store: &CountingStore, path: &str, pages: usize) {
    let schema = schema();
    let ids: Vec<i64> = (0..pages as i64).collect();
    let values: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap();
    let keys: Vec<(Vec<u8>, Vec<u8>)> =
        (0..pages).map(|i| (vec![i as u8], vec![i as u8])).collect();
    let bytes = encode_row_segment(&schema, std::slice::from_ref(&batch), 1, &keys).unwrap();
    assert_eq!(decode_row_segment(&bytes).unwrap().pages.len(), pages);
    store
        .put(&StorePath::from(path), PutPayload::from(bytes))
        .await
        .unwrap();
}

fn cache(pk_cap: usize, page_cap: usize) -> RowServingCache {
    RowServingCache::with_capacities(Arc::new(SnapshotCache::new(4)), pk_cap, page_cap)
}

fn id_of(batch: &RecordBatch) -> i64 {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn cold_segment_is_fetched_once_and_other_pages_are_prefilled() {
    let store = CountingStore::new();
    let file_id = uuid::Uuid::now_v7();
    put_segment(&store, "seg/a.row", 4).await;
    let ops = Arc::new(OpsMetrics::new());
    let cache = cache(8, 16).with_ops_metrics(Arc::clone(&ops));

    for page in 0..4u32 {
        let batch = cache
            .load_page_for_test(&store, file_id, "seg/a.row", page)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(id_of(&batch), i64::from(page));
    }
    assert_eq!(store.gets(), 1, "冷段 4 页应只读取一次对象存储");
    let m = cache.metrics();
    assert_eq!(m.page_misses, 1);
    assert_eq!(m.page_hits, 3);
    assert_eq!(m.page_entries, 4);
    assert_eq!(m.page_capacity, 16);

    // 重复加载不增加 GET，全部命中。
    for page in 0..4u32 {
        cache
            .load_page_for_test(&store, file_id, "seg/a.row", page)
            .await
            .unwrap();
    }
    assert_eq!(store.gets(), 1);
    let m = cache.metrics();
    assert_eq!(m.page_misses, 1);
    assert_eq!(m.page_hits, 7);

    // 进程运维计数与本地计数一致。
    let snap = ops.row_cache_snapshot();
    assert_eq!(snap[4], 7, "页命中");
    assert_eq!(snap[5], 1, "页未命中");
    assert_eq!(snap[6], 4, "页条目数");
    assert_eq!(snap[7], 16, "页容量");
    let text = ops.render();
    for line in [
        "# TYPE ferrolap_row_page_cache_hits_total counter",
        "ferrolap_row_page_cache_hits_total 7",
        "# TYPE ferrolap_row_page_cache_misses_total counter",
        "ferrolap_row_page_cache_misses_total 1",
        "# TYPE ferrolap_row_page_cache_entries gauge",
        "ferrolap_row_page_cache_entries 4",
        "# TYPE ferrolap_row_page_cache_capacity gauge",
        "ferrolap_row_page_cache_capacity 16",
    ] {
        assert!(text.lines().any(|l| l == line), "缺少 {line}\n{text}");
    }
}

#[tokio::test]
async fn small_capacity_bounds_prefill_and_keeps_requested_page() {
    let store = CountingStore::new();
    let file_id = uuid::Uuid::now_v7();
    put_segment(&store, "seg/b.row", 4).await;
    let cache = cache(8, 2);

    // 第 3 页（下标 2）。
    cache
        .load_page_for_test(&store, file_id, "seg/b.row", 2)
        .await
        .unwrap();
    assert_eq!(store.gets(), 1);
    assert!(cache.metrics().page_entries <= 2);
    assert_eq!(cache.page_len_for_test(), 2);
    cache
        .load_page_for_test(&store, file_id, "seg/b.row", 2)
        .await
        .unwrap();
    assert_eq!(store.gets(), 1, "请求页应留在缓存中");
    assert_eq!(cache.metrics().page_hits, 1);

    // 读取末页：窗口向后不足时向前补齐，请求页仍保留。
    cache
        .load_page_for_test(&store, file_id, "seg/b.row", 3)
        .await
        .unwrap();
    assert!(cache.page_len_for_test() <= 2);
    let before = store.gets();
    cache
        .load_page_for_test(&store, file_id, "seg/b.row", 3)
        .await
        .unwrap();
    assert_eq!(store.gets(), before, "末页请求后应命中");

    // 容量为 1：只保留请求页。
    let one = self::cache(8, 1);
    let gets = store.gets();
    one.load_page_for_test(&store, file_id, "seg/b.row", 1)
        .await
        .unwrap();
    assert_eq!(store.gets(), gets + 1);
    assert_eq!(one.page_len_for_test(), 1);
    one.load_page_for_test(&store, file_id, "seg/b.row", 1)
        .await
        .unwrap();
    assert_eq!(store.gets(), gets + 1);
    // 同段其他页未被预填。
    one.load_page_for_test(&store, file_id, "seg/b.row", 2)
        .await
        .unwrap();
    assert_eq!(store.gets(), gets + 2);
    assert_eq!(one.page_len_for_test(), 1);
}

#[tokio::test]
async fn zero_capacity_counts_every_load_as_miss() {
    let store = CountingStore::new();
    let file_id = uuid::Uuid::now_v7();
    put_segment(&store, "seg/c.row", 4).await;
    let ops = Arc::new(OpsMetrics::new());
    let cache = cache(0, 0).with_ops_metrics(Arc::clone(&ops));
    for _ in 0..3 {
        for page in 0..4u32 {
            cache
                .load_page_for_test(&store, file_id, "seg/c.row", page)
                .await
                .unwrap();
        }
    }
    assert_eq!(store.gets(), 12);
    let m = cache.metrics();
    assert_eq!(m.page_misses, 12);
    assert_eq!(m.page_hits, 0);
    assert_eq!(m.page_entries, 0);
    assert_eq!(m.page_capacity, 0);
    assert_eq!(m.pk_index_entries, 0);
    assert_eq!(m.pk_index_capacity, 0);
    let snap = ops.row_cache_snapshot();
    assert_eq!(snap[5], 12);
    assert_eq!(&snap[6..8], &[0, 0]);
    assert_eq!(&snap[2..4], &[0, 0]);
}

#[tokio::test]
async fn out_of_range_page_is_internal_error_and_caches_nothing() {
    let store = CountingStore::new();
    let file_id = uuid::Uuid::now_v7();
    put_segment(&store, "seg/d.row", 2).await;
    let cache = cache(8, 16);
    let err = cache
        .load_page_for_test(&store, file_id, "seg/d.row", 2)
        .await
        .unwrap_err();
    assert_eq!(*err.kind(), ErrorKind::Internal);
    assert_eq!(cache.page_len_for_test(), 0);
    // 之后正常读取仍可预填。
    cache
        .load_page_for_test(&store, file_id, "seg/d.row", 0)
        .await
        .unwrap();
    assert_eq!(cache.page_len_for_test(), 2);
}

#[test]
fn ops_metrics_injection_publishes_capacities() {
    let ops = Arc::new(OpsMetrics::new());
    let cache = cache(4, 4).with_ops_metrics(Arc::clone(&ops));
    let m = cache.metrics();
    assert_eq!(m.pk_index_capacity, 4);
    assert_eq!(m.page_capacity, 4);
    assert_eq!(&ops.row_cache_snapshot()[2..4], &[0, 4]);
    assert_eq!(&ops.row_cache_snapshot()[6..8], &[0, 4]);
}

#[test]
fn ops_metrics_render_zero_row_cache_series_before_engine_attach() {
    let text = OpsMetrics::new().render();
    for (name, ty) in [
        ("ferrolap_row_pk_index_cache_hits_total", "counter"),
        ("ferrolap_row_pk_index_cache_misses_total", "counter"),
        ("ferrolap_row_pk_index_cache_entries", "gauge"),
        ("ferrolap_row_pk_index_cache_capacity", "gauge"),
        ("ferrolap_row_page_cache_hits_total", "counter"),
        ("ferrolap_row_page_cache_misses_total", "counter"),
        ("ferrolap_row_page_cache_entries", "gauge"),
        ("ferrolap_row_page_cache_capacity", "gauge"),
    ] {
        assert!(
            text.lines().any(|l| l == format!("# TYPE {name} {ty}")),
            "{name}\n{text}"
        );
        assert!(
            text.lines().any(|l| l == format!("{name} 0")),
            "{name}\n{text}"
        );
    }
}

fn empty_index() -> Arc<ferrolap_storage_row::PkIndex> {
    Arc::new(ferrolap_storage_row::PkIndex {
        pk_field_ids: Vec::new(),
        entries: Vec::new(),
    })
}

#[test]
fn pk_index_cache_hits_misses_entries_and_eviction_gauges() {
    let ops = Arc::new(OpsMetrics::new());
    let cache = cache(2, 4).with_ops_metrics(Arc::clone(&ops));
    assert!(!cache.get_pk_index_for_test("a.pkidx"));
    cache.insert_pk_index_for_test("a.pkidx", empty_index());
    assert!(cache.get_pk_index_for_test("a.pkidx"));
    cache.insert_pk_index_for_test("b.pkidx", empty_index());
    cache.insert_pk_index_for_test("c.pkidx", empty_index());
    let m = cache.metrics();
    assert_eq!(m.pk_index_misses, 1);
    assert_eq!(m.pk_index_hits, 1);
    assert_eq!(m.pk_index_entries, 2, "容量为 2，第三次插入应淘汰一个");
    let snap = ops.row_cache_snapshot();
    assert_eq!(&snap[0..4], &[1, 1, 2, 2]);
    let text = ops.render();
    for line in [
        "# TYPE ferrolap_row_pk_index_cache_hits_total counter",
        "ferrolap_row_pk_index_cache_hits_total 1",
        "# TYPE ferrolap_row_pk_index_cache_misses_total counter",
        "ferrolap_row_pk_index_cache_misses_total 1",
        "# TYPE ferrolap_row_pk_index_cache_entries gauge",
        "ferrolap_row_pk_index_cache_entries 2",
        "# TYPE ferrolap_row_pk_index_cache_capacity gauge",
        "ferrolap_row_pk_index_cache_capacity 2",
    ] {
        assert!(text.lines().any(|l| l == line), "缺少 {line}\n{text}");
    }

    // 容量为 0：每次查询都记未命中，条目数与容量为 0。
    let zero = cache_zero();
    zero.insert_pk_index_for_test("a.pkidx", empty_index());
    for _ in 0..3 {
        assert!(!zero.get_pk_index_for_test("a.pkidx"));
    }
    let m = zero.metrics();
    assert_eq!(m.pk_index_misses, 3);
    assert_eq!(m.pk_index_hits, 0);
    assert_eq!(m.pk_index_entries, 0);
    assert_eq!(m.pk_index_capacity, 0);
}

fn cache_zero() -> RowServingCache {
    cache(0, 0)
}
