//! 列存扫描的 DataFusion 物理计划（存储设计 §7、§9.4）。
//!
//! `build_parquet_exec` 把已裁剪的 [`ScanPlan`] 变成 `DataSourceExec` +
//! `ParquetSource`，并显式装上 `CachedParquetFileReaderFactory`：Ferrolap
//! 自己构造 `ParquetSource`，不经过 ListingTable，DataFusion 不会自动装缓存
//! 读取工厂（§7）。缓存实例取自 `RuntimeEnv` 的
//! `CacheManager::get_file_metadata_cache()`，容量来自
//! `[storage.cache].metadata_cache_size`。
//!
//! 缓存按对象路径做键，不加 ETag 或版本号（架构师 M4 Q6b 定案）：数据文件、
//! Snapshot、Manifest 都不可变，只用仅创建写入（`PutMode::Create`），路径带
//! 唯一 id、不复用，禁止同路径替换；GC 只删除，不在原路径重写。因此缓存
//! 不需要失效，`ObjectMeta` 直接取自 Manifest（`e_tag`、`version` 为空）。

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use ferrolap_storage_api::{PlannedFile, STORAGE_OBJECT_STORE_URL, ScanPlan};

use crate::field_id_adapter::FieldIdPhysicalExprAdapterFactory;
use object_store::ObjectMeta;

/// [`STORAGE_OBJECT_STORE_URL`] 解析后的 `ObjectStoreUrl`。
///
/// 调用方把后端工厂产出的同一个 `Arc<dyn ObjectStore>` 注册在这个地址下；
/// `PlannedFile.path` 是相对存储根的对象路径，原样作为 `ObjectMeta.location`。
pub fn storage_object_store_url() -> ObjectStoreUrl {
    ObjectStoreUrl::parse(STORAGE_OBJECT_STORE_URL).expect("valid storage object store URL")
}

/// 把 `ScanPlan` 变成 DataFusion 执行计划（`DataSourceExec` + `ParquetSource`，
/// 存储设计 §9.4）。
///
/// - `table_schema`：表的完整 Arrow schema（声明类型）；`projection` 是它的列下标。
/// - `df_predicate`：基于 `table_schema` 的完整物理谓词，交给 `ParquetSource`
///   做 row group / 页 / Bloom 裁剪；它不会变成行级精确过滤，上层的
///   `FilterExec` 仍保留（§9.3，`pushdown_filters` 保持 DataFusion 默认关闭）。
/// - `limit`：交给 `FileScanConfig`，与原路径一样只在没有残余过滤时才会被下推到这里。
/// - `runtime`：取对象存储（[`STORAGE_OBJECT_STORE_URL`]）和 `FileMetadataCache`。
///
/// 每个 `ScanPlan.file_groups` 分组对应一个分区；每个 `PlannedFile` 变成带
/// `ObjectMeta` 的 `PartitionedFile`，`footer_size_hint` 作为
/// `metadata_size_hint`。没有文件时返回 `EmptyExec`。
pub fn build_parquet_exec(
    plan: &ScanPlan,
    table_schema: SchemaRef,
    projection: Option<&[usize]>,
    df_predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    runtime: &RuntimeEnv,
) -> Result<Arc<dyn ExecutionPlan>> {
    let groups: Vec<FileGroup> = plan
        .file_groups
        .iter()
        .filter(|group| !group.is_empty())
        .map(|group| {
            group
                .iter()
                .map(partitioned_file)
                .collect::<Result<Vec<_>>>()
                .map(FileGroup::new)
        })
        .collect::<Result<_>>()?;
    if groups.is_empty() {
        let schema = match projection {
            Some(indices) => Arc::new(table_schema.project(indices)?),
            None => table_schema,
        };
        return Ok(Arc::new(EmptyExec::new(schema)));
    }

    let url = storage_object_store_url();
    let store = runtime.object_store(&url)?;
    let factory =
        CachedParquetFileReaderFactory::new(store, runtime.cache_manager.get_file_metadata_cache());
    let mut source =
        ParquetSource::new(table_schema).with_parquet_file_reader_factory(Arc::new(factory));
    if let Some(predicate) = df_predicate {
        source = source.with_predicate(predicate);
    }
    let config = FileScanConfigBuilder::new(url, Arc::new(source))
        .with_file_groups(groups)
        .with_projection_indices(projection.map(<[usize]>::to_vec))?
        .with_limit(limit)
        // O8 / S12：按 PARQUET_FIELD_ID_META_KEY 对齐；无 field id 的文件回退按列名。
        .with_expr_adapter(Some(Arc::new(FieldIdPhysicalExprAdapterFactory)))
        .build();
    Ok(DataSourceExec::from_data_source(config))
}

fn partitioned_file(file: &PlannedFile) -> Result<PartitionedFile> {
    if file.row_groups.is_some() {
        // 列存裁剪目前不产出 row group 子集；收到时报错，避免悄悄读多或读少。
        return Err(DataFusionError::NotImplemented(format!(
            "row group subsets are not supported for {}",
            file.path
        )));
    }
    let meta = ObjectMeta {
        location: file.path.clone(),
        last_modified: file.last_modified.into(),
        size: file.size,
        e_tag: None,
        version: None,
    };
    let partitioned = PartitionedFile::new_from_meta(meta);
    Ok(match file.footer_size_hint {
        0 => partitioned,
        hint => partitioned.with_metadata_size_hint(hint),
    })
}
