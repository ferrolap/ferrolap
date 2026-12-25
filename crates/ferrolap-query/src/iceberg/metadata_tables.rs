//! M9-5B / M9-7A / M9-9A：外部表只读元数据表（`<table>$snapshots` / `<table>$refs` /
//! `<table>$history` / `<table>$manifests` / `<table>$files` / `<table>$partitions`）。
//!
//! `$snapshots` / `$refs` / `$history` 只读当前 metadata.json；
//! `$manifests` / `$files` / `$partitions` 只读 manifest list / manifest 清单，绝不读取数据或 delete Parquet 文件。


use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    BooleanArray, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use ferrolap_common::{Error, Result};

use super::meta::IcebergTableMetadata;
use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
};

/// 支持的元数据表种类。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetadataTableKind {
    /// `<table>$snapshots`
    Snapshots,
    /// `<table>$refs`
    Refs,
    /// `<table>$history`
    History,
    /// `<table>$manifests`
    Manifests,
    /// `<table>$files`
    Files,
    /// `<table>$partitions`（M9-9A）
    Partitions,
}

impl MetadataTableKind {
    /// 元数据表后缀（不含 `$`），用于错误信息。
    pub fn suffix(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::Refs => "refs",
            Self::History => "history",
            Self::Manifests => "manifests",
            Self::Files => "files",
            Self::Partitions => "partitions",
        }
    }
}

/// 拆分表名末尾的元数据表后缀。后缀大小写不敏感（`$SNAPSHOTS`、`$Refs`、`$History` 等）。
///
/// 返回 `(基础表名, 种类)`。没有可识别后缀、或 `$` 之前没有表名时返回 `None`，
/// 调用方按普通表名处理。`$entries` 等其他后缀不识别。
pub fn split_metadata_table_suffix(table: &str) -> Option<(&str, MetadataTableKind)> {
    let (base, suffix) = table.rsplit_once('$')?;
    if base.is_empty() {
        return None;
    }
    if suffix.eq_ignore_ascii_case("snapshots") {
        Some((base, MetadataTableKind::Snapshots))
    } else if suffix.eq_ignore_ascii_case("refs") {
        Some((base, MetadataTableKind::Refs))
    } else if suffix.eq_ignore_ascii_case("history") {
        Some((base, MetadataTableKind::History))
    } else if suffix.eq_ignore_ascii_case("manifests") {
        Some((base, MetadataTableKind::Manifests))
    } else if suffix.eq_ignore_ascii_case("files") {
        Some((base, MetadataTableKind::Files))
    } else if suffix.eq_ignore_ascii_case("partitions") {
        Some((base, MetadataTableKind::Partitions))
    } else {
        None
    }
}

/// UTC 微秒时间戳类型，与 Iceberg `timestamptz` 的 Arrow 映射一致。
fn utc_microsecond_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// 把有序字符串映射渲染为按键排序的紧凑 JSON 对象文本。
fn sorted_string_map_json(entries: &BTreeMap<String, String>) -> String {
    let map: serde_json::Map<String, serde_json::Value> = entries
        .iter()
        .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
        .collect();
    serde_json::Value::Object(map).to_string()
}

/// 构造 `$snapshots` 内存表。
///
/// 列：`committed_at`、`snapshot_id`、`parent_id`、`operation`、`manifest_list`、`summary`；
/// 按 `snapshot_id` 升序输出 metadata 中现存的全部快照。
/// `timestamp-ms` 换算为微秒时溢出返回 `InvalidArgument`（含表名与 snapshot-id）。
pub fn snapshots_table(
    table_label: &str,
    metadata: &IcebergTableMetadata,
) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("committed_at", utc_microsecond_type(), true),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("parent_id", DataType::Int64, true),
        Field::new("operation", DataType::Utf8, true),
        Field::new("manifest_list", DataType::Utf8, true),
        Field::new("summary", DataType::Utf8, true),
    ]));
    // snapshots 以 BTreeMap 按 snapshot-id 升序存放。
    let mut committed_at = Vec::with_capacity(metadata.snapshots.len());
    let mut snapshot_ids = Vec::with_capacity(metadata.snapshots.len());
    let mut parent_ids = Vec::with_capacity(metadata.snapshots.len());
    let mut operations = Vec::with_capacity(metadata.snapshots.len());
    let mut manifest_lists = Vec::with_capacity(metadata.snapshots.len());
    let mut summaries = Vec::with_capacity(metadata.snapshots.len());
    for snapshot in metadata.snapshots.values() {
        let micros = match snapshot.timestamp_ms {
            None => None,
            Some(ms) => Some(ms.checked_mul(1000).ok_or_else(|| {
                Error::invalid_argument(format!(
                    "Iceberg table '{table_label}' snapshot-id {}: timestamp-ms {ms} overflows microseconds",
                    snapshot.snapshot_id
                ))
            })?),
        };
        committed_at.push(micros);
        snapshot_ids.push(snapshot.snapshot_id);
        parent_ids.push(snapshot.parent_snapshot_id);
        operations.push(snapshot.summary.get("operation").cloned());
        manifest_lists.push(Some(snapshot.manifest_list.clone()));
        summaries.push(Some(sorted_string_map_json(&snapshot.summary)));
    }
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(TimestampMicrosecondArray::from(committed_at).with_timezone("UTC")),
            Arc::new(Int64Array::from(snapshot_ids)),
            Arc::new(Int64Array::from(parent_ids)),
            Arc::new(StringArray::from(operations)),
            Arc::new(StringArray::from(manifest_lists)),
            Arc::new(StringArray::from(summaries)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $snapshots batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $snapshots table: {error}")))?;
    Ok(Arc::new(table))
}

/// 构造 `$refs` 内存表。
///
/// 列：`name`、`type`、`snapshot_id`；按 `name` 升序。只输出这一只读子集，
/// 不输出引用的保留策略等其他属性。
pub fn refs_table(metadata: &IcebergTableMetadata) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, true),
        Field::new("snapshot_id", DataType::Int64, false),
    ]));
    // refs 以 BTreeMap 按名称升序存放。
    let names: Vec<String> = metadata.refs.keys().cloned().collect();
    let types: Vec<Option<String>> = metadata.refs.values().map(|r| r.ref_type.clone()).collect();
    let ids: Vec<i64> = metadata.refs.values().map(|r| r.snapshot_id).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(types)),
            Arc::new(Int64Array::from(ids)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $refs batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $refs table: {error}")))?;
    Ok(Arc::new(table))
}

/// 构造 `$history` 内存表（M9-7A）。
///
/// 列：`made_current_at`、`snapshot_id`、`parent_id`、`is_current_ancestor`；
/// 保持 `snapshot_log` 原始顺序。沿 `parent_snapshot_id` 向上追溯祖先链时带已访问集合防环。
pub fn history_table(
    table_label: &str,
    metadata: &IcebergTableMetadata,
) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("made_current_at", utc_microsecond_type(), false),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("parent_id", DataType::Int64, true),
        Field::new("is_current_ancestor", DataType::Boolean, false),
    ]));

    let mut ancestors = HashSet::new();
    let mut cursor = metadata.current_snapshot_id;
    while let Some(id) = cursor {
        if !ancestors.insert(id) {
            break;
        }
        cursor = metadata
            .snapshots
            .get(&id)
            .and_then(|snapshot| snapshot.parent_snapshot_id);
    }

    let mut made_current_at = Vec::with_capacity(metadata.snapshot_log.len());
    let mut snapshot_ids = Vec::with_capacity(metadata.snapshot_log.len());
    let mut parent_ids = Vec::with_capacity(metadata.snapshot_log.len());
    let mut is_current_ancestor = Vec::with_capacity(metadata.snapshot_log.len());

    for entry in &metadata.snapshot_log {
        let micros = entry.timestamp_ms.checked_mul(1000).ok_or_else(|| {
            Error::invalid_argument(format!(
                "Iceberg table '{table_label}' snapshot-id {}: timestamp-ms {} overflows microseconds",
                entry.snapshot_id, entry.timestamp_ms
            ))
        })?;
        made_current_at.push(micros);
        snapshot_ids.push(entry.snapshot_id);
        parent_ids.push(
            metadata
                .snapshots
                .get(&entry.snapshot_id)
                .and_then(|snapshot| snapshot.parent_snapshot_id),
        );
        is_current_ancestor.push(ancestors.contains(&entry.snapshot_id));
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(TimestampMicrosecondArray::from(made_current_at).with_timezone("UTC")),
            Arc::new(Int64Array::from(snapshot_ids)),
            Arc::new(Int64Array::from(parent_ids)),
            Arc::new(BooleanArray::from(is_current_ancestor)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $history batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $history table: {error}")))?;
    Ok(Arc::new(table))
}

/// 构造 `$manifests` 内存表（M9-7A）。
///
/// 保持 manifest list 条目原始顺序；空列表返回 0 行且列 schema 完整。
pub fn manifests_table(manifests: &[ManifestFileEntry]) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("content", DataType::Int32, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("length", DataType::Int64, false),
        Field::new("partition_spec_id", DataType::Int32, false),
        Field::new("added_snapshot_id", DataType::Int64, true),
        Field::new("added_data_files_count", DataType::Int32, true),
        Field::new("existing_data_files_count", DataType::Int32, true),
        Field::new("deleted_data_files_count", DataType::Int32, true),
        Field::new("sequence_number", DataType::Int64, false),
        Field::new("min_sequence_number", DataType::Int64, false),
    ]));

    let mut contents = Vec::with_capacity(manifests.len());
    let mut paths = Vec::with_capacity(manifests.len());
    let mut lengths = Vec::with_capacity(manifests.len());
    let mut spec_ids = Vec::with_capacity(manifests.len());
    let mut added_snapshot_ids = Vec::with_capacity(manifests.len());
    let mut added_counts = Vec::with_capacity(manifests.len());
    let mut existing_counts = Vec::with_capacity(manifests.len());
    let mut deleted_counts = Vec::with_capacity(manifests.len());
    let mut seq_nums = Vec::with_capacity(manifests.len());
    let mut min_seq_nums = Vec::with_capacity(manifests.len());

    for manifest in manifests {
        contents.push(match manifest.content {
            ManifestContent::Data => 0i32,
            ManifestContent::Deletes => 1i32,
        });
        paths.push(manifest.manifest_path.clone());
        lengths.push(manifest.manifest_length);
        spec_ids.push(manifest.partition_spec_id);
        added_snapshot_ids.push(manifest.added_snapshot_id);
        added_counts.push(manifest.added_files_count);
        existing_counts.push(manifest.existing_files_count);
        deleted_counts.push(manifest.deleted_files_count);
        seq_nums.push(manifest.sequence_number);
        min_seq_nums.push(manifest.min_sequence_number);
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(contents)),
            Arc::new(StringArray::from(paths)),
            Arc::new(Int64Array::from(lengths)),
            Arc::new(Int32Array::from(spec_ids)),
            Arc::new(Int64Array::from(added_snapshot_ids)),
            Arc::new(Int32Array::from(added_counts)),
            Arc::new(Int32Array::from(existing_counts)),
            Arc::new(Int32Array::from(deleted_counts)),
            Arc::new(Int64Array::from(seq_nums)),
            Arc::new(Int64Array::from(min_seq_nums)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $manifests batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $manifests table: {error}")))?;
    Ok(Arc::new(table))
}

/// 构造 `$files` 内存表（M9-7A）。
///
/// 输入为 `(所属 manifest 的 partition_spec_id, 存活文件条目)`；按输入顺序输出，
/// 空列表返回 0 行且列 schema 完整。
pub fn files_table(files: &[(i32, DataFileEntry)]) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("content", DataType::Int32, false),
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_format", DataType::Utf8, false),
        Field::new("spec_id", DataType::Int32, false),
        Field::new("partition", DataType::Utf8, false),
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("sequence_number", DataType::Int64, false),
        Field::new("equality_ids", DataType::Utf8, true),
    ]));

    let mut contents = Vec::with_capacity(files.len());
    let mut file_paths = Vec::with_capacity(files.len());
    let mut file_formats = Vec::with_capacity(files.len());
    let mut spec_ids = Vec::with_capacity(files.len());
    let mut partitions = Vec::with_capacity(files.len());
    let mut record_counts = Vec::with_capacity(files.len());
    let mut file_sizes = Vec::with_capacity(files.len());
    let mut seq_nums = Vec::with_capacity(files.len());
    let mut equality_ids = Vec::with_capacity(files.len());

    for (spec_id, file) in files {
        contents.push(match file.content {
            DataFileContent::Data => 0i32,
            DataFileContent::PositionDeletes => 1i32,
            DataFileContent::EqualityDeletes => 2i32,
        });
        file_paths.push(file.file_path.clone());
        file_formats.push(match file.file_format {
            IcebergFileFormat::Parquet => "PARQUET",
            IcebergFileFormat::Other => "OTHER",
        });
        spec_ids.push(*spec_id);
        partitions.push(sorted_string_map_json(&file.partition));
        record_counts.push(file.record_count);
        file_sizes.push(file.file_size_in_bytes);
        seq_nums.push(file.sequence_number);
        let eq =
            if file.content == DataFileContent::EqualityDeletes && !file.equality_ids.is_empty() {
                let arr: Vec<serde_json::Value> = file
                    .equality_ids
                    .iter()
                    .map(|id| serde_json::Value::from(*id))
                    .collect();
                Some(serde_json::Value::Array(arr).to_string())
            } else {
                None
            };
        equality_ids.push(eq);
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(contents)),
            Arc::new(StringArray::from(file_paths)),
            Arc::new(StringArray::from(file_formats)),
            Arc::new(Int32Array::from(spec_ids)),
            Arc::new(StringArray::from(partitions)),
            Arc::new(Int64Array::from(record_counts)),
            Arc::new(Int64Array::from(file_sizes)),
            Arc::new(Int64Array::from(seq_nums)),
            Arc::new(StringArray::from(equality_ids)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $files batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $files table: {error}")))?;
    Ok(Arc::new(table))
}

/// 返回元数据表的静态 Arrow Schema（M9-9A：`DESC` / `SHOW COLUMNS` 复用，不读数据）。
pub fn metadata_table_schema(kind: MetadataTableKind) -> SchemaRef {
    match kind {
        MetadataTableKind::Snapshots => Arc::new(Schema::new(vec![
            Field::new("committed_at", utc_microsecond_type(), true),
            Field::new("snapshot_id", DataType::Int64, false),
            Field::new("parent_id", DataType::Int64, true),
            Field::new("operation", DataType::Utf8, true),
            Field::new("manifest_list", DataType::Utf8, true),
            Field::new("summary", DataType::Utf8, true),
        ])),
        MetadataTableKind::Refs => Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("type", DataType::Utf8, true),
            Field::new("snapshot_id", DataType::Int64, false),
        ])),
        MetadataTableKind::History => Arc::new(Schema::new(vec![
            Field::new("made_current_at", utc_microsecond_type(), false),
            Field::new("snapshot_id", DataType::Int64, false),
            Field::new("parent_id", DataType::Int64, true),
            Field::new("is_current_ancestor", DataType::Boolean, false),
        ])),
        MetadataTableKind::Manifests => Arc::new(Schema::new(vec![
            Field::new("content", DataType::Int32, false),
            Field::new("path", DataType::Utf8, false),
            Field::new("length", DataType::Int64, false),
            Field::new("partition_spec_id", DataType::Int32, false),
            Field::new("added_snapshot_id", DataType::Int64, true),
            Field::new("added_data_files_count", DataType::Int32, true),
            Field::new("existing_data_files_count", DataType::Int32, true),
            Field::new("deleted_data_files_count", DataType::Int32, true),
            Field::new("sequence_number", DataType::Int64, false),
            Field::new("min_sequence_number", DataType::Int64, false),
        ])),
        MetadataTableKind::Files => Arc::new(Schema::new(vec![
            Field::new("content", DataType::Int32, false),
            Field::new("file_path", DataType::Utf8, false),
            Field::new("file_format", DataType::Utf8, false),
            Field::new("spec_id", DataType::Int32, false),
            Field::new("partition", DataType::Utf8, false),
            Field::new("record_count", DataType::Int64, false),
            Field::new("file_size_in_bytes", DataType::Int64, false),
            Field::new("sequence_number", DataType::Int64, false),
            Field::new("equality_ids", DataType::Utf8, true),
        ])),
        MetadataTableKind::Partitions => partitions_schema(),
    }
}

fn partitions_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("partition", DataType::Utf8, false),
        Field::new("spec_id", DataType::Int32, false),
        Field::new("record_count", DataType::Int64, false),
        Field::new("file_count", DataType::Int32, false),
        Field::new("total_data_file_size_in_bytes", DataType::Int64, false),
        Field::new("position_delete_record_count", DataType::Int64, false),
        Field::new("position_delete_file_count", DataType::Int32, false),
        Field::new("equality_delete_record_count", DataType::Int64, false),
        Field::new("equality_delete_file_count", DataType::Int32, false),
    ]))
}

#[derive(Default)]
struct PartitionAgg {
    record_count: i64,
    file_count: i32,
    total_data_file_size_in_bytes: i64,
    position_delete_record_count: i64,
    position_delete_file_count: i32,
    equality_delete_record_count: i64,
    equality_delete_file_count: i32,
}

/// 构造 `$partitions` 内存表（M9-9A）。
///
/// 输入为 `(所属 manifest 的 partition_spec_id, 存活文件条目)`（`DELETED` 已在
/// manifest 读取时丢弃）。按 `(spec_id, partition)` 字典序升序聚合输出；空列表
/// 返回 0 行且列 schema 完整。无分区文件的 `partition` 为 `"{}"`。
pub fn partitions_table(files: &[(i32, DataFileEntry)]) -> Result<Arc<dyn TableProvider>> {
    let schema = partitions_schema();
    let mut aggs: BTreeMap<(i32, String), PartitionAgg> = BTreeMap::new();
    for (spec_id, file) in files {
        let partition = sorted_string_map_json(&file.partition);
        let agg = aggs.entry((*spec_id, partition)).or_default();
        match file.content {
            DataFileContent::Data => {
                agg.record_count = agg.record_count.saturating_add(file.record_count);
                agg.file_count = agg.file_count.saturating_add(1);
                agg.total_data_file_size_in_bytes = agg
                    .total_data_file_size_in_bytes
                    .saturating_add(file.file_size_in_bytes);
            }
            DataFileContent::PositionDeletes => {
                agg.position_delete_record_count = agg
                    .position_delete_record_count
                    .saturating_add(file.record_count);
                agg.position_delete_file_count = agg.position_delete_file_count.saturating_add(1);
            }
            DataFileContent::EqualityDeletes => {
                agg.equality_delete_record_count = agg
                    .equality_delete_record_count
                    .saturating_add(file.record_count);
                agg.equality_delete_file_count = agg.equality_delete_file_count.saturating_add(1);
            }
        }
    }

    let mut partitions = Vec::with_capacity(aggs.len());
    let mut spec_ids = Vec::with_capacity(aggs.len());
    let mut record_counts = Vec::with_capacity(aggs.len());
    let mut file_counts = Vec::with_capacity(aggs.len());
    let mut total_sizes = Vec::with_capacity(aggs.len());
    let mut pos_rec = Vec::with_capacity(aggs.len());
    let mut pos_files = Vec::with_capacity(aggs.len());
    let mut eq_rec = Vec::with_capacity(aggs.len());
    let mut eq_files = Vec::with_capacity(aggs.len());
    for ((spec_id, partition), agg) in aggs {
        partitions.push(partition);
        spec_ids.push(spec_id);
        record_counts.push(agg.record_count);
        file_counts.push(agg.file_count);
        total_sizes.push(agg.total_data_file_size_in_bytes);
        pos_rec.push(agg.position_delete_record_count);
        pos_files.push(agg.position_delete_file_count);
        eq_rec.push(agg.equality_delete_record_count);
        eq_files.push(agg.equality_delete_file_count);
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(partitions)),
            Arc::new(Int32Array::from(spec_ids)),
            Arc::new(Int64Array::from(record_counts)),
            Arc::new(Int32Array::from(file_counts)),
            Arc::new(Int64Array::from(total_sizes)),
            Arc::new(Int64Array::from(pos_rec)),
            Arc::new(Int32Array::from(pos_files)),
            Arc::new(Int64Array::from(eq_rec)),
            Arc::new(Int32Array::from(eq_files)),
        ],
    )
    .map_err(|error| Error::internal(format!("cannot build $partitions batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("cannot build $partitions table: {error}")))?;
    Ok(Arc::new(table))
}


/// 按种类构造仅依赖 `metadata.json` 的元数据表（`$snapshots` / `$refs` / `$history`）。
pub fn metadata_table(
    kind: MetadataTableKind,
    table_label: &str,
    metadata: &IcebergTableMetadata,
) -> Result<Arc<dyn TableProvider>> {
    match kind {
        MetadataTableKind::Snapshots => snapshots_table(table_label, metadata),
        MetadataTableKind::Refs => refs_table(metadata),
        MetadataTableKind::History => history_table(table_label, metadata),
        MetadataTableKind::Manifests
        | MetadataTableKind::Files
        | MetadataTableKind::Partitions => Err(Error::internal(format!(
            "metadata table '${}' requires manifest loading via load_external_metadata_table",
            kind.suffix()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::meta::parse_metadata_json;
    use datafusion::arrow::array::Array;
    use ferrolap_common::ErrorKind;

    #[test]
    fn split_suffix_is_case_insensitive_for_six_supported_tables() {
        assert_eq!(
            split_metadata_table_suffix("t$snapshots"),
            Some(("t", MetadataTableKind::Snapshots))
        );
        assert_eq!(
            split_metadata_table_suffix("t$SNAPSHOTS"),
            Some(("t", MetadataTableKind::Snapshots))
        );
        assert_eq!(
            split_metadata_table_suffix("t$Refs"),
            Some(("t", MetadataTableKind::Refs))
        );
        assert_eq!(
            split_metadata_table_suffix("t$history"),
            Some(("t", MetadataTableKind::History))
        );
        assert_eq!(
            split_metadata_table_suffix("t$HISTORY"),
            Some(("t", MetadataTableKind::History))
        );
        assert_eq!(
            split_metadata_table_suffix("t$Manifests"),
            Some(("t", MetadataTableKind::Manifests))
        );
        assert_eq!(
            split_metadata_table_suffix("t$FILES"),
            Some(("t", MetadataTableKind::Files))
        );
        assert_eq!(split_metadata_table_suffix("t$entries"), None);
        assert_eq!(
            split_metadata_table_suffix("t$partitions"),
            Some(("t", MetadataTableKind::Partitions))
        );
        assert_eq!(
            split_metadata_table_suffix("t$PARTITIONS"),
            Some(("t", MetadataTableKind::Partitions))
        );
        assert_eq!(split_metadata_table_suffix("t$all_data_files"), None);
        assert_eq!(split_metadata_table_suffix("t"), None);
        assert_eq!(split_metadata_table_suffix("$snapshots"), None);
        assert_eq!(split_metadata_table_suffix("$history"), None);
        assert_eq!(
            split_metadata_table_suffix("a$b$snapshots"),
            Some(("a$b", MetadataTableKind::Snapshots))
        );
    }

    fn meta(snapshots: &str, refs: &str) -> IcebergTableMetadata {
        let json = format!(
            r#"{{"format-version": 2, "location": "file:///wh/ns/t", "current-schema-id": 0,
               "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
               "snapshots": [{snapshots}], "refs": {{{refs}}}}}"#
        );
        parse_metadata_json(json.as_bytes()).unwrap()
    }

    fn meta_with_history(
        current_snapshot_id: Option<i64>,
        snapshots: &str,
        snapshot_log: &str,
    ) -> IcebergTableMetadata {
        let current = match current_snapshot_id {
            Some(id) => format!(r#""current-snapshot-id": {id},"#),
            None => String::new(),
        };
        let json = format!(
            r#"{{"format-version": 2, "location": "file:///wh/ns/t", "current-schema-id": 0,
               "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
               {current}
               "snapshots": [{snapshots}],
               "snapshot-log": [{snapshot_log}]}}"#
        );
        parse_metadata_json(json.as_bytes()).unwrap()
    }

    #[tokio::test]
    async fn snapshots_rows_sorted_with_nulls_and_sorted_summary() {
        let m = meta(
            r#"{"snapshot-id": 20, "parent-snapshot-id": 10, "manifest-list": "m20"},
               {"snapshot-id": 10, "timestamp-ms": -5, "manifest-list": "m10",
                "summary": {"z": "1", "operation": "append", "a": "2"}}"#,
            r#""main": {"snapshot-id": 20, "type": "branch"}, "a": {"snapshot-id": 10}"#,
        );
        let table = snapshots_table("c.ns.t", &m).unwrap();
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("s", table).unwrap();
        let batches = ctx
            .sql("SELECT committed_at, snapshot_id, parent_id, operation, manifest_list, summary FROM s")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b = &batches[0];
        assert_eq!(
            b.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        let ts = b
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), -5000);
        assert!(ts.is_null(1));
        let ids = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids.value(0), ids.value(1)), (10, 20));
        let parents = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(parents.is_null(0));
        assert_eq!(parents.value(1), 10);
        let summary = b.column(5).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(
            summary.value(0),
            r#"{"a":"2","operation":"append","z":"1"}"#,
        );
        assert_eq!(summary.value(1), "{}");

        let refs = refs_table(&m).unwrap();
        ctx.register_table("r", refs).unwrap();
        let batches = ctx
            .sql("SELECT name, type, snapshot_id FROM r")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b = &batches[0];
        let names = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((names.value(0), names.value(1)), ("a", "main"));
        let types = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(types.is_null(0));
        assert_eq!(types.value(1), "branch");
    }

    #[test]
    fn snapshots_timestamp_overflow_reports_table_and_snapshot() {
        for ms in [i64::MAX, i64::MIN] {
            let m = meta(
                &format!(r#"{{"snapshot-id": 77, "timestamp-ms": {ms}, "manifest-list": "m"}}"#),
                "",
            );
            let err = snapshots_table("c.ns.t", &m).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
            let text = err.to_string();
            assert!(text.contains("c.ns.t"), "{text}");
            assert!(text.contains("snapshot-id 77"), "{text}");
        }
    }

    #[tokio::test]
    async fn history_tracks_ancestors_expired_snapshots_and_cycle_guard() {
        // Branch switch: 10 -> 20 (abandoned), 10 -> 30 (current); 5 expired (not in snapshots).
        let m = meta_with_history(
            Some(30),
            r#"{"snapshot-id": 10, "manifest-list": "m10"},
               {"snapshot-id": 20, "parent-snapshot-id": 10, "manifest-list": "m20"},
               {"snapshot-id": 30, "parent-snapshot-id": 10, "manifest-list": "m30"}"#,
            r#"{"timestamp-ms": 500, "snapshot-id": 5},
               {"timestamp-ms": 1000, "snapshot-id": 10},
               {"timestamp-ms": 2000, "snapshot-id": 20},
               {"timestamp-ms": 3000, "snapshot-id": 30}"#,
        );
        let table = history_table("c.ns.t", &m).unwrap();
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("h", table).unwrap();
        let batches = ctx
            .sql("SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor FROM h")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b = &batches[0];
        assert_eq!(b.num_rows(), 4);
        assert!(!b.schema().field(0).is_nullable());
        assert!(!b.schema().field(1).is_nullable());
        assert!(b.schema().field(2).is_nullable());
        assert!(!b.schema().field(3).is_nullable());
        let ts = b
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(
            (ts.value(0), ts.value(1), ts.value(2), ts.value(3)),
            (500_000, 1_000_000, 2_000_000, 3_000_000)
        );
        let ids = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            (ids.value(0), ids.value(1), ids.value(2), ids.value(3)),
            (5, 10, 20, 30)
        );
        let parents = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(parents.is_null(0));
        assert!(parents.is_null(1));
        assert_eq!(parents.value(2), 10);
        assert_eq!(parents.value(3), 10);
        let anc = b.column(3).as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(
            (anc.value(0), anc.value(1), anc.value(2), anc.value(3)),
            (false, true, false, true)
        );

        // Cycle in parent_snapshot_id must terminate without looping forever.
        let cyclic = meta_with_history(
            Some(2),
            r#"{"snapshot-id": 1, "parent-snapshot-id": 2, "manifest-list": "m1"},
               {"snapshot-id": 2, "parent-snapshot-id": 1, "manifest-list": "m2"}"#,
            r#"{"timestamp-ms": 1, "snapshot-id": 1}, {"timestamp-ms": 2, "snapshot-id": 2}"#,
        );
        let cyclic_table = history_table("c.ns.t", &cyclic).unwrap();
        ctx.register_table("hc", cyclic_table).unwrap();
        let batches = ctx
            .sql("SELECT is_current_ancestor FROM hc")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let anc = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!((anc.value(0), anc.value(1)), (true, true));

        // Empty snapshot_log returns 0 rows with full schema.
        let empty = meta_with_history(None, "", "");
        let empty_table = history_table("c.ns.t", &empty).unwrap();
        assert_eq!(empty_table.schema().fields().len(), 4);
        ctx.register_table("he", empty_table).unwrap();
        let batches = ctx
            .sql("SELECT * FROM he")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0);
    }

    #[test]
    fn history_timestamp_overflow_returns_invalid_argument() {
        let m = meta_with_history(
            Some(1),
            r#"{"snapshot-id": 1, "manifest-list": "m"}"#,
            &format!(r#"{{"timestamp-ms": {}, "snapshot-id": 1}}"#, i64::MAX),
        );
        let err = history_table("c.ns.t", &m).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(err.to_string().contains("c.ns.t"));
    }

    #[tokio::test]
    async fn manifests_and_files_tables_preserve_schema_order_and_nullability() {
        let empty_m = manifests_table(&[]).unwrap();
        assert_eq!(empty_m.schema().fields().len(), 10);
        let empty_f = files_table(&[]).unwrap();
        assert_eq!(empty_f.schema().fields().len(), 9);

        let manifests = vec![
            ManifestFileEntry {
                manifest_path: "file:///wh/m1.avro".to_owned(),
                manifest_length: 128,
                partition_spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 2,
                min_sequence_number: 1,
                added_snapshot_id: Some(10),
                added_files_count: Some(2),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            },
            ManifestFileEntry {
                manifest_path: "file:///wh/m2.avro".to_owned(),
                manifest_length: 64,
                partition_spec_id: 1,
                content: ManifestContent::Deletes,
                sequence_number: 3,
                min_sequence_number: 3,
                added_snapshot_id: None,
                added_files_count: None,
                existing_files_count: None,
                deleted_files_count: None,
                partitions: Vec::new(),
            },
        ];
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("m", manifests_table(&manifests).unwrap())
            .unwrap();
        let batches = ctx
            .sql("SELECT * FROM m")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b = &batches[0];
        assert_eq!(b.num_rows(), 2);
        let content = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!((content.value(0), content.value(1)), (0, 1));
        let added_snap = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(added_snap.value(0), 10);
        assert!(added_snap.is_null(1));

        let mut part = BTreeMap::new();
        part.insert("z".to_owned(), "2".to_owned());
        part.insert("a".to_owned(), "1".to_owned());
        let files = vec![
            (
                0,
                DataFileEntry {
                    content: DataFileContent::Data,
                    file_path: "file:///wh/d1.parquet".to_owned(),
                    file_format: IcebergFileFormat::Parquet,
                    record_count: 10,
                    file_size_in_bytes: 100,
                    sequence_number: 1,
                    equality_ids: Vec::new(),
                    partition: part,
                    lower_bounds: BTreeMap::new(),
                    upper_bounds: BTreeMap::new(),
                    value_counts: BTreeMap::new(),
                    null_value_counts: BTreeMap::new(),
                },
            ),
            (
                1,
                DataFileEntry {
                    content: DataFileContent::EqualityDeletes,
                    file_path: "file:///wh/eq.parquet".to_owned(),
                    file_format: IcebergFileFormat::Parquet,
                    record_count: 2,
                    file_size_in_bytes: 40,
                    sequence_number: 3,
                    equality_ids: vec![1, 2],
                    partition: BTreeMap::new(),
                    lower_bounds: BTreeMap::new(),
                    upper_bounds: BTreeMap::new(),
                    value_counts: BTreeMap::new(),
                    null_value_counts: BTreeMap::new(),
                },
            ),
        ];
        ctx.register_table("f", files_table(&files).unwrap())
            .unwrap();
        let batches = ctx
            .sql("SELECT * FROM f")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let b = &batches[0];
        assert_eq!(b.num_rows(), 2);
        let content = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!((content.value(0), content.value(1)), (0, 2));
        let fmt = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((fmt.value(0), fmt.value(1)), ("PARQUET", "PARQUET"));
        let spec = b.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!((spec.value(0), spec.value(1)), (0, 1));
        let part_col = b.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(part_col.value(0), r#"{"a":"1","z":"2"}"#);
        assert_eq!(part_col.value(1), "{}");
        let eq_col = b.column(8).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(eq_col.is_null(0));
        assert_eq!(eq_col.value(1), "[1,2]");
    }
}
