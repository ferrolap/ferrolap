//! M9-5B：外部表快照与引用元数据浏览（`<table>$snapshots` / `<table>$refs`）。
//!
//! 只读当前 metadata.json，构造内存表；不读取 manifest list、manifest 或数据文件。

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use ferrolap_common::{Error, Result};

use super::meta::IcebergTableMetadata;

/// 本批支持的元数据表种类（其他元数据表暂缓）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetadataTableKind {
    /// `<table>$snapshots`
    Snapshots,
    /// `<table>$refs`
    Refs,
}

impl MetadataTableKind {
    /// 元数据表后缀（不含 `$`），用于错误信息。
    pub fn suffix(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::Refs => "refs",
        }
    }
}

/// 拆分表名末尾的元数据表后缀。后缀大小写不敏感（`$SNAPSHOTS`、`$Refs` 等）。
///
/// 返回 `(基础表名, 种类)`。没有可识别后缀、或 `$` 之前没有表名时返回 `None`，
/// 调用方按普通表名处理。`$files`、`$history` 等其他后缀不识别。
pub fn split_metadata_table_suffix(table: &str) -> Option<(&str, MetadataTableKind)> {
    let (base, suffix) = table.rsplit_once('$')?;
    if base.is_empty() {
        return None;
    }
    if suffix.eq_ignore_ascii_case("snapshots") {
        Some((base, MetadataTableKind::Snapshots))
    } else if suffix.eq_ignore_ascii_case("refs") {
        Some((base, MetadataTableKind::Refs))
    } else {
        None
    }
}

/// `$snapshots` 的 `committed_at` 类型：带 UTC 时区的微秒时间戳，
/// 与 Iceberg `timestamptz` 的 Arrow 映射一致。
fn committed_at_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// 把快照 summary 渲染为按键排序的 JSON 对象文本。
fn summary_text(summary: &BTreeMap<String, String>) -> String {
    // serde_json::Map 默认按键排序，BTreeMap 本身也按键有序。
    let map: serde_json::Map<String, serde_json::Value> = summary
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
        Field::new("committed_at", committed_at_type(), true),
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
        summaries.push(Some(summary_text(&snapshot.summary)));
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

/// 按种类构造元数据表。
pub fn metadata_table(
    kind: MetadataTableKind,
    table_label: &str,
    metadata: &IcebergTableMetadata,
) -> Result<Arc<dyn TableProvider>> {
    match kind {
        MetadataTableKind::Snapshots => snapshots_table(table_label, metadata),
        MetadataTableKind::Refs => refs_table(metadata),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::meta::parse_metadata_json;
    use datafusion::arrow::array::Array;
    use ferrolap_common::ErrorKind;

    #[test]
    fn split_suffix_is_case_insensitive_and_limited_to_snapshots_and_refs() {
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
        assert_eq!(split_metadata_table_suffix("t$files"), None);
        assert_eq!(split_metadata_table_suffix("t$history"), None);
        assert_eq!(split_metadata_table_suffix("t"), None);
        assert_eq!(split_metadata_table_suffix("$snapshots"), None);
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
            "{\"a\":\"2\",\"operation\":\"append\",\"z\":\"1\"}",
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
}
