//! Parquet v0 `SegmentWriter` (storage design §6.2 parameter table).

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, Result};

use crate::ColumnarWriteOptions;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{KeyValue, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder};
use parquet::schema::types::ColumnPath;

/// Footer key naming the segment encoding.
pub const SEGMENT_FORMAT_KEY: &str = "ferrolap.segment.format";
/// Footer value for Parquet v0 segments.
pub const SEGMENT_FORMAT_PARQUET_V0: &str = "parquet-v0";
/// Footer key holding the table schema version.
pub const SCHEMA_VERSION_KEY: &str = "ferrolap.schema.version";
/// Footer key holding the table ID.
pub const TABLE_ID_KEY: &str = "ferrolap.table.id";

/// 记录本段实际使用的写入参数的 footer 键。
pub const WRITE_BUFFER_SIZE_KEY: &str = "ferrolap.write.buffer_size";
/// 写入时实际使用的 `max_files_per_table`。
pub const WRITE_MAX_FILES_KEY: &str = "ferrolap.write.max_files_per_table";
/// 写入时实际使用的行组行数上限。
pub const WRITE_ROW_GROUP_ROWS_KEY: &str = "ferrolap.write.row_group_rows";
/// 写入时实际使用的数据页行数上限。
pub const WRITE_DATA_PAGE_ROWS_KEY: &str = "ferrolap.write.data_page_rows";
/// 写入时实际使用的列索引截断长度。
pub const WRITE_COLUMN_INDEX_TRUNCATE_KEY: &str = "ferrolap.write.column_index_truncate";
/// 写入时实际使用的压缩算法（`zstd:<level>`）。
pub const WRITE_COMPRESSION_KEY: &str = "ferrolap.write.compression";

/// 得到与 writer 实际使用值一致的参数。非法 ZSTD 级别回退为 3。
fn effective_options(options: &ColumnarWriteOptions) -> ColumnarWriteOptions {
    let mut options = *options;
    options.zstd_level = ZstdLevel::try_new(options.zstd_level)
        .map(|level| level.compression_level())
        .unwrap_or(3);
    options
}

/// 由 [`ColumnarWriteOptions`] 得到与表无关的 Parquet v0 写入属性。
pub(crate) fn base_properties(options: &ColumnarWriteOptions) -> WriterPropertiesBuilder {
    let options = effective_options(options);
    let level = ZstdLevel::try_new(options.zstd_level).expect("resolved ZSTD level is valid");
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_max_row_group_row_count(Some(options.max_row_group_rows))
        .set_data_page_row_count_limit(options.data_page_rows)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_index_truncate_length(Some(options.column_index_truncate))
        .set_dictionary_enabled(false)
}

/// Arrow schema of a segment: the table schema with each field's
/// `PARQUET_FIELD_ID_META_KEY` set to its `ColumnId`.
pub(crate) fn segment_schema(table: &TableMeta) -> SchemaRef {
    let fields = table
        .columns
        .iter()
        .map(|column| {
            Field::new(column.name.clone(), column.arrow_type(), column.nullable).with_metadata(
                HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_owned(),
                    column.id.0.to_string(),
                )]),
            )
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// Positions of the sort-key (DUPLICATE KEY) columns in schema order.
pub(crate) fn sort_positions(table: &TableMeta) -> Result<Vec<usize>> {
    table
        .clustering_key
        .iter()
        .map(|id| {
            table
                .columns
                .iter()
                .position(|column| column.id == *id)
                .ok_or_else(|| {
                    Error::internal(format!("sort-key column {} is not in the table", id.0))
                })
        })
        .collect()
}

fn write_option_entries(options: &ColumnarWriteOptions) -> Vec<KeyValue> {
    vec![
        KeyValue::new(
            WRITE_BUFFER_SIZE_KEY.to_owned(),
            options.write_buffer_size.to_string(),
        ),
        KeyValue::new(
            WRITE_MAX_FILES_KEY.to_owned(),
            options.max_files_per_table.to_string(),
        ),
        KeyValue::new(
            WRITE_ROW_GROUP_ROWS_KEY.to_owned(),
            options.max_row_group_rows.to_string(),
        ),
        KeyValue::new(
            WRITE_DATA_PAGE_ROWS_KEY.to_owned(),
            options.data_page_rows.to_string(),
        ),
        KeyValue::new(
            WRITE_COLUMN_INDEX_TRUNCATE_KEY.to_owned(),
            options.column_index_truncate.to_string(),
        ),
        KeyValue::new(
            WRITE_COMPRESSION_KEY.to_owned(),
            format!("zstd:{}", options.zstd_level),
        ),
    ]
}

fn footer_value<'a>(entries: &'a [KeyValue], key: &str) -> Option<&'a str> {
    entries
        .iter()
        .find(|entry| entry.key == key)
        .and_then(|entry| entry.value.as_deref())
}

/// 从段 footer 解析写入参数。缺少任一 `ferrolap.write.*` 键时返回 `None`。
pub(crate) fn options_from_footer(entries: &[KeyValue]) -> Option<ColumnarWriteOptions> {
    let write_buffer_size = footer_value(entries, WRITE_BUFFER_SIZE_KEY)?.parse().ok()?;
    let max_files_per_table = footer_value(entries, WRITE_MAX_FILES_KEY)?.parse().ok()?;
    let max_row_group_rows = footer_value(entries, WRITE_ROW_GROUP_ROWS_KEY)?
        .parse()
        .ok()?;
    let data_page_rows = footer_value(entries, WRITE_DATA_PAGE_ROWS_KEY)?
        .parse()
        .ok()?;
    let column_index_truncate = footer_value(entries, WRITE_COLUMN_INDEX_TRUNCATE_KEY)?
        .parse()
        .ok()?;
    let compression = footer_value(entries, WRITE_COMPRESSION_KEY)?;
    let zstd_level = compression.strip_prefix("zstd:")?.parse().ok()?;
    Some(ColumnarWriteOptions {
        write_buffer_size,
        max_files_per_table,
        max_row_group_rows,
        data_page_rows,
        column_index_truncate,
        zstd_level,
    })
}

/// Writer properties for one table's segments.
pub(crate) fn table_properties(
    table: &TableMeta,
    sort: &[usize],
    options: &ColumnarWriteOptions,
) -> WriterProperties {
    let mut metadata = vec![
        KeyValue::new(
            SEGMENT_FORMAT_KEY.to_owned(),
            SEGMENT_FORMAT_PARQUET_V0.to_owned(),
        ),
        KeyValue::new(
            SCHEMA_VERSION_KEY.to_owned(),
            table.schema_version.to_string(),
        ),
        KeyValue::new(TABLE_ID_KEY.to_owned(), table.id.0.to_string()),
    ];
    let options = effective_options(options);
    metadata.extend(write_option_entries(&options));
    let mut builder = base_properties(&options).set_key_value_metadata(Some(metadata));
    for column in &table.columns {
        if column.arrow_type() == DataType::Utf8 {
            builder =
                builder.set_column_dictionary_enabled(ColumnPath::from(column.name.as_str()), true);
        }
    }
    // `bloom_filter_columns` is not in `TableMeta` yet: default to the first
    // sort-key column (§8.4).
    if let Some(&first) = sort.first() {
        builder = builder.set_column_bloom_filter_enabled(
            ColumnPath::from(table.columns[first].name.as_str()),
            true,
        );
    }
    if !sort.is_empty() {
        builder = builder.set_sorting_columns(Some(
            sort.iter()
                .map(|&index| SortingColumn {
                    column_idx: index as i32,
                    descending: false,
                    nulls_first: true,
                })
                .collect(),
        ));
    }
    builder.build()
}

/// One encoded segment.
pub(crate) struct EncodedSegment {
    pub bytes: Vec<u8>,
    pub footer_size: u32,
    /// Uncompressed bytes per leaf column, in schema order.
    pub uncompressed: Vec<u64>,
}

/// Rows handed to the Parquet writer per call, so that encoder memory can be
/// reported while a row group is being built.
const ENCODE_CHUNK_ROWS: usize = 64 * 1024;

/// Encode an already-sorted batch as one Parquet segment.
///
/// `track` receives the encoder's current memory (in-progress row group plus
/// encoded bytes so far) after each chunk; the final value is the full
/// encoded size.
pub(crate) fn encode_segment(
    schema: &SchemaRef,
    props: &WriterProperties,
    batch: &RecordBatch,
    mut track: impl FnMut(u64),
) -> Result<EncodedSegment> {
    let batch = RecordBatch::try_new(Arc::clone(schema), batch.columns().to_vec())
        .map_err(|err| Error::internal(format!("segment batch: {err}")))?;
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, Arc::clone(schema), Some(props.clone()))
        .map_err(parquet_error)?;
    let mut offset = 0;
    while offset < batch.num_rows() {
        let len = ENCODE_CHUNK_ROWS.min(batch.num_rows() - offset);
        writer
            .write(&batch.slice(offset, len))
            .map_err(parquet_error)?;
        offset += len;
        track((writer.memory_size() + writer.bytes_written()) as u64);
    }
    let metadata = writer.close().map_err(parquet_error)?;
    track(buffer.len() as u64);
    let mut uncompressed = vec![0u64; schema.fields().len()];
    for row_group in metadata.row_groups() {
        for (index, column) in row_group.columns().iter().enumerate() {
            if let Some(slot) = uncompressed.get_mut(index) {
                *slot = slot.saturating_add(column.uncompressed_size().max(0) as u64);
            }
        }
    }
    if buffer.len() < 8 {
        return Err(Error::internal("wrote an undersized Parquet segment"));
    }
    let metadata_len = u32::from_le_bytes(
        buffer[buffer.len() - 8..buffer.len() - 4]
            .try_into()
            .map_err(|_| Error::internal("Parquet footer length is unreadable"))?,
    );
    Ok(EncodedSegment {
        bytes: buffer,
        footer_size: metadata_len.saturating_add(8),
        uncompressed,
    })
}

pub(crate) fn parquet_error(err: parquet::errors::ParquetError) -> Error {
    Error::internal(format!("Parquet segment: {err}"))
}
