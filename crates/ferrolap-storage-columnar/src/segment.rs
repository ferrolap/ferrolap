//! Parquet v0 `SegmentWriter` (storage design §6.2 parameter table).

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, Result};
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

/// Row-group row limit ("1M rows").
pub(crate) const MAX_ROW_GROUP_ROWS: usize = 1024 * 1024;
/// Data-page row limit (about one ClickHouse granule).
pub(crate) const DATA_PAGE_ROWS: usize = 8192;
/// Column-index truncation length.
pub(crate) const COLUMN_INDEX_TRUNCATE: usize = 64;

/// Table-independent Parquet v0 settings: ZSTD(3), 1M-row row groups,
/// 8192-row pages, page-level statistics, and 64-byte column-index truncation.
pub(crate) fn base_properties() -> WriterPropertiesBuilder {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).expect("ZSTD level 3 is valid"),
        ))
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
        .set_data_page_row_count_limit(DATA_PAGE_ROWS)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_column_index_truncate_length(Some(COLUMN_INDEX_TRUNCATE))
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

/// Writer properties for one table's segments.
pub(crate) fn table_properties(table: &TableMeta, sort: &[usize]) -> WriterProperties {
    let mut builder = base_properties().set_key_value_metadata(Some(vec![
        KeyValue::new(
            SEGMENT_FORMAT_KEY.to_owned(),
            SEGMENT_FORMAT_PARQUET_V0.to_owned(),
        ),
        KeyValue::new(
            SCHEMA_VERSION_KEY.to_owned(),
            table.schema_version.to_string(),
        ),
        KeyValue::new(TABLE_ID_KEY.to_owned(), table.id.0.to_string()),
    ]));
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
