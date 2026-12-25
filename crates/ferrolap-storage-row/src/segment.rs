//! `RowSegmentV0`：按主键有序的不可变行存段（路径 `data/<uuidv7>.row`）。
//!
//! 布局（小端，存储设计 §6.7.2）：
//! - 文件头：魔数 `FLRS`、`format_version = 0`、标志、codec、Arrow IPC schema、行数、页数
//! - 页：每页一条 Arrow IPC `RecordBatch`（长度前缀）
//! - 文件尾：页目录（`first_key` / `last_key` / offset / size / nrows）+ CRC32 + 目录长度 + 魔数

use std::io::Cursor;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use ferrolap_common::{Error, Result};

use crate::crc32::crc32;

/// 行存段魔数。
pub const ROW_SEGMENT_MAGIC: &[u8; 4] = b"FLRS";
/// 格式版本。
pub const ROW_SEGMENT_VERSION: u32 = 0;
/// 初始页行数（待基准验证，不作性能承诺）。
pub const DEFAULT_PAGE_ROWS: usize = 8192;

/// 页目录条目。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageEntry {
    /// 页内最小主键（memcomparable）。
    pub first_key: Vec<u8>,
    /// 页内最大主键。
    pub last_key: Vec<u8>,
    /// 相对文件起点的页偏移（指向长度前缀）。
    pub offset: u64,
    /// 页字节数（含 4 字节长度前缀）。
    pub size: u32,
    /// 页内行数。
    pub nrows: u32,
}

/// 解码后的行存段。
#[derive(Clone, Debug)]
pub struct RowSegment {
    /// 表 schema（含 field id 元数据）。
    pub schema: SchemaRef,
    /// 总行数。
    pub row_count: u64,
    /// 页目录。
    pub pages: Vec<PageEntry>,
    /// 原始文件字节（供按页切片）。
    pub bytes: Arc<[u8]>,
}

impl RowSegment {
    /// 读取指定页为 `RecordBatch`。
    pub fn read_page(&self, index: usize) -> Result<RecordBatch> {
        let page = self
            .pages
            .get(index)
            .ok_or_else(|| Error::internal(format!("页下标越界: {index}")))?;
        let start = page.offset as usize;
        let end = start
            .checked_add(page.size as usize)
            .ok_or_else(|| Error::internal("页范围溢出"))?;
        if end > self.bytes.len() {
            return Err(Error::internal("页超出文件范围"));
        }
        decode_page_batch(&self.bytes[start..end])
    }

    /// 按顺序读取全部页。
    pub fn read_all_pages(&self) -> Result<Vec<RecordBatch>> {
        (0..self.pages.len())
            .map(|index| self.read_page(index))
            .collect()
    }
}

/// 将已按主键排序的批次编码为 `RowSegmentV0` 字节。
pub fn encode_row_segment(
    schema: &SchemaRef,
    sorted_batches: &[RecordBatch],
    page_rows: usize,
    page_keys: &[(Vec<u8>, Vec<u8>)],
) -> Result<Vec<u8>> {
    if page_rows == 0 {
        return Err(Error::invalid_argument("page_rows 必须大于 0"));
    }
    let mut pages_batches: Vec<RecordBatch> = Vec::new();
    for batch in sorted_batches {
        if batch.num_rows() == 0 {
            continue;
        }
        if batch.schema().fields() != schema.fields() {
            return Err(Error::invalid_argument("批次 schema 与段 schema 不一致"));
        }
        let mut offset = 0;
        while offset < batch.num_rows() {
            let end = (offset + page_rows).min(batch.num_rows());
            pages_batches.push(batch.slice(offset, end - offset));
            offset = end;
        }
    }
    if pages_batches.len() != page_keys.len() {
        return Err(Error::internal(format!(
            "页数与主键范围数不一致: {} vs {}",
            pages_batches.len(),
            page_keys.len()
        )));
    }

    let schema_bytes = encode_schema_ipc(schema)?;
    let row_count: u64 = pages_batches
        .iter()
        .map(|batch| batch.num_rows() as u64)
        .sum();

    let mut body = Vec::new();
    body.extend_from_slice(ROW_SEGMENT_MAGIC);
    body.extend_from_slice(&ROW_SEGMENT_VERSION.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes()); // flags
    body.push(0u8); // codec = none
    body.extend_from_slice(&(schema_bytes.len() as u32).to_le_bytes());
    body.extend_from_slice(&schema_bytes);
    body.extend_from_slice(&row_count.to_le_bytes());
    body.extend_from_slice(&(pages_batches.len() as u32).to_le_bytes());

    let mut directory: Vec<PageEntry> = Vec::with_capacity(pages_batches.len());
    for (batch, (first_key, last_key)) in pages_batches.iter().zip(page_keys.iter()) {
        let page_bytes = encode_page_batch(batch)?;
        let offset = body.len() as u64;
        let size = (page_bytes.len() + 4) as u32;
        body.extend_from_slice(&(page_bytes.len() as u32).to_le_bytes());
        body.extend_from_slice(&page_bytes);
        directory.push(PageEntry {
            first_key: first_key.clone(),
            last_key: last_key.clone(),
            offset,
            size,
            nrows: batch.num_rows() as u32,
        });
    }

    let mut dir_bytes = Vec::new();
    for page in &directory {
        write_bytes(&mut dir_bytes, &page.first_key);
        write_bytes(&mut dir_bytes, &page.last_key);
        dir_bytes.extend_from_slice(&page.offset.to_le_bytes());
        dir_bytes.extend_from_slice(&page.size.to_le_bytes());
        dir_bytes.extend_from_slice(&page.nrows.to_le_bytes());
    }

    let mut out = body;
    out.extend_from_slice(&dir_bytes);
    let checksum = crc32(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&(dir_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(ROW_SEGMENT_MAGIC);
    Ok(out)
}

/// 解码 `RowSegmentV0`；文件尾损坏或校验失败返回 `Internal`。
pub fn decode_row_segment(bytes: &[u8]) -> Result<RowSegment> {
    if bytes.len() < 16 {
        return Err(Error::internal("RowSegment 过短"));
    }
    if &bytes[bytes.len() - 4..] != ROW_SEGMENT_MAGIC {
        return Err(Error::internal("RowSegment 尾魔数不匹配"));
    }
    let dir_len =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
    let checksum_stored =
        u32::from_le_bytes(bytes[bytes.len() - 12..bytes.len() - 8].try_into().unwrap());
    let dir_start = bytes
        .len()
        .checked_sub(12 + dir_len)
        .ok_or_else(|| Error::internal("RowSegment 目录范围无效"))?;
    let checksum = crc32(&bytes[..bytes.len() - 12]);
    if checksum != checksum_stored {
        return Err(Error::internal("RowSegment 校验和失败"));
    }

    let mut offset = 0;
    expect_magic(bytes, &mut offset, ROW_SEGMENT_MAGIC)?;
    let version = read_u32(bytes, &mut offset)?;
    if version != ROW_SEGMENT_VERSION {
        return Err(Error::internal(format!(
            "不支持的 RowSegment 版本: {version}"
        )));
    }
    let _flags = read_u32(bytes, &mut offset)?;
    let codec = read_u8(bytes, &mut offset)?;
    if codec != 0 {
        return Err(Error::internal(format!(
            "不支持的 RowSegment codec: {codec}"
        )));
    }
    let schema_len = read_u32(bytes, &mut offset)? as usize;
    let schema_bytes = read_slice(bytes, &mut offset, schema_len)?;
    let schema = decode_schema_ipc(schema_bytes)?;
    let row_count = read_u64(bytes, &mut offset)?;
    let page_count = read_u32(bytes, &mut offset)? as usize;

    // 跳过页载荷；目录给出精确偏移。
    let _ = offset;
    let pages = decode_page_directory(&bytes[dir_start..dir_start + dir_len], page_count)?;
    if pages.len() != page_count {
        return Err(Error::internal("页目录条目数与页数不一致"));
    }
    let summed: u64 = pages.iter().map(|page| u64::from(page.nrows)).sum();
    if summed != row_count {
        return Err(Error::internal("页行数之和与文件头 row_count 不一致"));
    }

    Ok(RowSegment {
        schema,
        row_count,
        pages,
        bytes: Arc::from(bytes.to_vec().into_boxed_slice()),
    })
}

fn decode_page_directory(dir: &[u8], expected: usize) -> Result<Vec<PageEntry>> {
    let mut offset = 0;
    let mut pages = Vec::with_capacity(expected);
    while offset < dir.len() {
        let first_key = read_bytes(dir, &mut offset)?;
        let last_key = read_bytes(dir, &mut offset)?;
        let page_offset = read_u64(dir, &mut offset)?;
        let size = read_u32(dir, &mut offset)?;
        let nrows = read_u32(dir, &mut offset)?;
        pages.push(PageEntry {
            first_key,
            last_key,
            offset: page_offset,
            size,
            nrows,
        });
    }
    if pages.len() != expected {
        return Err(Error::internal(format!(
            "页目录解析到 {} 条，期望 {expected}",
            pages.len()
        )));
    }
    Ok(pages)
}

fn encode_schema_ipc(schema: &SchemaRef) -> Result<Vec<u8>> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let options = IpcWriteOptions::default();
        let mut writer = StreamWriter::try_new_with_options(&mut cursor, schema, options)
            .map_err(|err| Error::internal(format!("编码 schema: {err}")))?;
        writer
            .finish()
            .map_err(|err| Error::internal(format!("结束 schema 流: {err}")))?;
    }
    Ok(cursor.into_inner())
}

fn decode_schema_ipc(bytes: &[u8]) -> Result<SchemaRef> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|err| Error::internal(format!("解码 schema: {err}")))?;
    Ok(reader.schema())
}

fn encode_page_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let options = IpcWriteOptions::default();
        let mut writer =
            StreamWriter::try_new_with_options(&mut cursor, batch.schema_ref(), options)
                .map_err(|err| Error::internal(format!("编码页: {err}")))?;
        writer
            .write(batch)
            .map_err(|err| Error::internal(format!("写页批次: {err}")))?;
        writer
            .finish()
            .map_err(|err| Error::internal(format!("结束页流: {err}")))?;
    }
    Ok(cursor.into_inner())
}

fn decode_page_batch(page: &[u8]) -> Result<RecordBatch> {
    if page.len() < 4 {
        return Err(Error::internal("页过短"));
    }
    let len = u32::from_le_bytes(page[..4].try_into().unwrap()) as usize;
    if page.len() != len + 4 {
        return Err(Error::internal("页长度前缀不匹配"));
    }
    let mut reader = StreamReader::try_new(Cursor::new(&page[4..]), None)
        .map_err(|err| Error::internal(format!("解码页: {err}")))?;
    let batch = reader
        .next()
        .transpose()
        .map_err(|err| Error::internal(format!("读取页批次: {err}")))?
        .ok_or_else(|| Error::internal("页内无 RecordBatch"))?;
    if reader.next().is_some() {
        return Err(Error::internal("页内存在多余 RecordBatch"));
    }
    Ok(batch)
}

fn write_bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value);
}

fn expect_magic(bytes: &[u8], offset: &mut usize, magic: &[u8; 4]) -> Result<()> {
    let got = read_slice(bytes, offset, 4)?;
    if got != magic {
        return Err(Error::internal("RowSegment 头魔数不匹配"));
    }
    Ok(())
}

fn read_u8(bytes: &[u8], offset: &mut usize) -> Result<u8> {
    let slice = read_slice(bytes, offset, 1)?;
    Ok(slice[0])
}

fn read_u32(bytes: &[u8], offset: &mut usize) -> Result<u32> {
    let slice = read_slice(bytes, offset, 4)?;
    Ok(u32::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], offset: &mut usize) -> Result<u64> {
    let slice = read_slice(bytes, offset, 8)?;
    Ok(u64::from_le_bytes(slice.try_into().unwrap()))
}

fn read_bytes(bytes: &[u8], offset: &mut usize) -> Result<Vec<u8>> {
    let len = read_u32(bytes, offset)? as usize;
    Ok(read_slice(bytes, offset, len)?.to_vec())
}

fn read_slice<'a>(bytes: &'a [u8], offset: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = offset
        .checked_add(len)
        .ok_or_else(|| Error::internal("读取偏移溢出"))?;
    if end > bytes.len() {
        return Err(Error::internal("读取超出文件末尾"));
    }
    let slice = &bytes[*offset..end];
    *offset = end;
    Ok(slice)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::keys::FIELD_ID_META_KEY;

    fn schema() -> SchemaRef {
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

    #[test]
    fn roundtrip_and_corrupt_checksum() {
        let schema = schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();
        let keys = vec![(b"a".to_vec(), b"c".to_vec())];
        let encoded =
            encode_row_segment(&schema, std::slice::from_ref(&batch), 8192, &keys).unwrap();
        let decoded = decode_row_segment(&encoded).unwrap();
        assert_eq!(decoded.row_count, 3);
        assert_eq!(decoded.pages.len(), 1);
        let got = decoded.read_page(0).unwrap();
        assert_eq!(got, batch);

        let mut bad = encoded.clone();
        let last = bad.len() - 12;
        bad[last - 1] ^= 0xFF;
        let err = decode_row_segment(&bad).unwrap_err();
        assert!(
            err.to_string().contains("校验和")
                || err.to_string().contains("checksum")
                || err.to_string().contains("校验")
        );
    }
}
