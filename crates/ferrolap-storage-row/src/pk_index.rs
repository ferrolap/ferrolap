//! `PkIndexV0`：不可变主键索引（路径 `data/<uuidv7>.pkidx`）。
//!
//! 布局（小端，存储设计 §6.7.3）：
//! - 文件头：魔数 `FLPK`、`format_version = 0`、标志、主键列 field id、条目数、块压缩标志、校验算法
//! - 数据块：块内按 memcomparable 主键有序；记录为
//!   `(key, flags, row_segment_file_id, page, row, added_in_version)`
//! - 文件尾：块目录 + CRC32 + 目录长度 + 魔数
//!
//! 查找顺序：较新的 delta → 更早的 delta → base；同一键以较新版本为准，墓碑隐藏行。

use std::collections::BTreeMap;

use ferrolap_common::{ColumnId, Error, Result, Version};
use uuid::Uuid;

use crate::crc32::crc32;

/// 主键索引魔数。
pub const PK_INDEX_MAGIC: &[u8; 4] = b"FLPK";
/// 格式版本。
pub const PK_INDEX_VERSION: u32 = 0;
/// 存活行。
pub const FLAG_LIVE: u8 = 1;
/// 墓碑（无有效行定位）。
pub const FLAG_TOMBSTONE: u8 = 2;
/// 未压缩块的目标大小（字节，初始值）。
pub const TARGET_BLOCK_BYTES: usize = 8 * 1024;

/// 单条索引记录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PkIndexEntry {
    /// memcomparable 主键。
    pub key: Vec<u8>,
    /// `FLAG_LIVE` 或 `FLAG_TOMBSTONE`。
    pub flags: u8,
    /// 行所在 `RowSegment` 的文件 ID（墓碑可为零 UUID）。
    pub file_id: Uuid,
    /// 段内页号。
    pub page: u32,
    /// 页内行号。
    pub row: u32,
    /// 写入时的表版本。
    pub added_in_version: Version,
}

impl PkIndexEntry {
    /// 是否为存活行。
    pub fn is_live(&self) -> bool {
        self.flags == FLAG_LIVE
    }

    /// 是否为墓碑。
    pub fn is_tombstone(&self) -> bool {
        self.flags == FLAG_TOMBSTONE
    }

    /// 构造存活条目。
    pub fn live(
        key: Vec<u8>,
        file_id: Uuid,
        page: u32,
        row: u32,
        added_in_version: Version,
    ) -> Self {
        Self {
            key,
            flags: FLAG_LIVE,
            file_id,
            page,
            row,
            added_in_version,
        }
    }

    /// 构造墓碑。
    pub fn tombstone(key: Vec<u8>, added_in_version: Version) -> Self {
        Self {
            key,
            flags: FLAG_TOMBSTONE,
            file_id: Uuid::nil(),
            page: 0,
            row: 0,
            added_in_version,
        }
    }
}

/// 解码后的索引文件。
#[derive(Clone, Debug)]
pub struct PkIndex {
    /// 主键列 field id。
    pub pk_field_ids: Vec<ColumnId>,
    /// 有序条目（块已展平）。
    pub entries: Vec<PkIndexEntry>,
}

/// 将条目编码为 `PkIndexV0`（调用方保证 `entries` 已按 key 有序）。
pub fn encode_pk_index(pk_field_ids: &[ColumnId], entries: &[PkIndexEntry]) -> Result<Vec<u8>> {
    for window in entries.windows(2) {
        if window[0].key > window[1].key {
            return Err(Error::internal("PkIndex 条目必须按主键有序"));
        }
    }

    let mut body = Vec::new();
    body.extend_from_slice(PK_INDEX_MAGIC);
    body.extend_from_slice(&PK_INDEX_VERSION.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes()); // flags
    body.extend_from_slice(&(pk_field_ids.len() as u32).to_le_bytes());
    for id in pk_field_ids {
        body.extend_from_slice(&id.0.to_le_bytes());
    }
    body.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    body.push(0u8); // block compression = none
    body.push(0u8); // checksum alg = crc32

    let blocks = split_blocks(entries);
    body.extend_from_slice(&(blocks.len() as u32).to_le_bytes());

    let mut directory = Vec::new();
    for block in &blocks {
        let offset = body.len() as u64;
        let mut block_bytes = Vec::new();
        for entry in block {
            write_entry(&mut block_bytes, entry);
        }
        let size = block_bytes.len() as u32;
        body.extend_from_slice(&block_bytes);
        let first = block.first().map(|e| e.key.clone()).unwrap_or_default();
        let last = block.last().map(|e| e.key.clone()).unwrap_or_default();
        write_bytes(&mut directory, &first);
        write_bytes(&mut directory, &last);
        directory.extend_from_slice(&offset.to_le_bytes());
        directory.extend_from_slice(&size.to_le_bytes());
        directory.extend_from_slice(&(block.len() as u32).to_le_bytes());
    }

    let mut out = body;
    out.extend_from_slice(&directory);
    let checksum = crc32(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&(directory.len() as u32).to_le_bytes());
    out.extend_from_slice(PK_INDEX_MAGIC);
    Ok(out)
}

/// 解码 `PkIndexV0`。
pub fn decode_pk_index(bytes: &[u8]) -> Result<PkIndex> {
    if bytes.len() < 16 {
        return Err(Error::internal("PkIndex 过短"));
    }
    if &bytes[bytes.len() - 4..] != PK_INDEX_MAGIC {
        return Err(Error::internal("PkIndex 尾魔数不匹配"));
    }
    let dir_len =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
    let checksum_stored =
        u32::from_le_bytes(bytes[bytes.len() - 12..bytes.len() - 8].try_into().unwrap());
    let dir_start = bytes
        .len()
        .checked_sub(12 + dir_len)
        .ok_or_else(|| Error::internal("PkIndex 目录范围无效"))?;
    if crc32(&bytes[..bytes.len() - 12]) != checksum_stored {
        return Err(Error::internal("PkIndex 校验和失败"));
    }

    let mut offset = 0;
    expect_magic(bytes, &mut offset, PK_INDEX_MAGIC)?;
    let version = read_u32(bytes, &mut offset)?;
    if version != PK_INDEX_VERSION {
        return Err(Error::internal(format!("不支持的 PkIndex 版本: {version}")));
    }
    let _flags = read_u32(bytes, &mut offset)?;
    let n_pk = read_u32(bytes, &mut offset)? as usize;
    let mut pk_field_ids = Vec::with_capacity(n_pk);
    for _ in 0..n_pk {
        pk_field_ids.push(ColumnId(read_u64(bytes, &mut offset)?));
    }
    let entry_count = read_u64(bytes, &mut offset)? as usize;
    let _compression = read_u8(bytes, &mut offset)?;
    let checksum_alg = read_u8(bytes, &mut offset)?;
    if checksum_alg != 0 {
        return Err(Error::internal(format!(
            "不支持的 PkIndex 校验算法: {checksum_alg}"
        )));
    }
    let block_count = read_u32(bytes, &mut offset)? as usize;

    let blocks = decode_block_directory(&bytes[dir_start..dir_start + dir_len], block_count)?;
    let mut entries = Vec::with_capacity(entry_count);
    for block in &blocks {
        let start = block.offset as usize;
        let end = start
            .checked_add(block.size as usize)
            .ok_or_else(|| Error::internal("块范围溢出"))?;
        if end > dir_start {
            return Err(Error::internal("块超出数据区"));
        }
        let mut pos = start;
        while pos < end {
            entries.push(read_entry(bytes, &mut pos)?);
        }
        if entries.len() > entry_count {
            return Err(Error::internal("块内条目数超过文件头声明"));
        }
    }
    if entries.len() != entry_count {
        return Err(Error::internal(format!(
            "PkIndex 条目数不一致: 读到 {} 声明 {entry_count}",
            entries.len()
        )));
    }

    Ok(PkIndex {
        pk_field_ids,
        entries,
    })
}

/// 合并多个索引文件（按 Manifest 顺序：先旧后新）。同一键保留最后一次出现。
pub fn merge_indexes(indexes: &[PkIndex]) -> BTreeMap<Vec<u8>, PkIndexEntry> {
    let mut map = BTreeMap::new();
    for index in indexes {
        for entry in &index.entries {
            map.insert(entry.key.clone(), entry.clone());
        }
    }
    map
}

/// 在有序条目中二分查找。
#[allow(dead_code)]
pub fn lookup_entry<'a>(entries: &'a [PkIndexEntry], key: &[u8]) -> Option<&'a PkIndexEntry> {
    entries
        .binary_search_by(|entry| entry.key.as_slice().cmp(key))
        .ok()
        .map(|index| &entries[index])
}

#[derive(Clone, Debug)]
struct BlockMeta {
    offset: u64,
    size: u32,
}

fn split_blocks(entries: &[PkIndexEntry]) -> Vec<Vec<PkIndexEntry>> {
    if entries.is_empty() {
        return vec![Vec::new()];
    }
    let mut blocks = Vec::new();
    let mut current = Vec::new();
    let mut size = 0usize;
    for entry in entries {
        let entry_size = 4 + entry.key.len() + 1 + 16 + 4 + 4 + 8;
        if !current.is_empty() && size + entry_size > TARGET_BLOCK_BYTES {
            blocks.push(std::mem::take(&mut current));
            size = 0;
        }
        size += entry_size;
        current.push(entry.clone());
    }
    if !current.is_empty() || blocks.is_empty() {
        blocks.push(current);
    }
    blocks
}

fn decode_block_directory(dir: &[u8], expected: usize) -> Result<Vec<BlockMeta>> {
    let mut offset = 0;
    let mut blocks = Vec::with_capacity(expected);
    while offset < dir.len() {
        let _first = read_bytes(dir, &mut offset)?;
        let _last = read_bytes(dir, &mut offset)?;
        let block_offset = read_u64(dir, &mut offset)?;
        let size = read_u32(dir, &mut offset)?;
        let _count = read_u32(dir, &mut offset)?;
        blocks.push(BlockMeta {
            offset: block_offset,
            size,
        });
    }
    if blocks.len() != expected {
        return Err(Error::internal(format!(
            "块目录条目数不一致: {} vs {expected}",
            blocks.len()
        )));
    }
    Ok(blocks)
}

fn write_entry(out: &mut Vec<u8>, entry: &PkIndexEntry) {
    write_bytes(out, &entry.key);
    out.push(entry.flags);
    out.extend_from_slice(entry.file_id.as_bytes());
    out.extend_from_slice(&entry.page.to_le_bytes());
    out.extend_from_slice(&entry.row.to_le_bytes());
    out.extend_from_slice(&entry.added_in_version.0.to_le_bytes());
}

fn read_entry(bytes: &[u8], offset: &mut usize) -> Result<PkIndexEntry> {
    let key = read_bytes(bytes, offset)?;
    let flags = read_u8(bytes, offset)?;
    if flags != FLAG_LIVE && flags != FLAG_TOMBSTONE {
        return Err(Error::internal(format!("非法 PkIndex flags: {flags}")));
    }
    let file_bytes = read_slice(bytes, offset, 16)?;
    let file_id = Uuid::from_slice(file_bytes)
        .map_err(|err| Error::internal(format!("非法 row_segment_file_id: {err}")))?;
    let page = read_u32(bytes, offset)?;
    let row = read_u32(bytes, offset)?;
    let added_in_version = Version(read_u64(bytes, offset)?);
    Ok(PkIndexEntry {
        key,
        flags,
        file_id,
        page,
        row,
        added_in_version,
    })
}

fn write_bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.extend_from_slice(value);
}

fn expect_magic(bytes: &[u8], offset: &mut usize, magic: &[u8; 4]) -> Result<()> {
    let got = read_slice(bytes, offset, 4)?;
    if got != magic {
        return Err(Error::internal("PkIndex 头魔数不匹配"));
    }
    Ok(())
}

fn read_u8(bytes: &[u8], offset: &mut usize) -> Result<u8> {
    Ok(read_slice(bytes, offset, 1)?[0])
}

fn read_u32(bytes: &[u8], offset: &mut usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        read_slice(bytes, offset, 4)?.try_into().unwrap(),
    ))
}

fn read_u64(bytes: &[u8], offset: &mut usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        read_slice(bytes, offset, 8)?.try_into().unwrap(),
    ))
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
    use super::*;

    #[test]
    fn roundtrip_live_and_tombstone() {
        let entries = vec![
            PkIndexEntry::live(b"a".to_vec(), Uuid::now_v7(), 0, 0, Version(1)),
            PkIndexEntry::tombstone(b"b".to_vec(), Version(2)),
            PkIndexEntry::live(b"c".to_vec(), Uuid::now_v7(), 1, 2, Version(3)),
        ];
        let bytes = encode_pk_index(&[ColumnId(1)], &entries).unwrap();
        let decoded = decode_pk_index(&bytes).unwrap();
        assert_eq!(decoded.pk_field_ids, vec![ColumnId(1)]);
        assert_eq!(decoded.entries, entries);
        assert!(lookup_entry(&decoded.entries, b"a").unwrap().is_live());
        assert!(lookup_entry(&decoded.entries, b"b").unwrap().is_tombstone());
        assert!(lookup_entry(&decoded.entries, b"z").is_none());
    }

    #[test]
    fn corrupt_checksum_fails() {
        let entries = vec![PkIndexEntry::live(
            b"k".to_vec(),
            Uuid::nil(),
            0,
            0,
            Version(0),
        )];
        let mut bytes = encode_pk_index(&[ColumnId(1)], &entries).unwrap();
        let pivot = bytes.len() - 13;
        bytes[pivot] ^= 0x7F;
        assert!(decode_pk_index(&bytes).is_err());
    }
}
