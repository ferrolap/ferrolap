//! `FragmentSpec` / `FragmentSpecDag` 的版本化二进制编解码（S1-E5）。
//!
//! 定位（docs/design/phase1-batch3-slices.md §2）：这是 S1-C2 / `prost` 就绪前使用的
//! **内部、带版本**载荷。S1-E3 沿用本格式还是迁移到 `prost`，由 S1-E3 设计决定；
//! 因此本模块在注释与测试中固定字节布局，便于两种选择对照。
//!
//! 只使用 `std`（`std::io::{Read, Write}` 与内存字节缓冲），不依赖 `serde` /
//! `serde_json`，不引入 `datafusion-proto`，不涉及 gRPC / Flight。
//!
//! # 通用规则
//!
//! - 所有多字节整数均为**小端**。
//! - 每个可独立编解码的顶层值，首字段都是 `format_version: u32 = 1`；
//!   解码遇到其他值返回 [`FragmentCodecError::UnsupportedFormatVersion`]。
//!   嵌套在顶层值内部的结构**不**重复写 `format_version`。
//! - 字符串：`len: u32` + `len` 字节 UTF-8；解码时非法 UTF-8 返回错误。
//! - `Vec<T>`：`count: u32` + `count` 个元素。
//! - `Option<T>`：`tag: u8`，`0` = None，`1` = Some 后跟 `T`；其他标签非法。
//! - `usize`（列下标）统一编码为 `u64`；解码时若超出目标平台 `usize` 范围返回错误。
//! - 枚举：`tag: u8` + 变体字段。
//! - 顶层解码要求输入被**完整消费**，尾部多余字节返回 [`FragmentCodecError::TrailingBytes`]。
//! - 任何截断、非法标签、非法 UTF-8、未知版本都返回 `Err`，不会 panic。
//!
//! # 字节布局
//!
//! `TableSnapshotRef`（独立编码时前置 `format_version`）：
//! ```text
//! table_id: u64 | version: u64 | snapshot_path: string | schema_version: u32
//! ```
//!
//! `SegmentFormatId`（`tag: u8`）：
//! `0` = ParquetV0，`1` = NativeV1，`2` = RowSegmentV0，`3` = PkIndexV0，
//! `4` = MemIpc，`5` = MemPkIndex。
//!
//! `ScanFileRef`（独立编码时前置 `format_version`）：
//! ```text
//! path: string | size: u64 | bucket_id: u32 | format: SegmentFormatId(u8)
//! ```
//!
//! `ScanPushDown`（独立编码时前置 `format_version`）：
//! ```text
//! projection: Option<Vec<usize>>      // tag u8; Some: count u32 + count * u64
//! filter_i64_eq: Option<(usize, i64)> // tag u8; Some: column u64 + literal i64
//! ```
//!
//! `OutputPartitioning`：
//! ```text
//! tag u8: 0 = Gather（无字段）
//!         1 = HashPartition { partitions: u32, hash_scheme_version: u32,
//!                             key_columns: Vec<usize> }
//!         2 = Forward（无字段）
//! ```
//!
//! `ExchangeEdge`（独立编码时前置 `format_version`）：
//! ```text
//! from: u32 | to: u32 | partitioning: OutputPartitioning
//! ```
//!
//! `FragmentKind`：
//! ```text
//! tag u8: 0 = ScanLeaf { snapshot: TableSnapshotRef, files: Vec<ScanFileRef>,
//!                        bucket_scheme_version: u32, pushdown: ScanPushDown }
//!         1 = HashShuffle { partitions: u32, hash_scheme_version: u32,
//!                           key_columns: Vec<usize> }
//!         2 = GatherRoot { table_id: u64 }
//! ```
//!
//! `FragmentSpec`（独立编码时前置 `format_version`）：
//! ```text
//! fragment_id: u32 | query_id: u64 | kind: FragmentKind | output: OutputPartitioning
//! | inputs: Vec<u32>（count u32 + count * u32）| parallelism: u32
//! | pinned_node: Option<u64>（tag u8; Some: NodeId u64）
//! | projection: Option<Vec<usize>>
//! | filter_i64_eq: Option<(usize, i64)>
//! ```
//!
//! `FragmentSpecDag`（前置 `format_version`）：
//! ```text
//! fragments: Vec<FragmentSpec>（不含各自的 format_version）| edges: Vec<ExchangeEdge>
//! ```

use std::fmt;
use std::io::{Read, Write};

use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_storage_api::SegmentFormatId;

use crate::distributed::compute::ScanPushDown;
use crate::distributed::fragment::{
    ExchangeEdge, FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, OutputPartitioning,
};
use crate::distributed::plan::{ScanFileRef, TableSnapshotRef};

/// 当前载荷格式版本；编码时写入首字段，解码时只接受该值。
pub const FORMAT_VERSION: u32 = 1;

/// `Option` 标签：无值。
const OPT_NONE: u8 = 0;
/// `Option` 标签：有值。
const OPT_SOME: u8 = 1;

/// 解码（及长度溢出时编码）失败原因。所有变体都只通过返回值报告，不会 panic。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentCodecError {
    /// 输入在字段读取完成前结束。
    UnexpectedEof {
        /// 期望读取的字节数。
        needed: usize,
        /// 实际剩余的字节数。
        remaining: usize,
    },
    /// 首字段 `format_version` 不是 [`FORMAT_VERSION`]。
    UnsupportedFormatVersion(u32),
    /// 字符串字段不是合法 UTF-8。
    InvalidUtf8,
    /// 枚举或 `Option` 标签未知。
    InvalidTag {
        /// 标签所属字段。
        field: &'static str,
        /// 读到的标签值。
        tag: u8,
    },
    /// `usize` 字段超出当前平台可表示范围。
    ValueOutOfRange {
        /// 字段名。
        field: &'static str,
        /// 读到的值。
        value: u64,
    },
    /// 顶层值解码完成后仍有未消费的字节。
    TrailingBytes(usize),
    /// 编码时长度或数量超过 `u32::MAX`。
    LengthOverflow {
        /// 字段名。
        field: &'static str,
        /// 实际长度。
        len: usize,
    },
}

impl fmt::Display for FragmentCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof { needed, remaining } => write!(
                f,
                "fragment codec: unexpected end of input (needed {needed} bytes, {remaining} remaining)"
            ),
            Self::UnsupportedFormatVersion(v) => {
                write!(f, "fragment codec: unsupported format_version {v}")
            }
            Self::InvalidUtf8 => f.write_str("fragment codec: invalid UTF-8 in string field"),
            Self::InvalidTag { field, tag } => {
                write!(f, "fragment codec: invalid tag {tag} for {field}")
            }
            Self::ValueOutOfRange { field, value } => {
                write!(f, "fragment codec: value {value} out of range for {field}")
            }
            Self::TrailingBytes(n) => write!(f, "fragment codec: {n} trailing bytes"),
            Self::LengthOverflow { field, len } => {
                write!(f, "fragment codec: {field} length {len} exceeds u32::MAX")
            }
        }
    }
}

impl std::error::Error for FragmentCodecError {}

/// 编解码结果。
pub type FragmentCodecResult<T> = Result<T, FragmentCodecError>;

// ---------------------------------------------------------------------------
// 写入
// ---------------------------------------------------------------------------

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(64),
        }
    }

    fn put(&mut self, bytes: &[u8]) {
        // Vec<u8> 的 Write 实现不会失败。
        let _ = self.buf.write_all(bytes);
    }

    fn u8(&mut self, v: u8) {
        self.put(&[v]);
    }

    fn u32(&mut self, v: u32) {
        self.put(&v.to_le_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.put(&v.to_le_bytes());
    }

    fn i64(&mut self, v: i64) {
        self.put(&v.to_le_bytes());
    }

    fn usize_as_u64(&mut self, v: usize) {
        self.u64(v as u64);
    }

    fn len_u32(&mut self, field: &'static str, len: usize) -> FragmentCodecResult<()> {
        let n =
            u32::try_from(len).map_err(|_| FragmentCodecError::LengthOverflow { field, len })?;
        self.u32(n);
        Ok(())
    }

    fn string(&mut self, s: &str) -> FragmentCodecResult<()> {
        self.len_u32("string", s.len())?;
        self.put(s.as_bytes());
        Ok(())
    }

    fn usize_vec(&mut self, field: &'static str, v: &[usize]) -> FragmentCodecResult<()> {
        self.len_u32(field, v.len())?;
        for x in v {
            self.usize_as_u64(*x);
        }
        Ok(())
    }

    fn opt_usize_vec(&mut self, v: Option<&Vec<usize>>) -> FragmentCodecResult<()> {
        match v {
            None => {
                self.u8(OPT_NONE);
                Ok(())
            }
            Some(v) => {
                self.u8(OPT_SOME);
                self.usize_vec("projection", v)
            }
        }
    }

    fn opt_filter(&mut self, v: Option<(usize, i64)>) {
        match v {
            None => self.u8(OPT_NONE),
            Some((col, lit)) => {
                self.u8(OPT_SOME);
                self.usize_as_u64(col);
                self.i64(lit);
            }
        }
    }

    fn header(&mut self) {
        self.u32(FORMAT_VERSION);
    }
}

// ---------------------------------------------------------------------------
// 读取
// ---------------------------------------------------------------------------

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> FragmentCodecResult<&'a [u8]> {
        if self.remaining() < n {
            return Err(FragmentCodecError::UnexpectedEof {
                needed: n,
                remaining: self.remaining(),
            });
        }
        let out = &self.buf[self.pos..self.pos + n];
        // 通过 Read 推进输入游标；对内存切片调用不会失败。
        let mut cursor = out;
        let _ = cursor.read(&mut []);
        self.pos += n;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> FragmentCodecResult<[u8; N]> {
        let s = self.take(N)?;
        let mut a = [0u8; N];
        a.copy_from_slice(s);
        Ok(a)
    }

    fn u8(&mut self) -> FragmentCodecResult<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> FragmentCodecResult<u32> {
        Ok(u32::from_le_bytes(self.array::<4>()?))
    }

    fn u64(&mut self) -> FragmentCodecResult<u64> {
        Ok(u64::from_le_bytes(self.array::<8>()?))
    }

    fn i64(&mut self) -> FragmentCodecResult<i64> {
        Ok(i64::from_le_bytes(self.array::<8>()?))
    }

    fn usize_from_u64(&mut self, field: &'static str) -> FragmentCodecResult<usize> {
        let v = self.u64()?;
        usize::try_from(v).map_err(|_| FragmentCodecError::ValueOutOfRange { field, value: v })
    }

    fn header(&mut self) -> FragmentCodecResult<()> {
        let v = self.u32()?;
        if v != FORMAT_VERSION {
            return Err(FragmentCodecError::UnsupportedFormatVersion(v));
        }
        Ok(())
    }

    fn finish(&self) -> FragmentCodecResult<()> {
        if self.remaining() != 0 {
            return Err(FragmentCodecError::TrailingBytes(self.remaining()));
        }
        Ok(())
    }

    fn len_u32(&mut self) -> FragmentCodecResult<usize> {
        let n = self.u32()?;
        Ok(n as usize)
    }

    fn string(&mut self) -> FragmentCodecResult<String> {
        let n = self.len_u32()?;
        let bytes = self.take(n)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| FragmentCodecError::InvalidUtf8)
    }

    /// 读取元素个数，并校验剩余字节至少能容纳 `count * min_elem_size`，
    /// 避免损坏输入中的巨大 count 触发过量预分配。
    fn count(&mut self, min_elem_size: usize) -> FragmentCodecResult<usize> {
        let n = self.len_u32()?;
        let needed = n.saturating_mul(min_elem_size);
        if needed > self.remaining() {
            return Err(FragmentCodecError::UnexpectedEof {
                needed,
                remaining: self.remaining(),
            });
        }
        Ok(n)
    }

    fn usize_vec(&mut self, field: &'static str) -> FragmentCodecResult<Vec<usize>> {
        let n = self.count(8)?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(self.usize_from_u64(field)?);
        }
        Ok(out)
    }

    fn opt_tag(&mut self, field: &'static str) -> FragmentCodecResult<bool> {
        match self.u8()? {
            OPT_NONE => Ok(false),
            OPT_SOME => Ok(true),
            tag => Err(FragmentCodecError::InvalidTag { field, tag }),
        }
    }

    fn opt_usize_vec(&mut self) -> FragmentCodecResult<Option<Vec<usize>>> {
        if self.opt_tag("Option<Vec<usize>>")? {
            Ok(Some(self.usize_vec("projection")?))
        } else {
            Ok(None)
        }
    }

    fn opt_filter(&mut self) -> FragmentCodecResult<Option<(usize, i64)>> {
        if self.opt_tag("Option<(usize, i64)>")? {
            let col = self.usize_from_u64("filter column")?;
            let lit = self.i64()?;
            Ok(Some((col, lit)))
        } else {
            Ok(None)
        }
    }
}

// ---------------------------------------------------------------------------
// 结构体：内部（不含 format_version）
// ---------------------------------------------------------------------------

fn write_table_snapshot_ref(w: &mut Writer, s: &TableSnapshotRef) -> FragmentCodecResult<()> {
    w.u64(s.table_id.0);
    w.u64(s.version.0);
    w.string(&s.snapshot_path)?;
    w.u32(s.schema_version);
    Ok(())
}

fn read_table_snapshot_ref(r: &mut Reader<'_>) -> FragmentCodecResult<TableSnapshotRef> {
    let table_id = TableId(r.u64()?);
    let version = Version(r.u64()?);
    let snapshot_path = r.string()?;
    let schema_version = r.u32()?;
    Ok(TableSnapshotRef {
        table_id,
        version,
        snapshot_path,
        schema_version,
    })
}

fn segment_format_tag(f: SegmentFormatId) -> u8 {
    match f {
        SegmentFormatId::ParquetV0 => 0,
        SegmentFormatId::NativeV1 => 1,
        SegmentFormatId::RowSegmentV0 => 2,
        SegmentFormatId::PkIndexV0 => 3,
        SegmentFormatId::MemIpc => 4,
        SegmentFormatId::MemPkIndex => 5,
    }
}

fn segment_format_from_tag(tag: u8) -> FragmentCodecResult<SegmentFormatId> {
    Ok(match tag {
        0 => SegmentFormatId::ParquetV0,
        1 => SegmentFormatId::NativeV1,
        2 => SegmentFormatId::RowSegmentV0,
        3 => SegmentFormatId::PkIndexV0,
        4 => SegmentFormatId::MemIpc,
        5 => SegmentFormatId::MemPkIndex,
        tag => {
            return Err(FragmentCodecError::InvalidTag {
                field: "SegmentFormatId",
                tag,
            });
        }
    })
}

fn write_scan_file_ref(w: &mut Writer, f: &ScanFileRef) -> FragmentCodecResult<()> {
    w.string(&f.path)?;
    w.u64(f.size);
    w.u32(f.bucket_id);
    w.u8(segment_format_tag(f.format));
    Ok(())
}

fn read_scan_file_ref(r: &mut Reader<'_>) -> FragmentCodecResult<ScanFileRef> {
    let path = r.string()?;
    let size = r.u64()?;
    let bucket_id = r.u32()?;
    let format = segment_format_from_tag(r.u8()?)?;
    Ok(ScanFileRef {
        path,
        size,
        bucket_id,
        format,
    })
}

fn write_scan_push_down(w: &mut Writer, p: &ScanPushDown) -> FragmentCodecResult<()> {
    w.opt_usize_vec(p.projection.as_ref())?;
    w.opt_filter(p.filter_i64_eq);
    Ok(())
}

fn read_scan_push_down(r: &mut Reader<'_>) -> FragmentCodecResult<ScanPushDown> {
    let projection = r.opt_usize_vec()?;
    let filter_i64_eq = r.opt_filter()?;
    Ok(ScanPushDown {
        projection,
        filter_i64_eq,
    })
}

fn write_output_partitioning(w: &mut Writer, p: &OutputPartitioning) -> FragmentCodecResult<()> {
    match p {
        OutputPartitioning::Gather => w.u8(0),
        OutputPartitioning::HashPartition {
            partitions,
            hash_scheme_version,
            key_columns,
        } => {
            w.u8(1);
            w.u32(*partitions);
            w.u32(*hash_scheme_version);
            w.usize_vec("key_columns", key_columns)?;
        }
        OutputPartitioning::Forward => w.u8(2),
    }
    Ok(())
}

fn read_output_partitioning(r: &mut Reader<'_>) -> FragmentCodecResult<OutputPartitioning> {
    Ok(match r.u8()? {
        0 => OutputPartitioning::Gather,
        1 => OutputPartitioning::HashPartition {
            partitions: r.u32()?,
            hash_scheme_version: r.u32()?,
            key_columns: r.usize_vec("key_columns")?,
        },
        2 => OutputPartitioning::Forward,
        tag => {
            return Err(FragmentCodecError::InvalidTag {
                field: "OutputPartitioning",
                tag,
            });
        }
    })
}

fn write_exchange_edge(w: &mut Writer, e: &ExchangeEdge) -> FragmentCodecResult<()> {
    w.u32(e.from.0);
    w.u32(e.to.0);
    write_output_partitioning(w, &e.partitioning)
}

fn read_exchange_edge(r: &mut Reader<'_>) -> FragmentCodecResult<ExchangeEdge> {
    let from = FragmentId(r.u32()?);
    let to = FragmentId(r.u32()?);
    let partitioning = read_output_partitioning(r)?;
    Ok(ExchangeEdge {
        from,
        to,
        partitioning,
    })
}

fn write_fragment_kind(w: &mut Writer, k: &FragmentKind) -> FragmentCodecResult<()> {
    match k {
        FragmentKind::ScanLeaf {
            snapshot,
            files,
            bucket_scheme_version,
            pushdown,
        } => {
            w.u8(0);
            write_table_snapshot_ref(w, snapshot)?;
            w.len_u32("files", files.len())?;
            for f in files {
                write_scan_file_ref(w, f)?;
            }
            w.u32(*bucket_scheme_version);
            write_scan_push_down(w, pushdown)?;
        }
        FragmentKind::HashShuffle {
            partitions,
            hash_scheme_version,
            key_columns,
        } => {
            w.u8(1);
            w.u32(*partitions);
            w.u32(*hash_scheme_version);
            w.usize_vec("key_columns", key_columns)?;
        }
        FragmentKind::GatherRoot { table_id } => {
            w.u8(2);
            w.u64(table_id.0);
        }
    }
    Ok(())
}

fn read_fragment_kind(r: &mut Reader<'_>) -> FragmentCodecResult<FragmentKind> {
    Ok(match r.u8()? {
        0 => {
            let snapshot = read_table_snapshot_ref(r)?;
            // ScanFileRef 最小 4(path len) + 8(size) + 4(bucket) + 1(format) = 17 字节。
            let n = r.count(17)?;
            let mut files = Vec::with_capacity(n);
            for _ in 0..n {
                files.push(read_scan_file_ref(r)?);
            }
            let bucket_scheme_version = r.u32()?;
            let pushdown = read_scan_push_down(r)?;
            FragmentKind::ScanLeaf {
                snapshot,
                files,
                bucket_scheme_version,
                pushdown,
            }
        }
        1 => FragmentKind::HashShuffle {
            partitions: r.u32()?,
            hash_scheme_version: r.u32()?,
            key_columns: r.usize_vec("key_columns")?,
        },
        2 => FragmentKind::GatherRoot {
            table_id: TableId(r.u64()?),
        },
        tag => {
            return Err(FragmentCodecError::InvalidTag {
                field: "FragmentKind",
                tag,
            });
        }
    })
}

fn write_fragment_spec(w: &mut Writer, s: &FragmentSpec) -> FragmentCodecResult<()> {
    w.u32(s.fragment_id.0);
    w.u64(s.query_id.0);
    write_fragment_kind(w, &s.kind)?;
    write_output_partitioning(w, &s.output)?;
    w.len_u32("inputs", s.inputs.len())?;
    for i in &s.inputs {
        w.u32(i.0);
    }
    w.u32(s.parallelism);
    match s.pinned_node {
        None => w.u8(OPT_NONE),
        Some(n) => {
            w.u8(OPT_SOME);
            w.u64(n.0);
        }
    }
    w.opt_usize_vec(s.projection.as_ref())?;
    w.opt_filter(s.filter_i64_eq);
    Ok(())
}

fn read_fragment_spec(r: &mut Reader<'_>) -> FragmentCodecResult<FragmentSpec> {
    let fragment_id = FragmentId(r.u32()?);
    let query_id = QueryId(r.u64()?);
    let kind = read_fragment_kind(r)?;
    let output = read_output_partitioning(r)?;
    let n = r.count(4)?;
    let mut inputs = Vec::with_capacity(n);
    for _ in 0..n {
        inputs.push(FragmentId(r.u32()?));
    }
    let parallelism = r.u32()?;
    let pinned_node = if r.opt_tag("pinned_node")? {
        Some(NodeId(r.u64()?))
    } else {
        None
    };
    let projection = r.opt_usize_vec()?;
    let filter_i64_eq = r.opt_filter()?;
    Ok(FragmentSpec {
        fragment_id,
        query_id,
        kind,
        output,
        inputs,
        parallelism,
        pinned_node,
        projection,
        filter_i64_eq,
    })
}

// ---------------------------------------------------------------------------
// 公开 API
// ---------------------------------------------------------------------------

/// 编码 [`TableSnapshotRef`]：`format_version` + 快照字段。
pub fn encode_table_snapshot_ref(s: &TableSnapshotRef) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_table_snapshot_ref(&mut w, s)?;
    Ok(w.buf)
}

/// 解码 [`TableSnapshotRef`]。
pub fn decode_table_snapshot_ref(bytes: &[u8]) -> FragmentCodecResult<TableSnapshotRef> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_table_snapshot_ref(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`ScanFileRef`]：`format_version` + 文件字段。
pub fn encode_scan_file_ref(f: &ScanFileRef) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_scan_file_ref(&mut w, f)?;
    Ok(w.buf)
}

/// 解码 [`ScanFileRef`]。
pub fn decode_scan_file_ref(bytes: &[u8]) -> FragmentCodecResult<ScanFileRef> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_scan_file_ref(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`ScanPushDown`]：`format_version` + projection / filter 标签。
pub fn encode_scan_push_down(p: &ScanPushDown) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_scan_push_down(&mut w, p)?;
    Ok(w.buf)
}

/// 解码 [`ScanPushDown`]。
pub fn decode_scan_push_down(bytes: &[u8]) -> FragmentCodecResult<ScanPushDown> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_scan_push_down(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`OutputPartitioning`]：`format_version` + 枚举标签与字段。
pub fn encode_output_partitioning(p: &OutputPartitioning) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_output_partitioning(&mut w, p)?;
    Ok(w.buf)
}

/// 解码 [`OutputPartitioning`]。
pub fn decode_output_partitioning(bytes: &[u8]) -> FragmentCodecResult<OutputPartitioning> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_output_partitioning(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`FragmentKind`]：`format_version` + 枚举标签与字段。
pub fn encode_fragment_kind(k: &FragmentKind) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_fragment_kind(&mut w, k)?;
    Ok(w.buf)
}

/// 解码 [`FragmentKind`]。
pub fn decode_fragment_kind(bytes: &[u8]) -> FragmentCodecResult<FragmentKind> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_fragment_kind(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`SegmentFormatId`]：`format_version` + `u8` 标签。
pub fn encode_segment_format_id(f: SegmentFormatId) -> Vec<u8> {
    let mut w = Writer::new();
    w.header();
    w.u8(segment_format_tag(f));
    w.buf
}

/// 解码 [`SegmentFormatId`]。
pub fn decode_segment_format_id(bytes: &[u8]) -> FragmentCodecResult<SegmentFormatId> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = segment_format_from_tag(r.u8()?)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`ExchangeEdge`]：`format_version` + from / to / partitioning。
pub fn encode_exchange_edge(e: &ExchangeEdge) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_exchange_edge(&mut w, e)?;
    Ok(w.buf)
}

/// 解码 [`ExchangeEdge`]。
pub fn decode_exchange_edge(bytes: &[u8]) -> FragmentCodecResult<ExchangeEdge> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_exchange_edge(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`FragmentSpec`]：`format_version` + 片段字段。
pub fn encode_fragment_spec(s: &FragmentSpec) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    write_fragment_spec(&mut w, s)?;
    Ok(w.buf)
}

/// 解码 [`FragmentSpec`]。
pub fn decode_fragment_spec(bytes: &[u8]) -> FragmentCodecResult<FragmentSpec> {
    let mut r = Reader::new(bytes);
    r.header()?;
    let v = read_fragment_spec(&mut r)?;
    r.finish()?;
    Ok(v)
}

/// 编码 [`FragmentSpecDag`]：`format_version` + fragments + edges。
pub fn encode_fragment_spec_dag(d: &FragmentSpecDag) -> FragmentCodecResult<Vec<u8>> {
    let mut w = Writer::new();
    w.header();
    w.len_u32("fragments", d.fragments.len())?;
    for f in &d.fragments {
        write_fragment_spec(&mut w, f)?;
    }
    w.len_u32("edges", d.edges.len())?;
    for e in &d.edges {
        write_exchange_edge(&mut w, e)?;
    }
    Ok(w.buf)
}

/// 解码 [`FragmentSpecDag`]。
pub fn decode_fragment_spec_dag(bytes: &[u8]) -> FragmentCodecResult<FragmentSpecDag> {
    let mut r = Reader::new(bytes);
    r.header()?;
    // FragmentSpec 最小长度：4 + 8 + 1(kind tag) + 8(GatherRoot table) + 1(output tag)
    // + 4(inputs count) + 4(parallelism) + 1 + 1 + 1 = 33 字节。
    let n = r.count(33)?;
    let mut fragments = Vec::with_capacity(n);
    for _ in 0..n {
        fragments.push(read_fragment_spec(&mut r)?);
    }
    // ExchangeEdge 最小长度：4 + 4 + 1 = 9 字节。
    let m = r.count(9)?;
    let mut edges = Vec::with_capacity(m);
    for _ in 0..m {
        edges.push(read_exchange_edge(&mut r)?);
    }
    r.finish()?;
    Ok(FragmentSpecDag { fragments, edges })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use ferrolap_catalog::NodeState;
    use ferrolap_types::BUCKET_SCHEME_V1;

    use crate::distributed::assigner::{AssignPolicy, ConsistentHashScanAssigner};
    use crate::distributed::fragment::{split_scan_gather_dag, split_scan_hash_gather_dag};
    use crate::distributed::plan::{BoundScanPlan, ScanAssignment, bind_scan_plan};

    fn snapshot(table: u64, version: u64, path: &str) -> TableSnapshotRef {
        TableSnapshotRef {
            table_id: TableId(table),
            version: Version(version),
            snapshot_path: path.to_owned(),
            schema_version: 1,
        }
    }

    fn leaf(
        id: u32,
        files: Vec<ScanFileRef>,
        pinned: Option<u64>,
        pushdown: ScanPushDown,
        output: OutputPartitioning,
    ) -> FragmentSpec {
        FragmentSpec {
            fragment_id: FragmentId(id),
            query_id: QueryId(7),
            kind: FragmentKind::ScanLeaf {
                snapshot: snapshot(1, 1, "s"),
                files,
                bucket_scheme_version: BUCKET_SCHEME_V1,
                pushdown: pushdown.clone(),
            },
            output,
            inputs: Vec::new(),
            parallelism: 1,
            pinned_node: pinned.map(NodeId),
            projection: pushdown.projection,
            filter_i64_eq: pushdown.filter_i64_eq,
        }
    }

    fn gather_root(id: u32, inputs: Vec<u32>) -> FragmentSpec {
        FragmentSpec {
            fragment_id: FragmentId(id),
            query_id: QueryId(7),
            kind: FragmentKind::GatherRoot {
                table_id: TableId(1),
            },
            output: OutputPartitioning::Gather,
            inputs: inputs.into_iter().map(FragmentId).collect(),
            parallelism: 1,
            pinned_node: None,
            projection: None,
            filter_i64_eq: None,
        }
    }

    fn planned_dag(hash: bool, pushdown: ScanPushDown) -> FragmentSpecDag {
        let bound: BoundScanPlan = bind_scan_plan(
            snapshot(1, 1, "db/1/table/1/snapshot/1.json"),
            ferrolap_storage_api::ScanPlan {
                file_groups: vec![vec![
                    planned_file(0, "a"),
                    planned_file(1, "b"),
                    planned_file(2, "c"),
                ]],
                statistics: Default::default(),
                pruning: ferrolap_storage_api::PruningMetrics {
                    manifests_before: 0,
                    manifests_after: 0,
                    files_before: 3,
                    files_after: 3,
                    bytes_before: 0,
                    bytes_after: 0,
                },
                pushdown: Vec::new(),
                agg_result: None,
                output_order: None,
            },
        );
        let nodes = vec![node(1), node(2), node(3)];
        let assignments: Vec<ScanAssignment> = bound
            .assign_to_nodes(
                QueryId(7),
                &ConsistentHashScanAssigner,
                &nodes,
                AssignPolicy::default(),
            )
            .unwrap();
        assert!(assignments.len() > 1, "need multiple leaves");
        if hash {
            split_scan_hash_gather_dag(QueryId(7), &bound, &assignments, 4, vec![0], pushdown)
        } else {
            split_scan_gather_dag(QueryId(7), &bound, &assignments, pushdown)
        }
    }

    fn planned_file(bucket_id: u32, name: &str) -> ferrolap_storage_api::PlannedFile {
        ferrolap_storage_api::PlannedFile {
            path: object_store::path::Path::from(format!("t/{name}")),
            size: 10,
            last_modified: std::time::UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id,
            stats: ferrolap_storage_api::FileColumnStats::default(),
            row_groups: None,
        }
    }

    fn node(id: u64) -> ferrolap_catalog::NodeInfo {
        ferrolap_catalog::NodeInfo {
            format_version: 1,
            node_id: NodeId(id),
            roles: ferrolap_catalog::RoleSet::compute_only(),
            compute_group: "default".into(),
            addrs: ferrolap_catalog::NodeAddrs::default(),
            resources: ferrolap_catalog::NodeResources::default(),
            zone: String::new(),
            state: NodeState::Active,
            started_ms: 1_000 + id,
            build: ferrolap_catalog::BuildInfo::default(),
        }
    }

    // ---- 固定样例逐字节断言 ----

    /// 布局：format_version u32 | table_id u64 | version u64 | path (len u32 + bytes) | schema_version u32
    #[test]
    fn table_snapshot_ref_fixed_bytes() {
        let s = TableSnapshotRef {
            table_id: TableId(1),
            version: Version(2),
            snapshot_path: "ab".into(),
            schema_version: 3,
        };
        let bytes = encode_table_snapshot_ref(&s).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // table_id = 1
            0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // version = 2
            0x02, 0x00, 0x00, 0x00, b'a', b'b', // snapshot_path = "ab"
            0x03, 0x00, 0x00, 0x00, // schema_version = 3
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_table_snapshot_ref(&bytes).unwrap(), s);
    }

    /// 布局：format_version u32 | path string | size u64 | bucket_id u32 | format u8
    #[test]
    fn scan_file_ref_fixed_bytes_all_formats() {
        let f = ScanFileRef {
            path: "f".into(),
            size: 9,
            bucket_id: 2,
            format: SegmentFormatId::MemIpc,
        };
        let bytes = encode_scan_file_ref(&f).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x01, 0x00, 0x00, 0x00, b'f', // path = "f"
            0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // size = 9
            0x02, 0x00, 0x00, 0x00, // bucket_id = 2
            0x04, // SegmentFormatId::MemIpc = 4
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_scan_file_ref(&bytes).unwrap(), f);

        for (fmt, tag) in [
            (SegmentFormatId::ParquetV0, 0u8),
            (SegmentFormatId::NativeV1, 1),
            (SegmentFormatId::RowSegmentV0, 2),
            (SegmentFormatId::PkIndexV0, 3),
            (SegmentFormatId::MemIpc, 4),
            (SegmentFormatId::MemPkIndex, 5),
        ] {
            let enc = encode_segment_format_id(fmt);
            assert_eq!(enc, vec![1, 0, 0, 0, tag]);
            assert_eq!(decode_segment_format_id(&enc).unwrap(), fmt);
        }
    }

    /// 布局：format_version | projection (tag u8 [+ count u32 + n * u64]) | filter (tag u8 [+ col u64 + lit i64])
    #[test]
    fn scan_push_down_fixed_bytes_present_and_absent() {
        let absent = ScanPushDown::default();
        let bytes = encode_scan_push_down(&absent).unwrap();
        assert_eq!(
            bytes,
            &[0x01, 0x00, 0x00, 0x00, 0x00, 0x00],
            "两个 Option 均为 None（tag 0）"
        );
        assert_eq!(decode_scan_push_down(&bytes).unwrap(), absent);

        let present = ScanPushDown {
            projection: Some(vec![1, 2]),
            filter_i64_eq: Some((3, -1)),
        };
        let bytes = encode_scan_push_down(&present).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x01, // projection = Some
            0x02, 0x00, 0x00, 0x00, // 2 个列
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // 列 1 (u64)
            0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // 列 2 (u64)
            0x01, // filter_i64_eq = Some
            0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // column = 3
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // literal = -1
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_scan_push_down(&bytes).unwrap(), present);

        // 只有 projection / 只有 filter。
        let only_proj = ScanPushDown {
            projection: Some(vec![]),
            filter_i64_eq: None,
        };
        let b = encode_scan_push_down(&only_proj).unwrap();
        assert_eq!(b, &[1, 0, 0, 0, 1, 0, 0, 0, 0, 0]);
        assert_eq!(decode_scan_push_down(&b).unwrap(), only_proj);
        let only_filter = ScanPushDown {
            projection: None,
            filter_i64_eq: Some((0, 5)),
        };
        let b = encode_scan_push_down(&only_filter).unwrap();
        #[rustfmt::skip]
        let e: &[u8] = &[1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(b, e);
        assert_eq!(decode_scan_push_down(&b).unwrap(), only_filter);
    }

    /// 布局：format_version | from u32 | to u32 | partitioning (tag u8 + 字段)
    #[test]
    fn exchange_edge_fixed_bytes_hash_partition() {
        let e = ExchangeEdge {
            from: FragmentId(0),
            to: FragmentId(2),
            partitioning: OutputPartitioning::HashPartition {
                partitions: 4,
                hash_scheme_version: BUCKET_SCHEME_V1,
                key_columns: vec![0],
            },
        };
        let bytes = encode_exchange_edge(&e).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x00, 0x00, 0x00, 0x00, // from = 0
            0x02, 0x00, 0x00, 0x00, // to = 2
            0x01, // OutputPartitioning::HashPartition = 1
            0x04, 0x00, 0x00, 0x00, // partitions = 4
            0x01, 0x00, 0x00, 0x00, // hash_scheme_version = 1
            0x01, 0x00, 0x00, 0x00, // key_columns count = 1
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // key column 0
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_exchange_edge(&bytes).unwrap(), e);

        assert_eq!(
            encode_output_partitioning(&OutputPartitioning::Gather).unwrap(),
            vec![1, 0, 0, 0, 0]
        );
        assert_eq!(
            encode_output_partitioning(&OutputPartitioning::Forward).unwrap(),
            vec![1, 0, 0, 0, 2]
        );
    }

    /// FragmentSpec（GatherRoot，pinned_node = None，projection / filter 均无）逐字节布局。
    #[test]
    fn fragment_spec_fixed_bytes_gather_root() {
        let g = gather_root(1, vec![0]);
        let bytes = encode_fragment_spec(&g).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x01, 0x00, 0x00, 0x00, // fragment_id = 1
            0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // query_id = 7
            0x02, // FragmentKind::GatherRoot = 2
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // table_id = 1
            0x00, // output = Gather
            0x01, 0x00, 0x00, 0x00, // inputs count = 1
            0x00, 0x00, 0x00, 0x00, // inputs[0] = 0
            0x01, 0x00, 0x00, 0x00, // parallelism = 1
            0x00, // pinned_node = None
            0x00, // projection = None
            0x00, // filter_i64_eq = None
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_fragment_spec(&bytes).unwrap(), g);
    }

    /// 单 leaf（空 files、pinned_node = Some）+ GatherRoot 的 DAG 逐字节布局。
    #[test]
    fn fragment_spec_dag_fixed_bytes_empty_files_and_pinned_node() {
        let dag = FragmentSpecDag {
            fragments: vec![
                leaf(
                    0,
                    Vec::new(),
                    Some(3),
                    ScanPushDown::default(),
                    OutputPartitioning::Gather,
                ),
                gather_root(1, vec![0]),
            ],
            edges: vec![ExchangeEdge {
                from: FragmentId(0),
                to: FragmentId(1),
                partitioning: OutputPartitioning::Gather,
            }],
        };
        let bytes = encode_fragment_spec_dag(&dag).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version = 1
            0x02, 0x00, 0x00, 0x00, // fragments count = 2
            // ---- fragments[0]: ScanLeaf ----
            0x00, 0x00, 0x00, 0x00, // fragment_id = 0
            0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // query_id = 7
            0x00, // FragmentKind::ScanLeaf = 0
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // snapshot.table_id = 1
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // snapshot.version = 1
            0x01, 0x00, 0x00, 0x00, b's', // snapshot.snapshot_path = "s"
            0x01, 0x00, 0x00, 0x00, // snapshot.schema_version = 1
            0x00, 0x00, 0x00, 0x00, // files count = 0（空 files）
            0x01, 0x00, 0x00, 0x00, // bucket_scheme_version = 1
            0x00, // pushdown.projection = None
            0x00, // pushdown.filter_i64_eq = None
            0x00, // output = Gather
            0x00, 0x00, 0x00, 0x00, // inputs count = 0
            0x01, 0x00, 0x00, 0x00, // parallelism = 1
            0x01, // pinned_node = Some
            0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // NodeId = 3
            0x00, // projection = None
            0x00, // filter_i64_eq = None
            // ---- fragments[1]: GatherRoot ----
            0x01, 0x00, 0x00, 0x00,
            0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x02, // GatherRoot
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, // Gather
            0x01, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
            0x01, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00,
            // ---- edges ----
            0x01, 0x00, 0x00, 0x00, // edges count = 1
            0x00, 0x00, 0x00, 0x00, // from = 0
            0x01, 0x00, 0x00, 0x00, // to = 1
            0x00, // Gather
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_fragment_spec_dag(&bytes).unwrap(), dag);
    }

    /// 带 projection / filter 的 ScanLeaf（一个文件）逐字节布局。
    #[test]
    fn fragment_spec_fixed_bytes_leaf_with_file_projection_filter() {
        let pd = ScanPushDown {
            projection: Some(vec![0, 2]),
            filter_i64_eq: Some((1, 42)),
        };
        let spec = leaf(
            0,
            vec![ScanFileRef::parquet("p", 8, 1)],
            None,
            pd,
            OutputPartitioning::Forward,
        );
        let bytes = encode_fragment_spec(&spec).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00, // format_version
            0x00, 0x00, 0x00, 0x00, // fragment_id
            0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // query_id
            0x00, // ScanLeaf
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // table_id
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // version
            0x01, 0x00, 0x00, 0x00, b's', // snapshot_path
            0x01, 0x00, 0x00, 0x00, // schema_version
            0x01, 0x00, 0x00, 0x00, // files count = 1
            0x01, 0x00, 0x00, 0x00, b'p', // file.path = "p"
            0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // file.size = 8
            0x01, 0x00, 0x00, 0x00, // file.bucket_id = 1
            0x00, // ParquetV0
            0x01, 0x00, 0x00, 0x00, // bucket_scheme_version
            0x01, 0x02, 0x00, 0x00, 0x00, // pushdown.projection Some, 2 列
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x01, // pushdown.filter Some
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // column 1
            0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // literal 42
            0x02, // output = Forward
            0x00, 0x00, 0x00, 0x00, // inputs count = 0
            0x01, 0x00, 0x00, 0x00, // parallelism
            0x00, // pinned_node None
            0x01, 0x02, 0x00, 0x00, 0x00, // projection Some
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x01, // filter Some
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_fragment_spec(&bytes).unwrap(), spec);
    }

    #[test]
    fn fragment_kind_hash_shuffle_roundtrip() {
        let k = FragmentKind::HashShuffle {
            partitions: 4,
            hash_scheme_version: BUCKET_SCHEME_V1,
            key_columns: vec![0, 1],
        };
        let bytes = encode_fragment_kind(&k).unwrap();
        #[rustfmt::skip]
        let expected: &[u8] = &[
            0x01, 0x00, 0x00, 0x00,
            0x01, // HashShuffle
            0x04, 0x00, 0x00, 0x00,
            0x01, 0x00, 0x00, 0x00,
            0x02, 0x00, 0x00, 0x00,
            0, 0, 0, 0, 0, 0, 0, 0,
            1, 0, 0, 0, 0, 0, 0, 0,
        ];
        assert_eq!(bytes, expected);
        assert_eq!(decode_fragment_kind(&bytes).unwrap(), k);
    }

    // ---- 规划产出的典型 DAG 往返 ----

    #[test]
    fn split_scan_gather_dag_roundtrip_multi_leaf() {
        let dag = planned_dag(false, ScanPushDown::default());
        assert!(dag.scan_leaves().len() > 1);
        let bytes = encode_fragment_spec_dag(&dag).unwrap();
        assert_eq!(decode_fragment_spec_dag(&bytes).unwrap(), dag);
        for f in &dag.fragments {
            let b = encode_fragment_spec(f).unwrap();
            assert_eq!(&decode_fragment_spec(&b).unwrap(), f);
        }
        for e in &dag.edges {
            let b = encode_exchange_edge(e).unwrap();
            assert_eq!(&decode_exchange_edge(&b).unwrap(), e);
        }
    }

    #[test]
    fn split_scan_hash_gather_dag_roundtrip_hash_partition_edges() {
        let pd = ScanPushDown {
            projection: Some(vec![0, 1]),
            filter_i64_eq: Some((1, -7)),
        };
        let dag = planned_dag(true, pd);
        assert!(
            dag.edges
                .iter()
                .any(|e| matches!(e.partitioning, OutputPartitioning::HashPartition { .. }))
        );
        assert!(dag.fragments.iter().any(|f| f.pinned_node.is_some()));
        assert!(dag.fragments.iter().any(|f| f.pinned_node.is_none()));
        assert!(dag.fragments.iter().any(|f| f.projection.is_some()));
        assert!(dag.fragments.iter().any(|f| f.filter_i64_eq.is_some()));
        let bytes = encode_fragment_spec_dag(&dag).unwrap();
        assert_eq!(decode_fragment_spec_dag(&bytes).unwrap(), dag);
    }

    #[test]
    fn split_scan_gather_dag_roundtrip_projection_only_and_filter_only() {
        for pd in [
            ScanPushDown {
                projection: Some(vec![2]),
                filter_i64_eq: None,
            },
            ScanPushDown {
                projection: None,
                filter_i64_eq: Some((0, i64::MIN)),
            },
        ] {
            let dag = planned_dag(false, pd);
            let bytes = encode_fragment_spec_dag(&dag).unwrap();
            assert_eq!(decode_fragment_spec_dag(&bytes).unwrap(), dag);
        }
    }

    #[test]
    fn empty_dag_roundtrip() {
        let dag = FragmentSpecDag {
            fragments: Vec::new(),
            edges: Vec::new(),
        };
        let bytes = encode_fragment_spec_dag(&dag).unwrap();
        assert_eq!(bytes, vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(decode_fragment_spec_dag(&bytes).unwrap(), dag);
    }

    // ---- 损坏输入 ----

    fn sample_dag_bytes() -> Vec<u8> {
        encode_fragment_spec_dag(&planned_dag(
            true,
            ScanPushDown {
                projection: Some(vec![0]),
                filter_i64_eq: Some((1, 3)),
            },
        ))
        .unwrap()
    }

    #[test]
    fn truncated_input_returns_err_without_panic() {
        let bytes = sample_dag_bytes();
        for cut in 0..bytes.len() {
            let r = decode_fragment_spec_dag(&bytes[..cut]);
            assert!(r.is_err(), "prefix of length {cut} must fail");
        }
        assert!(decode_fragment_spec_dag(&bytes).is_ok());

        let spec = encode_fragment_spec(&gather_root(1, vec![0])).unwrap();
        for cut in 0..spec.len() {
            assert!(decode_fragment_spec(&spec[..cut]).is_err());
        }
        let snap = encode_table_snapshot_ref(&snapshot(1, 1, "abc")).unwrap();
        for cut in 0..snap.len() {
            assert!(decode_table_snapshot_ref(&snap[..cut]).is_err());
        }
        assert!(decode_fragment_spec_dag(&[]).is_err());
    }

    #[test]
    fn wrong_format_version_returns_err() {
        let mut bytes = sample_dag_bytes();
        for v in [0u32, 2, u32::MAX] {
            bytes[..4].copy_from_slice(&v.to_le_bytes());
            assert_eq!(
                decode_fragment_spec_dag(&bytes),
                Err(FragmentCodecError::UnsupportedFormatVersion(v))
            );
        }
        let mut spec = encode_fragment_spec(&gather_root(1, vec![0])).unwrap();
        spec[..4].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(
            decode_fragment_spec(&spec),
            Err(FragmentCodecError::UnsupportedFormatVersion(2))
        );
        assert_eq!(
            decode_scan_push_down(&[9, 0, 0, 0, 0, 0]),
            Err(FragmentCodecError::UnsupportedFormatVersion(9))
        );
    }

    #[test]
    fn invalid_utf8_returns_err() {
        let mut snap = encode_table_snapshot_ref(&snapshot(1, 1, "abc")).unwrap();
        // 布局：4 (version) + 8 + 8 + 4 (len) = 24 起为路径字节。
        snap[24] = 0xff;
        assert_eq!(
            decode_table_snapshot_ref(&snap),
            Err(FragmentCodecError::InvalidUtf8)
        );

        let mut file = encode_scan_file_ref(&ScanFileRef::parquet("xy", 1, 0)).unwrap();
        file[8] = 0xc3; // 非法 UTF-8 起始后接 'y'
        assert_eq!(
            decode_scan_file_ref(&file),
            Err(FragmentCodecError::InvalidUtf8)
        );

        // DAG 内嵌 leaf 的 snapshot_path。
        let dag = FragmentSpecDag {
            fragments: vec![leaf(
                0,
                Vec::new(),
                None,
                ScanPushDown::default(),
                OutputPartitioning::Gather,
            )],
            edges: Vec::new(),
        };
        let mut bytes = encode_fragment_spec_dag(&dag).unwrap();
        // 4 version + 4 count + 4 fragment_id + 8 query_id + 1 tag + 8 table + 8 version + 4 len = 41
        assert_eq!(bytes[41], b's');
        bytes[41] = 0xfe;
        assert_eq!(
            decode_fragment_spec_dag(&bytes),
            Err(FragmentCodecError::InvalidUtf8)
        );
    }

    #[test]
    fn invalid_tags_and_trailing_bytes_return_err() {
        // Option 标签 2 非法。
        assert_eq!(
            decode_scan_push_down(&[1, 0, 0, 0, 2, 0]),
            Err(FragmentCodecError::InvalidTag {
                field: "Option<Vec<usize>>",
                tag: 2
            })
        );
        // OutputPartitioning 标签 3 非法。
        assert_eq!(
            decode_output_partitioning(&[1, 0, 0, 0, 3]),
            Err(FragmentCodecError::InvalidTag {
                field: "OutputPartitioning",
                tag: 3
            })
        );
        // SegmentFormatId 标签 6 非法。
        assert_eq!(
            decode_segment_format_id(&[1, 0, 0, 0, 6]),
            Err(FragmentCodecError::InvalidTag {
                field: "SegmentFormatId",
                tag: 6
            })
        );
        let mut bytes = sample_dag_bytes();
        bytes.push(0);
        assert_eq!(
            decode_fragment_spec_dag(&bytes),
            Err(FragmentCodecError::TrailingBytes(1))
        );
    }

    #[test]
    fn huge_counts_do_not_overallocate_and_return_err() {
        // fragments count = u32::MAX，但没有后续字节。
        let bytes = [1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff];
        assert!(matches!(
            decode_fragment_spec_dag(&bytes),
            Err(FragmentCodecError::UnexpectedEof { .. })
        ));
        // 字符串长度 u32::MAX。
        let bytes = [
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff,
        ];
        assert!(matches!(
            decode_table_snapshot_ref(&bytes),
            Err(FragmentCodecError::UnexpectedEof { .. })
        ));
    }
}
