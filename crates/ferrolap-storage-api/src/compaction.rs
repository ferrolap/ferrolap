//! 数据 Compaction 的 size-tiered 选择（存储设计 §6.5 (a)）。
//!
//! 当某一 `(bucket, tier, schema_version)` 分组的文件数不少于 `min_merge_count`
//! 时，选出该组最老的一组（至多 `max_merge_count` 个）。大小已达
//! `target_file_size` 的文件不参与。提交由调用方以
//! [`CommitOp::Replace`](crate::CommitOp::Replace) 发出。
//!
//! 本模块只有纯函数：不启动任何任务，不读写对象存储，也不改变运行时行为。

use std::collections::{BTreeMap, BTreeSet};

use ferrolap_common::{Error, Result};

use crate::{DataFileEntry, ManifestKind, ResolvedSnapshot};

/// size-tiered 选择参数，对应 `[storage.compaction]` 已解析的字节与计数。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionParams {
    /// 单文件目标大小（字节）。已达该大小的文件不参与合并。
    pub target_file_size: u64,
    /// 分层起始大小（字节）。
    pub tier_base_size: u64,
    /// 分层倍率。
    pub tier_fanout: u32,
    /// 一层最少合并文件数。
    pub min_merge_count: u32,
    /// 单次最多合并文件数。
    pub max_merge_count: u32,
}

/// 带所属 Manifest `schema_version` 的候选数据文件。
///
/// 选择按 `(bucket, tier, schema_version)` 分组。不给 [`DataFileEntry`] 加字段。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionCandidate {
    /// 该文件所在 Manifest 的 schema 版本。
    pub schema_version: u32,
    /// 数据文件条目。
    pub file: DataFileEntry,
}

/// 一次合并所选的同一 bucket、同一档、同一 schema 版本的文件（按从旧到新排列）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionGroup {
    /// 被合并文件所属的 bucket。
    pub bucket_id: u32,
    /// 所在档号（见 [`size_tier`]）。
    pub tier: u32,
    /// 所选文件所属 Manifest 的 schema 版本。
    pub schema_version: u32,
    /// 按从旧到新排列的输入文件，数量不超过 `max_merge_count`。
    pub files: Vec<DataFileEntry>,
}

/// 为文件分配档号。已达 `target_file_size` 的文件返回 `None`。
///
/// 分层规则（存储设计 §6.5 (a)）：`[0, base)` 为第 0 档；第 i 档（i≥1）为
/// `[base × fanout^(i-1), base × fanout^i)`。`tier_base_size = 0`、
/// `tier_fanout < 2` 或 `target_file_size = 0` 时不分档，返回 `None`。
pub fn size_tier(file_size: u64, params: &CompactionParams) -> Option<u32> {
    if params.tier_base_size == 0 || params.tier_fanout < 2 || params.target_file_size == 0 {
        return None;
    }
    if file_size >= params.target_file_size {
        return None;
    }
    if file_size < params.tier_base_size {
        return Some(0);
    }
    let mut lower = params.tier_base_size;
    let mut tier = 1u32;
    loop {
        let upper = lower.saturating_mul(u64::from(params.tier_fanout));
        if upper <= lower {
            return Some(tier);
        }
        if file_size < upper {
            return Some(tier);
        }
        lower = upper;
        tier = tier.saturating_add(1);
    }
}

fn params_are_selectable(params: &CompactionParams) -> bool {
    params.tier_base_size > 0
        && params.tier_fanout >= 2
        && params.target_file_size > 0
        && params.min_merge_count >= 2
        && params.max_merge_count >= params.min_merge_count
}

/// 在当前 Snapshot 的列存数据文件中选出下一组应合并的文件。
///
/// 按 `(bucket, tier, schema_version)` 分组，只在同一版本内取最旧一组。
/// 多个分组同时达标时，先较低档，再较小的 `bucket_id`；同一档、同一 bucket
/// 下多个版本同时达标时，按较小的 `schema_version` 取（确定性次序）。
/// 一组内按 `created_ms`、其次路径取最老的一组。每次只选一组。
/// 参数不在合法范围内时返回 `None`（防御；启动校验由后续片接入）。
pub fn select_compaction_group(
    files: &[CompactionCandidate],
    params: &CompactionParams,
) -> Option<CompactionGroup> {
    if !params_are_selectable(params) {
        return None;
    }
    let mut grouped: BTreeMap<(u32, u32, u32), Vec<&CompactionCandidate>> = BTreeMap::new();
    for candidate in files {
        let Some(tier) = size_tier(candidate.file.file_size, params) else {
            continue;
        };
        grouped
            .entry((tier, candidate.file.bucket_id, candidate.schema_version))
            .or_default()
            .push(candidate);
    }
    for ((tier, bucket_id, schema_version), mut members) in grouped {
        if u32::try_from(members.len()).unwrap_or(u32::MAX) < params.min_merge_count {
            continue;
        }
        members.sort_by(|left, right| {
            left.file
                .created_ms
                .cmp(&right.file.created_ms)
                .then(left.file.path.cmp(&right.file.path))
        });
        let take = members.len().min(params.max_merge_count as usize);
        let files = members
            .into_iter()
            .take(take)
            .map(|candidate| candidate.file.clone())
            .collect();
        return Some(CompactionGroup {
            bucket_id,
            tier,
            schema_version,
            files,
        });
    }
    None
}

/// 从已解析 Snapshot 中收集 `ColumnSegment` 数据文件，并带上所属 Manifest 的
/// `schema_version`。
pub fn columnar_data_files(resolved: &ResolvedSnapshot) -> Vec<CompactionCandidate> {
    resolved
        .manifests
        .iter()
        .filter(|manifest| manifest.kind == ManifestKind::ColumnSegment)
        .flat_map(|manifest| {
            manifest
                .files
                .iter()
                .cloned()
                .map(|file| CompactionCandidate {
                    schema_version: manifest.schema_version,
                    file,
                })
        })
        .collect()
}

/// 活跃 RowSegment 数达到该阈值时触发行存 Compaction（模块内常量，不新增配置键）。
pub const ROW_COMPACTION_MIN_SEGMENTS: usize = 2;
/// 活跃 PkIndex 文件数达到该阈值时触发行存 Compaction（覆盖墓碑增量段）。
pub const ROW_COMPACTION_MIN_PK_INDEXES: usize = 2;

/// 收集 Snapshot 中全部 \`RowSegment\` 文件（按 Manifest 顺序）。
pub fn row_segment_files(resolved: &ResolvedSnapshot) -> Vec<DataFileEntry> {
    resolved
        .manifests
        .iter()
        .filter(|manifest| manifest.kind == ManifestKind::RowSegment)
        .flat_map(|manifest| manifest.files.iter().cloned())
        .collect()
}

/// 收集 Snapshot 中全部 \`PkIndex\` 文件（按 Manifest 顺序）。
pub fn pk_index_files(resolved: &ResolvedSnapshot) -> Vec<DataFileEntry> {
    resolved
        .manifests
        .iter()
        .filter(|manifest| manifest.kind == ManifestKind::PkIndex)
        .flat_map(|manifest| manifest.files.iter().cloned())
        .collect()
}

/// 行存 Compaction 输入选择：某个 bucket 内的 RowSegment 数或 PkIndex 数达到阈值时
/// 返回全部 RowSegment + PkIndex。
///
/// S1-F2 起行存按 bucket 切分 RowSegment，Compaction 按 bucket 分别归并，每个 bucket
/// 输出一份 RowSegment。若仍按全表段数判断，分桶后一次 Compaction 结束时往往仍有多个
/// bucket 的段，选择器会一直认为需要 Compaction，维护任务无法收敛（`start_data_compaction`
/// 不再返回 NotNeeded）。因此段数阈值改为按 bucket 统计：同一 `bucket_id` 下的段数达到
/// `ROW_COMPACTION_MIN_SEGMENTS` 才触发。手工 `_compact` / `ADMIN COMPACT TABLE` 与后台
/// 维护共用此选择；未达阈值返回 `None`。
pub fn select_row_compaction_files(resolved: &ResolvedSnapshot) -> Option<Vec<DataFileEntry>> {
    let segments = row_segment_files(resolved);
    let indexes = pk_index_files(resolved);
    let mut per_bucket: BTreeMap<u32, usize> = BTreeMap::new();
    for file in &segments {
        *per_bucket.entry(file.bucket_id).or_default() += 1;
    }
    let bucket_needs_merge = per_bucket
        .values()
        .any(|&count| count >= ROW_COMPACTION_MIN_SEGMENTS);
    if !bucket_needs_merge && indexes.len() < ROW_COMPACTION_MIN_PK_INDEXES {
        return None;
    }
    let mut files = segments;
    files.extend(indexes);
    Some(files)
}

/// 一份 Compaction 提交要替换的旧 Manifest 与需要保留的文件条目。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionReplacePlan {
    /// 将从 Snapshot 中整体移除的旧 Manifest 路径。
    pub remove: Vec<String>,
    /// 被替换 Manifest 的 schema 版本；要求全部相同。
    pub schema_version: u32,
    /// 这些旧 Manifest 中未被合并的文件条目。
    pub kept: Vec<DataFileEntry>,
}

/// 找出含有被合并文件的 Manifest，并收集其中未被合并的条目。
///
/// 这些旧 Manifest 将整体从 Snapshot 中移除，未被合并的条目与新文件一起
/// 写入一份新 Manifest（存储设计 §6.5 (a) 提交规则）。
pub fn plan_compaction_replace(
    resolved: &ResolvedSnapshot,
    selected: &[DataFileEntry],
) -> Result<CompactionReplacePlan> {
    if resolved.snapshot.manifests.len() != resolved.manifests.len() {
        return Err(Error::internal(
            "resolved snapshot manifests are inconsistent",
        ));
    }
    let selected_paths: BTreeSet<&str> = selected.iter().map(|file| file.path.as_str()).collect();
    if selected_paths.len() != selected.len() {
        return Err(Error::internal(
            "compaction input contains duplicate file paths",
        ));
    }
    let mut remove = Vec::new();
    let mut kept = Vec::new();
    let mut hits_by_path: BTreeMap<&str, usize> = BTreeMap::new();
    let mut schema_version = None;
    for (reference, manifest) in resolved
        .snapshot
        .manifests
        .iter()
        .zip(resolved.manifests.iter())
    {
        let mut hits = 0usize;
        for file in &manifest.files {
            if let Some(path) = selected_paths.get(file.path.as_str()) {
                *hits_by_path.entry(path).or_default() += 1;
                hits += 1;
            }
        }
        if hits == 0 {
            continue;
        }
        match schema_version {
            None => schema_version = Some(manifest.schema_version),
            Some(version) if version != manifest.schema_version => {
                return Err(Error::internal(
                    "cannot compact manifests of different schema versions",
                ));
            }
            Some(_) => {}
        }
        remove.push(reference.path.clone());
        kept.extend(
            manifest
                .files
                .iter()
                .filter(|file| !selected_paths.contains(file.path.as_str()))
                .cloned(),
        );
    }
    // 每个输入文件必须在 Snapshot 中恰好出现一次。
    if hits_by_path.len() != selected_paths.len() || hits_by_path.values().any(|&n| n != 1) {
        return Err(Error::internal(
            "compaction input is not present exactly once in the snapshot",
        ));
    }
    if remove.is_empty() {
        return Err(Error::internal("compaction did not touch any manifest"));
    }
    Ok(CompactionReplacePlan {
        remove,
        schema_version: schema_version.unwrap_or(0),
        kept,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SegmentFormatId;
    use ferrolap_common::ColumnId;
    use ferrolap_types::BUCKET_SCHEME_V1;

    fn params() -> CompactionParams {
        CompactionParams {
            target_file_size: 256 * 1024 * 1024,
            tier_base_size: 16 * 1024 * 1024,
            tier_fanout: 4,
            min_merge_count: 4,
            max_merge_count: 16,
        }
    }

    fn entry(path: &str, bucket: u32, size: u64, created_ms: i64) -> DataFileEntry {
        DataFileEntry {
            path: path.to_owned(),
            format: SegmentFormatId::MemIpc,
            bucket_id: bucket,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: 1,
            file_size: size,
            footer_size: 0,
            created_ms,
            columns: Vec::new(),
            sort_key: vec![ColumnId(1)],
            deletion_vector: None,
        }
    }

    fn cand(path: &str, bucket: u32, size: u64, created_ms: i64) -> CompactionCandidate {
        cand_v(path, bucket, size, created_ms, 1)
    }

    fn cand_v(
        path: &str,
        bucket: u32,
        size: u64,
        created_ms: i64,
        schema_version: u32,
    ) -> CompactionCandidate {
        CompactionCandidate {
            schema_version,
            file: entry(path, bucket, size, created_ms),
        }
    }

    #[test]
    fn under_base_is_tier_zero_and_target_is_skipped() {
        let p = params();
        assert_eq!(size_tier(0, &p), Some(0));
        assert_eq!(size_tier(p.tier_base_size - 1, &p), Some(0));
        assert_eq!(size_tier(p.tier_base_size, &p), Some(1));
        assert_eq!(size_tier(64 * 1024 * 1024 - 1, &p), Some(1));
        assert_eq!(size_tier(64 * 1024 * 1024, &p), Some(2));
        assert_eq!(size_tier(p.target_file_size - 1, &p), Some(2));
        assert_eq!(size_tier(p.target_file_size, &p), None);
        assert_eq!(size_tier(p.target_file_size + 10, &p), None);
    }

    #[test]
    fn no_group_until_min_merge_count() {
        let p = params();
        let files: Vec<_> = (0..3).map(|i| cand(&format!("f{i}"), 0, 100, i)).collect();
        assert!(select_compaction_group(&files, &p).is_none());
    }

    #[test]
    fn picks_oldest_in_tier_up_to_max() {
        let mut p = params();
        p.max_merge_count = 4;
        let files = vec![
            cand("newer", 0, 100, 50),
            cand("old-a", 0, 100, 10),
            cand("old-c", 0, 100, 30),
            cand("old-b", 0, 100, 20),
            cand("oldest", 0, 100, 5),
            cand("target", 0, p.target_file_size, 1),
        ];
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.bucket_id, 0);
        assert_eq!(group.tier, 0);
        assert_eq!(group.schema_version, 1);
        let paths: Vec<_> = group.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["oldest", "old-a", "old-b", "old-c"]);
    }

    #[test]
    fn equal_created_ms_breaks_ties_by_path() {
        let p = params();
        let files = vec![
            cand("c", 0, 100, 10),
            cand("a", 0, 100, 10),
            cand("d", 0, 100, 10),
            cand("b", 0, 100, 10),
        ];
        let group = select_compaction_group(&files, &p).unwrap();
        let paths: Vec<_> = group.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["a", "b", "c", "d"]);
    }

    #[test]
    fn same_tier_prefers_smaller_bucket() {
        let p = params();
        let mut files = Vec::new();
        for i in 0..4 {
            files.push(cand(&format!("b1-{i}"), 1, 100, i));
        }
        for i in 0..4 {
            files.push(cand(&format!("b0-{i}"), 0, 100, 100 + i));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.tier, 0);
        assert_eq!(group.bucket_id, 0);
        assert!(group.files.iter().all(|f| f.bucket_id == 0));
    }

    #[test]
    fn lower_tier_wins_over_smaller_bucket() {
        let p = params();
        let mut files = Vec::new();
        // bucket 0 只有较高档达标，bucket 1 有较低档达标：先较低档。
        for i in 0..4 {
            files.push(cand(&format!("high-{i}"), 0, p.tier_base_size, i));
        }
        for i in 0..4 {
            files.push(cand(&format!("low-{i}"), 1, 100, 100 + i));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.tier, 0);
        assert_eq!(group.bucket_id, 1);
        assert!(group.files.iter().all(|f| f.bucket_id == 1));
    }

    #[test]
    fn same_bucket_prefers_lower_tier() {
        let p = params();
        let mut files = Vec::new();
        for i in 0..4 {
            files.push(cand(&format!("t1-{i}"), 0, p.tier_base_size, i));
        }
        for i in 0..4 {
            files.push(cand(&format!("t0-{i}"), 0, 100, 100 + i));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.bucket_id, 0);
        assert_eq!(group.tier, 0);
        assert!(group.files.iter().all(|f| f.file_size == 100));
    }

    #[test]
    fn at_target_files_do_not_fill_a_tier() {
        let p = params();
        let files = vec![
            cand("a", 0, p.target_file_size, 1),
            cand("b", 0, p.target_file_size, 2),
            cand("c", 0, p.target_file_size, 3),
            cand("d", 0, p.target_file_size, 4),
            cand("small", 0, 100, 5),
        ];
        assert!(select_compaction_group(&files, &p).is_none());
    }

    fn resolved(manifests: Vec<(&str, u32, Vec<DataFileEntry>)>) -> ResolvedSnapshot {
        let refs = manifests
            .iter()
            .map(|(path, _, files)| crate::ManifestRef {
                path: (*path).to_owned(),
                kind: ManifestKind::ColumnSegment,
                added_in_version: crate::Version(1),
                num_files: files.len() as u32,
                num_rows: files.len() as u64,
                bytes: files.iter().map(|f| f.file_size).sum(),
                buckets: vec![0],
                column_ranges: Vec::new(),
                columns: Vec::new(),
            })
            .collect();
        let decoded = manifests
            .into_iter()
            .map(|(_, schema_version, files)| crate::Manifest {
                format_version: 1,
                manifest_id: uuid::Uuid::nil(),
                table_id: ferrolap_common::TableId(1),
                schema_version,
                kind: ManifestKind::ColumnSegment,
                created_by: crate::ManifestOrigin::Compaction,
                files,
            })
            .collect();
        ResolvedSnapshot {
            snapshot_path: "s".to_owned(),
            data_epoch: 0,
            snapshot: crate::Snapshot {
                format_version: 1,
                snapshot_id: uuid::Uuid::nil(),
                table_id: ferrolap_common::TableId(1),
                version: crate::Version(1),
                parent_version: None,
                parent_path: None,
                schema_version: 1,
                timestamp_ms: 0,
                operation: crate::SnapshotOp::Create,
                manifests: refs,
                summary: crate::TableSummary {
                    num_rows: 0,
                    bytes: 0,
                    num_files: 0,
                    num_manifests: 0,
                    columns: Vec::new(),
                },
                properties: Default::default(),
            },
            manifests: decoded,
        }
    }

    #[test]
    fn replace_plan_removes_touched_manifests_and_keeps_the_rest() {
        let snapshot = resolved(vec![
            ("m1", 1, vec![entry("a", 0, 1, 1), entry("b", 0, 1, 2)]),
            ("m2", 1, vec![entry("c", 0, 1, 3)]),
            ("m3", 1, vec![entry("d", 0, 1, 4)]),
        ]);
        let selected = vec![entry("a", 0, 1, 1), entry("c", 0, 1, 3)];
        let plan = plan_compaction_replace(&snapshot, &selected).unwrap();
        assert_eq!(plan.remove, ["m1", "m2"]);
        assert_eq!(plan.schema_version, 1);
        let kept: Vec<_> = plan.kept.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(kept, ["b"]);
        assert_eq!(columnar_data_files(&snapshot).len(), 4);
    }

    #[test]
    fn replace_plan_rejects_missing_or_duplicate_inputs() {
        let snapshot = resolved(vec![("m1", 1, vec![entry("a", 0, 1, 1)])]);
        let missing = plan_compaction_replace(&snapshot, &[entry("zz", 0, 1, 1)]).unwrap_err();
        assert_eq!(missing.kind(), &ferrolap_common::ErrorKind::Internal);
        let dup = plan_compaction_replace(&snapshot, &[entry("a", 0, 1, 1), entry("a", 0, 1, 1)])
            .unwrap_err();
        assert_eq!(dup.kind(), &ferrolap_common::ErrorKind::Internal);
    }

    #[test]
    fn replace_plan_rejects_duplicates_masking_a_missing_input() {
        let snapshot = resolved(vec![
            ("m1", 1, vec![entry("a", 0, 1, 1)]),
            ("m2", 1, vec![entry("a", 0, 1, 1)]),
        ]);
        let err = plan_compaction_replace(&snapshot, &[entry("a", 0, 1, 1), entry("b", 0, 1, 2)])
            .unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
        let err = plan_compaction_replace(&snapshot, &[entry("a", 0, 1, 1)]).unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
    }

    #[test]
    fn replace_plan_rejects_mixed_schema_versions() {
        let snapshot = resolved(vec![
            ("m1", 1, vec![entry("a", 0, 1, 1)]),
            ("m2", 2, vec![entry("b", 0, 1, 2)]),
        ]);
        let err = plan_compaction_replace(&snapshot, &[entry("a", 0, 1, 1), entry("b", 0, 1, 2)])
            .unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
    }

    #[test]
    fn smaller_schema_version_wins_when_same_tier_and_bucket_both_qualify() {
        let p = params();
        let mut files = Vec::new();
        for i in 0..4 {
            files.push(cand_v(&format!("v2-{i}"), 0, 100, i, 2));
        }
        for i in 0..4 {
            files.push(cand_v(&format!("v1-{i}"), 0, 100, 10 + i, 1));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.schema_version, 1);
        assert!(group.files.iter().all(|f| f.path.starts_with("v1-")));
    }

    #[test]
    fn select_stays_within_one_schema_version() {
        let p = params();
        let mut files = Vec::new();
        for i in 0..3 {
            files.push(cand_v(&format!("v1-{i}"), 0, 100, i, 1));
        }
        for i in 0..4 {
            files.push(cand_v(&format!("v2-{i}"), 0, 100, 10 + i, 2));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.schema_version, 2);
        assert_eq!(group.files.len(), 4);
        assert!(group.files.iter().all(|f| f.path.starts_with("v2-")));

        let snapshot = resolved(vec![
            (
                "m1",
                1,
                (0..3)
                    .map(|i| entry(&format!("v1-{i}"), 0, 100, i))
                    .collect(),
            ),
            (
                "m2",
                2,
                (0..4)
                    .map(|i| entry(&format!("v2-{i}"), 0, 100, 10 + i))
                    .collect(),
            ),
        ]);
        let selected = select_compaction_group(&columnar_data_files(&snapshot), &p).unwrap();
        assert_eq!(selected.schema_version, 2);
        let plan = plan_compaction_replace(&snapshot, &selected.files).unwrap();
        assert_eq!(plan.schema_version, 2);
        assert_eq!(plan.remove, ["m2"]);
    }

    #[test]
    fn fanout_below_two_selects_nothing() {
        let mut p = params();
        p.tier_fanout = 1;
        assert_eq!(size_tier(100, &p), None);
        assert_eq!(size_tier(p.tier_base_size, &p), None);
        let files: Vec<_> = (0..8)
            .map(|i| cand(&format!("f{i}"), 0, p.tier_base_size + 1, i))
            .collect();
        assert!(select_compaction_group(&files, &p).is_none());
        p.tier_fanout = 0;
        assert_eq!(size_tier(100, &p), None);
    }

    #[test]
    fn invalid_counts_and_zero_sizes_select_nothing() {
        let files: Vec<_> = (0..8).map(|i| cand(&format!("f{i}"), 0, 100, i)).collect();
        let mut p = params();
        p.min_merge_count = 1;
        assert!(select_compaction_group(&files, &p).is_none());
        let mut p = params();
        p.max_merge_count = 2;
        assert!(select_compaction_group(&files, &p).is_none());
        let mut p = params();
        p.tier_base_size = 0;
        assert_eq!(size_tier(100, &p), None);
        assert!(select_compaction_group(&files, &p).is_none());
        let mut p = params();
        p.target_file_size = 0;
        assert_eq!(size_tier(100, &p), None);
        assert!(select_compaction_group(&files, &p).is_none());
    }

    #[test]
    fn counts_do_not_add_up_across_tiers_or_buckets() {
        let p = params();
        let files = vec![
            cand("t0-a", 0, 100, 1),
            cand("t0-b", 0, 100, 2),
            cand("t1-a", 0, p.tier_base_size, 3),
            cand("t1-b", 0, p.tier_base_size, 4),
            cand("b1-a", 1, 100, 5),
            cand("b1-b", 1, 100, 6),
        ];
        assert!(select_compaction_group(&files, &p).is_none());
    }

    #[test]
    fn huge_sizes_do_not_overflow() {
        let p = CompactionParams {
            target_file_size: u64::MAX,
            tier_base_size: 1 << 62,
            tier_fanout: 4,
            min_merge_count: 4,
            max_merge_count: 16,
        };
        assert_eq!(size_tier((1 << 62) - 1, &p), Some(0));
        assert_eq!(size_tier(1 << 62, &p), Some(1));
        assert_eq!(size_tier(u64::MAX - 1, &p), Some(1));
        assert_eq!(size_tier(u64::MAX, &p), None);
    }
}
