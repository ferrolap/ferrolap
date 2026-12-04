//! 数据 Compaction 的 size-tiered 选择（存储设计 §6.5 (a)）。
//!
//! 当某一 bucket 的某一层文件数不少于 `min_merge_count` 时，选出该层最老
//! 的一组（至多 `max_merge_count` 个）。大小已达 `target_file_size` 的文件
//! 不参与。提交由调用方以 [`CommitOp::Replace`](crate::CommitOp::Replace) 发出。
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

/// 一次合并所选的同一 bucket、同一层文件（按从旧到新排列）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionGroup {
    /// 被合并文件所属的 bucket。
    pub bucket_id: u32,
    /// 所在层号（见 [`size_tier`]）。
    pub tier: u32,
    /// 按从旧到新排列的输入文件，数量不超过 `max_merge_count`。
    pub files: Vec<DataFileEntry>,
}

/// 为文件分配层号。已达 `target_file_size` 的文件返回 `None`。
///
/// §6.5 (a) 写明第 i 层为 `[base × fanout^i, base × fanout^(i+1))`，未规定
/// 小于 `base` 的文件如何分层。本函数把 `[0, base)` 作为第 0 层，其后各层
/// 按该公式后移一层（文档中的 i=0 对应本函数的第 1 层），使单行写入产生的
/// 小文件也具备合并资格；能否满足开启后不触发 `max_files_per_table` 的验收，
/// 还取决于后续调度与归并写入。该口径待设计确认。
///
/// `tier_fanout < 2` 时公式各层为空区间，本函数一律返回 `None`（不选任何文件）。
pub fn size_tier(file_size: u64, params: &CompactionParams) -> Option<u32> {
    if params.tier_base_size == 0 || params.tier_fanout < 2 {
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

/// 在当前 Snapshot 的列存数据文件中选出下一组应合并的文件。
///
/// 按 bucket 独立进行。多个 bucket 或层同时满足阈值时，先较小的
/// `bucket_id`，再较矮的层。一层内按 `created_ms`、其次路径取最老的一组。
pub fn select_compaction_group(
    files: &[DataFileEntry],
    params: &CompactionParams,
) -> Option<CompactionGroup> {
    if params.min_merge_count < 2 || params.max_merge_count < params.min_merge_count {
        return None;
    }
    let mut grouped: BTreeMap<(u32, u32), Vec<&DataFileEntry>> = BTreeMap::new();
    for file in files {
        let Some(tier) = size_tier(file.file_size, params) else {
            continue;
        };
        grouped
            .entry((file.bucket_id, tier))
            .or_default()
            .push(file);
    }
    for ((bucket_id, tier), mut members) in grouped {
        if u32::try_from(members.len()).unwrap_or(u32::MAX) < params.min_merge_count {
            continue;
        }
        members.sort_by(|left, right| {
            left.created_ms
                .cmp(&right.created_ms)
                .then(left.path.cmp(&right.path))
        });
        let take = members.len().min(params.max_merge_count as usize);
        let files = members.into_iter().take(take).cloned().collect();
        return Some(CompactionGroup {
            bucket_id,
            tier,
            files,
        });
    }
    None
}

/// 从已解析 Snapshot 中收集 `ColumnSegment` 数据文件。
pub fn columnar_data_files(resolved: &ResolvedSnapshot) -> Vec<DataFileEntry> {
    resolved
        .manifests
        .iter()
        .filter(|manifest| manifest.kind == ManifestKind::ColumnSegment)
        .flat_map(|manifest| manifest.files.iter().cloned())
        .collect()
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

    fn file(path: &str, bucket: u32, size: u64, created_ms: i64) -> DataFileEntry {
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
        let files: Vec<_> = (0..3).map(|i| file(&format!("f{i}"), 0, 100, i)).collect();
        assert!(select_compaction_group(&files, &p).is_none());
    }

    #[test]
    fn picks_oldest_in_tier_up_to_max() {
        let mut p = params();
        p.max_merge_count = 4;
        let files = vec![
            file("newer", 0, 100, 50),
            file("old-a", 0, 100, 10),
            file("old-c", 0, 100, 30),
            file("old-b", 0, 100, 20),
            file("oldest", 0, 100, 5),
            file("target", 0, p.target_file_size, 1),
        ];
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.bucket_id, 0);
        assert_eq!(group.tier, 0);
        let paths: Vec<_> = group.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["oldest", "old-a", "old-b", "old-c"]);
    }

    #[test]
    fn buckets_are_independent_and_smaller_bucket_wins() {
        let p = params();
        let mut files = Vec::new();
        for i in 0..4 {
            files.push(file(&format!("b1-{i}"), 1, 100, i));
        }
        for i in 0..4 {
            files.push(file(&format!("b0-{i}"), 0, 100, 100 + i));
        }
        let group = select_compaction_group(&files, &p).unwrap();
        assert_eq!(group.bucket_id, 0);
        assert!(group.files.iter().all(|f| f.bucket_id == 0));
    }

    #[test]
    fn at_target_files_do_not_fill_a_tier() {
        let p = params();
        let files = vec![
            file("a", 0, p.target_file_size, 1),
            file("b", 0, p.target_file_size, 2),
            file("c", 0, p.target_file_size, 3),
            file("d", 0, p.target_file_size, 4),
            file("small", 0, 100, 5),
        ];
        assert!(select_compaction_group(&files, &p).is_none());
    }
    fn resolved(manifests: Vec<(&str, Vec<DataFileEntry>)>) -> ResolvedSnapshot {
        let refs = manifests
            .iter()
            .map(|(path, files)| crate::ManifestRef {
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
            .map(|(_, files)| crate::Manifest {
                format_version: 1,
                manifest_id: uuid::Uuid::nil(),
                table_id: ferrolap_common::TableId(1),
                schema_version: 1,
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
            ("m1", vec![file("a", 0, 1, 1), file("b", 0, 1, 2)]),
            ("m2", vec![file("c", 0, 1, 3)]),
            ("m3", vec![file("d", 0, 1, 4)]),
        ]);
        let selected = vec![file("a", 0, 1, 1), file("c", 0, 1, 3)];
        let plan = plan_compaction_replace(&snapshot, &selected).unwrap();
        assert_eq!(plan.remove, ["m1", "m2"]);
        assert_eq!(plan.schema_version, 1);
        let kept: Vec<_> = plan.kept.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(kept, ["b"]);
        assert_eq!(columnar_data_files(&snapshot).len(), 4);
    }

    #[test]
    fn replace_plan_rejects_missing_or_duplicate_inputs() {
        let snapshot = resolved(vec![("m1", vec![file("a", 0, 1, 1)])]);
        let missing = plan_compaction_replace(&snapshot, &[file("zz", 0, 1, 1)]).unwrap_err();
        assert_eq!(missing.kind(), &ferrolap_common::ErrorKind::Internal);
        let dup = plan_compaction_replace(&snapshot, &[file("a", 0, 1, 1), file("a", 0, 1, 1)])
            .unwrap_err();
        assert_eq!(dup.kind(), &ferrolap_common::ErrorKind::Internal);
    }

    #[test]
    fn invalid_counts_select_nothing() {
        let mut p = params();
        p.min_merge_count = 1;
        let files: Vec<_> = (0..8).map(|i| file(&format!("f{i}"), 0, 100, i)).collect();
        assert!(select_compaction_group(&files, &p).is_none());
        let mut p = params();
        p.max_merge_count = 2;
        assert!(select_compaction_group(&files, &p).is_none());
    }
    #[test]
    fn replace_plan_rejects_duplicates_masking_a_missing_input() {
        // 两份 Manifest 各含一次 a，缺少 b：命中总数为 2，但输入不齐全。
        let snapshot = resolved(vec![
            ("m1", vec![file("a", 0, 1, 1)]),
            ("m2", vec![file("a", 0, 1, 1)]),
        ]);
        let err = plan_compaction_replace(&snapshot, &[file("a", 0, 1, 1), file("b", 0, 1, 2)])
            .unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
        let err = plan_compaction_replace(&snapshot, &[file("a", 0, 1, 1)]).unwrap_err();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Internal);
    }

    #[test]
    fn fanout_below_two_selects_nothing() {
        let mut p = params();
        p.tier_fanout = 1;
        assert_eq!(size_tier(100, &p), None);
        assert_eq!(size_tier(p.tier_base_size, &p), None);
        let files: Vec<_> = (0..8)
            .map(|i| file(&format!("f{i}"), 0, p.tier_base_size + 1, i))
            .collect();
        assert!(select_compaction_group(&files, &p).is_none());
        p.tier_fanout = 0;
        assert_eq!(size_tier(100, &p), None);
    }

    #[test]
    fn counts_do_not_add_up_across_tiers_or_buckets() {
        let p = params();
        // 同一 bucket 跨层各 2 个、同一层跨 bucket 各 2 个，都不足 4 个。
        let files = vec![
            file("t0-a", 0, 100, 1),
            file("t0-b", 0, 100, 2),
            file("t1-a", 0, p.tier_base_size, 3),
            file("t1-b", 0, p.tier_base_size, 4),
            file("b1-a", 1, 100, 5),
            file("b1-b", 1, 100, 6),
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
