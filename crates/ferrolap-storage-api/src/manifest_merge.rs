//! Manifest 合并的选择与写新 Manifest（存储设计 §6.5 (b)）。
//!
//! 当前 Snapshot 的 Manifest 数超过 `max_manifests` 时，从同一
//! [`ManifestKind`] 中选出较小的若干个，只改写元数据、不读写数据文件。
//! 提交走 [`CommitOp::Replace`]；冲突放弃由调用方处理。

use ferrolap_common::{Error, Result, TableId, TxnId};

use crate::mem_commit::{put_object, read_manifest};
use crate::{
    CommitOp, DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin,
    ManifestRef, PendingCommit, TableHead, WriteStats, encode_manifest, new_file_id,
    prefix_from_snapshot_path,
};

/// 当 Manifest 数超过上限时，从同一 `ManifestKind` 中选出较小的若干个以便合并成一份。
///
/// 选择规则落实 §6.5 (b)「把其中较小的若干个 Manifest 合并成一个」：
/// - 不超过上限则不选；
/// - 不得跨 `ManifestKind`；优先处理份数最多的 kind（份数相同则按 kind 判别序）；
/// - 「较小」按 `bytes`、其次 `num_files`、再按路径排序；
/// - 「若干个」至少 2 份，且一次选出的数量使本次合并后总数可以回到上限以内
///   （`k = min(该 kind 份数, 当前总数 - max_manifests + 1)`）；若单一 kind
///   不够压回上限，先合并该 kind 的全部（≥2）份，由调用方再次检查。
///
/// 返回值保持它们在输入切片中的相对顺序，以便拼接文件条目时稳定。
pub fn select_manifests_to_merge(
    manifests: &[ManifestRef],
    max_manifests: u32,
) -> Option<Vec<ManifestRef>> {
    let total = u32::try_from(manifests.len()).ok()?;
    if max_manifests == 0 || total <= max_manifests {
        return None;
    }
    let overflow = total - max_manifests + 1; // 至少合并这么多份才能在一次「合成为一」后回到上限内
    let mut kinds: Vec<ManifestKind> = manifests.iter().map(|item| item.kind).collect();
    kinds.sort_by_key(kind_rank);
    kinds.dedup();
    kinds.sort_by_key(|kind| {
        let count = manifests.iter().filter(|item| item.kind == *kind).count();
        (std::cmp::Reverse(count), kind_rank(kind))
    });
    for kind in kinds {
        let mut members: Vec<(usize, &ManifestRef)> = manifests
            .iter()
            .enumerate()
            .filter(|(_, item)| item.kind == kind)
            .collect();
        if members.len() < 2 {
            continue;
        }
        members.sort_by(|(_, left), (_, right)| {
            left.bytes
                .cmp(&right.bytes)
                .then(left.num_files.cmp(&right.num_files))
                .then(left.path.cmp(&right.path))
        });
        let take = (overflow as usize).clamp(2, members.len());
        let mut chosen: Vec<(usize, ManifestRef)> = members
            .into_iter()
            .take(take)
            .map(|(index, item)| (index, item.clone()))
            .collect();
        chosen.sort_by_key(|(index, _)| *index);
        return Some(chosen.into_iter().map(|(_, item)| item).collect());
    }
    None
}

fn kind_rank(kind: &ManifestKind) -> u8 {
    match kind {
        ManifestKind::ColumnSegment => 0,
        ManifestKind::RowSegment => 1,
        ManifestKind::PkIndex => 2,
    }
}

/// 读取并拼接将要合并的 Manifest 文件条目；不打开数据文件。
pub async fn concat_manifest_files(
    store: &dyn object_store::ObjectStore,
    table: TableId,
    selected: &[ManifestRef],
) -> Result<(ManifestKind, u32, Vec<DataFileEntry>)> {
    if selected.len() < 2 {
        return Err(Error::internal(
            "manifest merge requires at least two manifests",
        ));
    }
    let kind = selected[0].kind;
    if selected.iter().any(|item| item.kind != kind) {
        return Err(Error::internal(
            "manifest merge must not cross ManifestKind",
        ));
    }
    let mut files = Vec::new();
    let mut schema_version = None;
    for reference in selected {
        let manifest = read_manifest(store, table, reference).await?;
        if manifest.kind != kind {
            return Err(Error::internal(
                "manifest kind does not match its ManifestRef",
            ));
        }
        if manifest.table_id != table {
            return Err(Error::internal("manifest belongs to another table"));
        }
        match schema_version {
            None => schema_version = Some(manifest.schema_version),
            Some(version) if version != manifest.schema_version => {
                return Err(Error::internal(
                    "cannot merge manifests of different schema versions",
                ));
            }
            Some(_) => {}
        }
        files.extend(manifest.files);
    }
    Ok((kind, schema_version.unwrap_or(0), files))
}

/// 把合并后的文件清单一字写入新的不可变 Manifest 对象，返回路径与正文。
pub async fn write_merged_manifest(
    store: &dyn object_store::ObjectStore,
    table: TableId,
    snapshot_path: &str,
    schema_version: u32,
    kind: ManifestKind,
    files: Vec<DataFileEntry>,
) -> Result<(String, Manifest)> {
    let prefix = prefix_from_snapshot_path(snapshot_path)?;
    let manifest_id = new_file_id();
    let path = format!("{prefix}manifest/{manifest_id}.json");
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id,
        table_id: table,
        schema_version,
        kind,
        created_by: ManifestOrigin::ManifestMerge,
        files,
    };
    put_object(store, &path, encode_manifest(&manifest)?).await?;
    Ok((path, manifest))
}

/// 由已写出的新 Manifest 与被替换路径构造 `CommitOp::Replace` 的待提交记录。
pub fn replace_pending(
    txn: TxnId,
    head: &TableHead,
    schema_version: u32,
    remove: Vec<String>,
    add: Vec<ManifestRef>,
    stats: WriteStats,
) -> PendingCommit {
    PendingCommit {
        txn,
        base_version: head.version,
        expected_schema_version: schema_version,
        expected_data_epoch: head.data_epoch,
        op: CommitOp::Replace { remove, add },
        stats,
    }
}

/// 按被合并的 [`ManifestRef`] 汇总新引用的计数与分桶（列统计由调用方填入）。
pub fn aggregate_manifest_refs(selected: &[ManifestRef], path: String) -> ManifestRef {
    let mut buckets: Vec<u32> = selected
        .iter()
        .flat_map(|item| item.buckets.iter().copied())
        .collect();
    buckets.sort_unstable();
    buckets.dedup();
    ManifestRef {
        path,
        kind: selected[0].kind,
        added_in_version: selected[0].added_in_version,
        num_files: selected
            .iter()
            .map(|item| item.num_files)
            .fold(0, u32::saturating_add),
        num_rows: selected
            .iter()
            .map(|item| item.num_rows)
            .fold(0, u64::saturating_add),
        bytes: selected
            .iter()
            .map(|item| item.bytes)
            .fold(0, u64::saturating_add),
        buckets,
        column_ranges: Vec::new(),
        columns: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ManifestKind, Version};

    fn reference(path: &str, kind: ManifestKind, bytes: u64, files: u32) -> ManifestRef {
        ManifestRef {
            path: path.to_owned(),
            kind,
            added_in_version: Version(1),
            num_files: files,
            num_rows: u64::from(files),
            bytes,
            buckets: vec![0],
            column_ranges: Vec::new(),
            columns: Vec::new(),
        }
    }

    #[test]
    fn no_merge_when_at_or_below_limit() {
        let manifests = vec![
            reference("a", ManifestKind::ColumnSegment, 10, 1),
            reference("b", ManifestKind::ColumnSegment, 20, 1),
        ];
        assert!(select_manifests_to_merge(&manifests, 2).is_none());
        assert!(select_manifests_to_merge(&manifests, 8).is_none());
        assert!(select_manifests_to_merge(&[], 1).is_none());
    }

    #[test]
    fn picks_smallest_enough_to_return_within_limit() {
        let manifests = vec![
            reference("big", ManifestKind::ColumnSegment, 100, 4),
            reference("mid", ManifestKind::ColumnSegment, 50, 2),
            reference("tiny", ManifestKind::ColumnSegment, 10, 1),
            reference("small", ManifestKind::ColumnSegment, 20, 1),
        ];
        // 4 > 2，需要 k = 4 - 2 + 1 = 3，选最小的 tiny/small/mid，并保持原有顺序。
        let chosen = select_manifests_to_merge(&manifests, 2).unwrap();
        let paths: Vec<_> = chosen.iter().map(|item| item.path.as_str()).collect();
        assert_eq!(paths, ["mid", "tiny", "small"]);
    }

    #[test]
    fn does_not_cross_manifest_kind() {
        let manifests = vec![
            reference("c1", ManifestKind::ColumnSegment, 10, 1),
            reference("c2", ManifestKind::ColumnSegment, 11, 1),
            reference("c3", ManifestKind::ColumnSegment, 12, 1),
            reference("r1", ManifestKind::RowSegment, 1, 1),
            reference("r2", ManifestKind::RowSegment, 2, 1),
        ];
        // 总数 5 > 4，优先份数最多的 ColumnSegment；k = 2。
        let chosen = select_manifests_to_merge(&manifests, 4).unwrap();
        assert!(
            chosen
                .iter()
                .all(|item| item.kind == ManifestKind::ColumnSegment)
        );
        assert_eq!(chosen.len(), 2);
        let paths: Vec<_> = chosen.iter().map(|item| item.path.as_str()).collect();
        assert_eq!(paths, ["c1", "c2"]);
    }

    #[test]
    fn prefers_the_kind_with_more_members() {
        let manifests = vec![
            reference("c1", ManifestKind::ColumnSegment, 1, 1),
            reference("c2", ManifestKind::ColumnSegment, 2, 1),
            reference("r1", ManifestKind::RowSegment, 1, 1),
            reference("r2", ManifestKind::RowSegment, 1, 1),
            reference("r3", ManifestKind::RowSegment, 1, 1),
        ];
        let chosen = select_manifests_to_merge(&manifests, 4).unwrap();
        assert!(
            chosen
                .iter()
                .all(|item| item.kind == ManifestKind::RowSegment)
        );
        assert_eq!(chosen.len(), 2);
    }

    #[test]
    fn when_kind_count_exceeds_limit_lower_bound_is_kind_count() {
        // 三种 kind 各至少 2 份，总数超过上限；同 kind 合并不能压到 kind 数以下。
        let mut manifests = Vec::new();
        for i in 0..3 {
            manifests.push(reference(
                &format!("c{i}"),
                ManifestKind::ColumnSegment,
                10 + i,
                1,
            ));
        }
        for i in 0..2 {
            manifests.push(reference(
                &format!("r{i}"),
                ManifestKind::RowSegment,
                10 + i,
                1,
            ));
            manifests.push(reference(
                &format!("p{i}"),
                ManifestKind::PkIndex,
                10 + i,
                1,
            ));
        }
        // 3 + 2 + 2 = 7 > max=2；先合并份数最多的 ColumnSegment 的全部 3 份。
        let chosen = select_manifests_to_merge(&manifests, 2).unwrap();
        assert!(
            chosen
                .iter()
                .all(|item| item.kind == ManifestKind::ColumnSegment)
        );
        assert_eq!(chosen.len(), 3);

        // 模拟合并后：ColumnSegment 剩 1，RowSegment 2，PkIndex 2，总数 5。
        let after_first = vec![
            reference("c-merged", ManifestKind::ColumnSegment, 30, 3),
            reference("r0", ManifestKind::RowSegment, 10, 1),
            reference("r1", ManifestKind::RowSegment, 11, 1),
            reference("p0", ManifestKind::PkIndex, 10, 1),
            reference("p1", ManifestKind::PkIndex, 11, 1),
        ];
        let chosen = select_manifests_to_merge(&after_first, 2).unwrap();
        assert_eq!(chosen.len(), 2);
        assert!(
            chosen
                .iter()
                .all(|item| item.kind == ManifestKind::RowSegment)
                || chosen.iter().all(|item| item.kind == ManifestKind::PkIndex)
        );

        // 再合并后各 kind 剩 1 份，总数 = kind 数 = 3 > max=2，无法再同 kind 合并。
        let at_kind_floor = vec![
            reference("c-merged", ManifestKind::ColumnSegment, 30, 3),
            reference("r-merged", ManifestKind::RowSegment, 21, 2),
            reference("p-merged", ManifestKind::PkIndex, 21, 2),
        ];
        assert!(
            select_manifests_to_merge(&at_kind_floor, 2).is_none(),
            "同一快照的 kind 数超过上限时，同 kind 合并的理论下限为 kind 数"
        );
    }

    #[test]
    fn breaks_ties_by_bytes_then_files_then_path() {
        let manifests = vec![
            reference("z", ManifestKind::ColumnSegment, 10, 2),
            reference("a", ManifestKind::ColumnSegment, 10, 2),
            reference("m", ManifestKind::ColumnSegment, 10, 1),
            reference("b", ManifestKind::ColumnSegment, 5, 9),
        ];
        // 4 > 3，k=2；先按 bytes，再 num_files，再路径。
        let chosen = select_manifests_to_merge(&manifests, 3).unwrap();
        let paths: Vec<_> = chosen.iter().map(|item| item.path.as_str()).collect();
        assert_eq!(paths, ["m", "b"]);
    }
}
