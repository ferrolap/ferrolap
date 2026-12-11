//! 完整 S4 GC：快照过期、`Live(R)` 已发布孤儿、DROP / 无主前缀回收。
//!
//! 行为以存储设计 r3.21 §5.7、§7.4 为准。泄漏的 `#`+数字暂存仍由
//! [`crate::staging_gc`] 单独清理，不得计入本模块的 `Live(R)` 孤儿口径。
//! 删除按「先过期 Snapshot → 再非 Live Manifest → 最后非 Live 数据文件」
//! 的顺序逐个进行，并在两次删除之间让出执行权（限速原则，不新增配置门槛）。

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    KeyRange, MetaOp, MetaStore, OrphanTombstone, ReadOptions, TableDropMarker, TxnManager,
    decode_orphan_tombstone, decode_table_drop, drop_table_key, encode_orphan_tombstone,
    orphan_table_key, table_head_key, table_key, validate_storage_prefix,
};
use ferrolap_common::{Error, Result, TableId};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use uuid::Uuid;

use crate::create::uuid_v7_millis;
use crate::staging_gc::{
    LocalPrefixCleanup, LocalPrefixState, StagingOneResult, capture_parent_identities,
    capture_prefix_tree_identities, finalize_local_prefix, finalize_missing,
    is_replaced_directory_error, local_dir_flags_supported, parent_identities_still_match,
    prefix_matches_recorded_identity, prepare_local_prefix, staging_path_is_under_prefix,
    unlink_relative_nofollow, unlink_relative_nofollow_in,
};
use crate::storage_metrics::{TableGcGauge, TableGcMetrics};
use crate::{
    DurableLocalFileSystem, Snapshot, decode_manifest, decode_snapshot, decode_table_head,
    is_unpublished_staging_name, prefix_from_snapshot_path, should_collect_staged_orphan,
};

/// 查询固定 Snapshot 的内存注册表（存储设计 §5.7 / §9.2）。
///
/// 查询开始时登记、结束时注销；同一路径可被多个查询同时固定，按引用计数保留。
#[derive(Debug, Default)]
pub struct SnapshotPinRegistry {
    inner: Mutex<HashMap<(TableId, String), usize>>,
}

/// 查询期间持有的 Snapshot 固定守卫；丢弃时注销。
#[derive(Debug)]
pub struct SnapshotPinGuard {
    registry: std::sync::Arc<SnapshotPinRegistry>,
    table: TableId,
    path: String,
}

impl SnapshotPinRegistry {
    /// 空注册表。
    pub fn new() -> Self {
        Self::default()
    }

    /// 登记一个固定 Snapshot，返回在守卫丢弃时自动注销的句柄。
    pub fn pin(
        self: &std::sync::Arc<Self>,
        table: TableId,
        path: impl Into<String>,
    ) -> SnapshotPinGuard {
        let path = path.into();
        {
            let mut inner = self.lock();
            *inner.entry((table, path.clone())).or_insert(0) += 1;
        }
        SnapshotPinGuard {
            registry: std::sync::Arc::clone(self),
            table,
            path,
        }
    }

    /// 当前仍被至少一个查询固定的 Snapshot 路径。
    pub fn pinned_paths(&self, table: TableId) -> BTreeSet<String> {
        self.lock()
            .iter()
            .filter_map(|((id, path), count)| {
                if *id == table && *count > 0 {
                    Some(path.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(TableId, String), usize>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for SnapshotPinGuard {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        let key = (self.table, self.path.clone());
        if let Some(count) = inner.get_mut(&key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inner.remove(&key);
            }
        }
    }
}

/// 一轮按表 GC 的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableGcStats {
    /// 本轮实际处理的表数（跳过的不计）。
    pub tables_processed: usize,
    /// 因读不到 MetaStore / 当前 Snapshot 等原因跳过的表数。
    pub tables_skipped: usize,
    /// 删除成功的表对象数。不含错误明细。
    pub deleted: usize,
    /// 删除表对象失败的次数。不含错误明细。
    pub delete_failures: usize,
    /// 本轮删除的 Stream Load 错误明细数。
    pub load_error_logs_deleted: usize,
    /// 本轮删除错误明细失败的次数。
    pub load_error_logs_delete_failures: usize,
}

/// DROP 前缀回收一轮的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DropGcStats {
    /// 扫描到的 `g/drop/` 项。
    pub scanned: usize,
    /// 因尚未超过 `snapshot_retention` 而保留的项。
    pub retained: usize,
    /// 前缀已删净并移除墓碑的项。
    pub completed: usize,
    /// 已开始删除但未删净、留待重试的项。
    pub incomplete: usize,
    /// 读不到记录或删除失败而跳过的项。
    pub skipped: usize,
}

/// 无主表前缀回收一轮的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnownedPrefixGcStats {
    /// 列举到的表级前缀数。
    pub listed_prefixes: usize,
    /// 通过年龄筛选且不在 catalog / `g/drop/` 的候选数。
    pub candidates: usize,
    /// 墓碑批次成功并完成本轮删除的前缀数。
    pub deleted: usize,
    /// 墓碑已在、本轮继续删前缀的项。
    pub resumed: usize,
    /// 与并发建表冲突或批次失败而放弃、未删对象的项。
    pub conflicts: usize,
    /// 读 MetaStore 失败或本轮整体跳过。
    pub skipped: bool,
}

/// 一次 S4 按表 / DROP 运行所用的依赖与时钟参数。
pub struct GcContext<'a> {
    /// 对象存储。
    pub objects: &'a dyn ObjectStore,
    /// MetaStore。
    pub metadata: &'a dyn MetaStore,
    /// 事务管理器，用于 `oldest_active_start` 与 `prepared_manifests`。
    pub transactions: &'a dyn TxnManager,
    /// 查询固定的 Snapshot 注册表。
    pub pins: &'a SnapshotPinRegistry,
    /// 本轮墙钟。
    pub now: SystemTime,
    /// `snapshot_retention`。
    pub retention: Duration,
    /// `orphan_grace_period`。
    pub grace: Duration,
    /// `gc_clock_skew_margin`。
    pub margin: Duration,
    /// 可选的按表指标；刮取路径不得使用本上下文去加载 Snapshot。
    pub metrics: Option<&'a TableGcMetrics>,
    /// 本地后端（若有），用于 DROP / 无主前缀时清扫 `list` 隐藏的 `#<n>`。
    pub staging: Option<&'a DurableLocalFileSystem>,
    /// 仅测试：对象列举完成后、开始删除前调用；生产路径保持 `None`。
    pub after_list: Option<fn()>,
    /// 仅测试：对象列举完成后、首次父目录身份采集前调用；生产路径保持 `None`。
    pub after_listed_objects: Option<fn()>,
    /// 仅测试：已发布对象的父目录身份记录后、暂存身份合并前调用；生产路径保持 `None`。
    pub after_listed_parents: Option<fn()>,
    /// 仅测试：为真时对应路径的删除视为失败且不执行；生产路径保持 `None`。
    pub fail_delete: Option<fn(&str) -> bool>,
    /// 仅测试：一次对象删除让出后调用；生产路径保持 `None`。
    pub after_delete: Option<fn()>,
    /// 仅测试：已发布对象分组删除结束后、暂存清扫前调用；生产路径保持 `None`。
    pub after_published: Option<fn()>,
    /// 仅测试：已取得 `oldest_active_start` 后、暂存删除前调用；生产路径保持 `None`。
    pub after_staging: Option<fn()>,
    /// 仅测试：最终再次列举前缀对象之前调用；生产路径保持 `None`。
    pub before_leftover_list: Option<fn()>,
    /// 仅测试：空目录回收入口检查前调用；生产路径保持 `None`。
    pub before_remove_empty_dirs: Option<fn()>,
    /// 仅测试：空目录回收完成后、最终状态检查前调用；生产路径保持 `None`。
    pub after_remove_empty_dirs: Option<fn()>,
    /// 仅测试：最终残留检查打开前缀后调用；生产路径保持 `None`。
    pub after_open_prefix_for_residual: Option<fn()>,
    /// 仅测试：过期 Snapshot 删除阶段结束后、Manifest 删除前调用；返回错误则中断本轮后续阶段。生产路径保持 `None`。
    pub after_expired_snapshot_deletes: Option<fn() -> Result<()>>,
    /// 仅测试：非 Live Manifest 删除阶段结束后、数据文件删除前调用；返回错误则中断本轮后续阶段。生产路径保持 `None`。
    pub after_stale_manifest_deletes: Option<fn() -> Result<()>>,
}

/// 存储根下 Stream Load 错误明细的目录名（数据接入设计 §8.5）。
pub const LOAD_ERROR_LOG_DIR: &str = "load_error_log";

/// 明细从写入时刻起保留 3 天。下载与清理用同一判定，不含 GC 时钟余量。
pub const LOAD_ERROR_LOG_RETENTION: Duration = Duration::from_secs(3 * 24 * 60 * 60);

/// `<存储根>/load_error_log/<txn_id>.log`。txn_id 用十进制，不补零。
pub fn load_error_log_path(txn_id: u64) -> String {
    format!("{LOAD_ERROR_LOG_DIR}/{txn_id}.log")
}

/// `last_modified` 距 `now` 已满保留期时为真。`modified` 在 `now` 之后视为未到期。
pub fn load_error_log_expired(modified: SystemTime, now: SystemTime) -> bool {
    now.duration_since(modified)
        .is_ok_and(|age| age >= LOAD_ERROR_LOG_RETENTION)
}

/// 直接位于 `load_error_log/` 下、文件名以 `.log` 结尾、且不是 `#<n>` 暂存名。
pub fn is_load_error_log_object(path: &str) -> bool {
    let Some(name) = path.strip_prefix("load_error_log/") else {
        return false;
    };
    !name.is_empty() && !name.contains('/') && !name.contains('#') && name.ends_with(".log")
}

/// 删除到期的错误明细。失败只记日志，由下一轮重试。`#<n>` 不在这里删除。
pub async fn delete_expired_load_error_logs(
    objects: &dyn ObjectStore,
    now: SystemTime,
    fail_delete: Option<fn(&str) -> bool>,
) -> (usize, usize) {
    let listed = match list_prefix_objects(objects, LOAD_ERROR_LOG_DIR).await {
        Ok(items) => items,
        Err(err) => {
            eprintln!("load_error_log cleanup: list failed: {err}");
            return (0, 1);
        }
    };
    let mut deleted = 0usize;
    let mut failed = 0usize;
    for object in listed {
        if !is_load_error_log_object(&object.path) {
            continue;
        }
        if !load_error_log_expired(object.last_modified, now) {
            continue;
        }
        if fail_delete.is_some_and(|fail| fail(&object.path)) {
            failed += 1;
            eprintln!(
                "load_error_log cleanup: failed to delete {}: injected failure",
                object.path
            );
            continue;
        }
        match objects.delete(&object.location).await {
            Ok(()) => deleted += 1,
            Err(err) => {
                failed += 1;
                eprintln!(
                    "load_error_log cleanup: failed to delete {}: {err}",
                    object.path
                );
            }
        }
    }
    (deleted, failed)
}

/// 对 catalog 中每张表执行快照过期与已发布孤儿回收。
///
/// 读不到 `oldest_active_start`、或列举表 id 失败时，表对象本轮不删除。
/// 错误明细清理不依赖这两项，仍会执行。
pub async fn collect_table_gc(ctx: &GcContext<'_>) -> Result<TableGcStats> {
    let (log_deleted, log_failed) =
        delete_expired_load_error_logs(ctx.objects, ctx.now, ctx.fail_delete).await;
    let oldest = match ctx.transactions.oldest_active_start().await {
        Ok(oldest) => oldest,
        Err(err) => return Err(err),
    };
    let tables = match list_table_ids(ctx.metadata).await {
        Ok(tables) => tables,
        Err(err) => return Err(err),
    };
    let mut stats = TableGcStats {
        load_error_logs_deleted: log_deleted,
        load_error_logs_delete_failures: log_failed,
        ..TableGcStats::default()
    };
    for table in tables {
        match gc_one_table(ctx, table, oldest).await {
            Ok(TableGcOutcome::Processed {
                deleted, failed, ..
            }) => {
                stats.tables_processed += 1;
                stats.deleted += deleted;
                stats.delete_failures += failed;
            }
            Ok(TableGcOutcome::Skipped) => stats.tables_skipped += 1,
            Err(_) => stats.tables_skipped += 1,
        }
    }
    Ok(stats)
}

/// 扫描 `g/drop/`，在 `snapshot_retention` 之后按记录的前缀回收对象。
///
/// 全部对象删完才删除对应的 `g/drop/{table_id}`；未完留待重试。
pub async fn collect_drop_gc(ctx: &GcContext<'_>) -> Result<DropGcStats> {
    let markers = match list_drop_markers(ctx.metadata).await {
        Ok(markers) => markers,
        Err(err) => return Err(err),
    };
    let mut stats = DropGcStats {
        scanned: markers.len(),
        ..DropGcStats::default()
    };
    for (table, marker) in markers {
        if !age_exceeds(
            ctx.now,
            millis_to_system_time(marker.dropped_ms),
            ctx.retention,
            Duration::ZERO,
        ) {
            stats.retained += 1;
            continue;
        }
        // 仍被查询固定的前缀不得回收，墓碑留待查询结束后重试。
        if !ctx.pins.pinned_paths(table).is_empty() {
            stats.incomplete += 1;
            continue;
        }
        match delete_prefix(ctx, &marker.storage_prefix, Some(table)).await {
            Ok(PrefixDelete { remaining, failed })
                if remaining == 0 && failed == 0 && ctx.pins.pinned_paths(table).is_empty() =>
            {
                match delete_meta_key(ctx.metadata, drop_table_key(table)).await {
                    Ok(true) => stats.completed += 1,
                    Ok(false) | Err(_) => stats.incomplete += 1,
                }
            }
            Ok(_) => stats.incomplete += 1,
            Err(_) => stats.skipped += 1,
        }
    }
    Ok(stats)
}

/// 回收建表批次未生效留下的无主表前缀（存储设计 §5.7）。
///
/// 先列举对象前缀并与 catalog / `g/drop/` 求差，再按 `snapshot/` 最新 UUIDv7
/// 筛选年龄，再确认 MetaStore，再写 `g/orphan/{table_id}` 永久墓碑，批次成功
/// 才删前缀。读 MetaStore 失败则本轮跳过。`g/orphandb/` 不启用。
pub async fn collect_unowned_prefix_gc(ctx: &GcContext<'_>) -> Result<UnownedPrefixGcStats> {
    let prefixes = match list_table_prefixes(ctx.objects).await {
        Ok(prefixes) => prefixes,
        Err(err) => return Err(err),
    };
    let mut stats = UnownedPrefixGcStats {
        listed_prefixes: prefixes.len(),
        ..UnownedPrefixGcStats::default()
    };
    let catalog_ids = match list_table_ids(ctx.metadata).await {
        Ok(ids) => ids.into_iter().collect::<HashSet<_>>(),
        Err(_) => {
            stats.skipped = true;
            return Ok(stats);
        }
    };
    let drop_ids = match list_drop_table_ids(ctx.metadata).await {
        Ok(ids) => ids,
        Err(_) => {
            stats.skipped = true;
            return Ok(stats);
        }
    };
    let existing_orphans = match list_orphan_tombstones(ctx.metadata).await {
        Ok(map) => map,
        Err(_) => {
            stats.skipped = true;
            return Ok(stats);
        }
    };

    for prefix in prefixes {
        let Ok(table) = table_id_from_prefix(&prefix) else {
            continue;
        };
        if let Some(tombstone) = existing_orphans.get(&table) {
            // 已有永久墓碑：按记录的 storage_prefix 续删，不再做年龄筛选。
            if prefix_fully_deleted(delete_prefix(ctx, &tombstone.storage_prefix, None).await) {
                stats.resumed += 1;
            }
            continue;
        }
        if catalog_ids.contains(&table) || drop_ids.contains(&table) {
            continue;
        }
        match prefix_latest_uuid_age_exceeds(ctx, &prefix).await {
            Ok(true) => {}
            Ok(false) | Err(_) => continue,
        }
        stats.candidates += 1;
        match confirm_unowned_and_tombstone(ctx, table, &prefix).await {
            Ok(TombstoneOutcome::Applied) => {
                if prefix_fully_deleted(delete_prefix(ctx, &prefix, None).await) {
                    stats.deleted += 1;
                }
            }
            Ok(TombstoneOutcome::Skipped) => {}
            Ok(TombstoneOutcome::Conflict) => {
                // §5.7：墓碑批次失败则放弃本轮，保留冲突计数。
                stats.conflicts += 1;
                stats.skipped = true;
                return Ok(stats);
            }
            Err(_) => {
                // 确认读取或墓碑写入失败：本轮跳过，不再处理后续前缀。
                stats.skipped = true;
                return Ok(stats);
            }
        }
    }
    Ok(stats)
}

enum TableGcOutcome {
    Processed { deleted: usize, failed: usize },
    Skipped,
}

enum TombstoneOutcome {
    Applied,
    Conflict,
    Skipped,
}

struct PrefixDelete {
    remaining: usize,
    failed: usize,
}

struct ListedObject {
    path: String,
    location: ObjectPath,
    size: u64,
    last_modified: SystemTime,
}

#[derive(Clone, Copy)]
enum ObjectKind {
    Snapshot,
    Manifest,
    Data,
}

async fn gc_one_table(
    ctx: &GcContext<'_>,
    table: TableId,
    oldest: Option<SystemTime>,
) -> Result<TableGcOutcome> {
    let head = match load_table_head(ctx.metadata, table).await {
        Ok(Some(head)) => head,
        Ok(None) | Err(_) => return Ok(TableGcOutcome::Skipped),
    };
    if head.snapshot_path.is_empty() {
        return Ok(TableGcOutcome::Skipped);
    }
    let prefix = match prefix_from_snapshot_path(&head.snapshot_path) {
        Ok(prefix) => prefix,
        Err(_) => return Ok(TableGcOutcome::Skipped),
    };
    let pinned = ctx.pins.pinned_paths(table);
    let mut retained = match collect_retained(
        ctx.objects,
        &head.snapshot_path,
        &pinned,
        ctx.now,
        ctx.retention,
        ctx.margin,
    )
    .await
    {
        Ok(retained) => retained,
        Err(_) => return Ok(TableGcOutcome::Skipped),
    };
    // 删除前再读一遍 pin，把本轮开始后才登记的查询纳入 R。
    let pinned = ctx.pins.pinned_paths(table);
    if fold_pins(ctx.objects, &mut retained, &pinned)
        .await
        .is_err()
    {
        return Ok(TableGcOutcome::Skipped);
    }
    let live = match collect_live_set(ctx, table, &retained).await {
        Ok(live) => live,
        Err(_) => return Ok(TableGcOutcome::Skipped),
    };
    if !local_root_is_stable(ctx) {
        return Ok(TableGcOutcome::Skipped);
    }
    let parent_ids = match prefix_parent_ids_before_list(ctx, &prefix) {
        Ok(ids) => ids,
        Err(()) => return Ok(TableGcOutcome::Skipped),
    };
    let objects = match list_prefix_objects(ctx.objects, &prefix).await {
        Ok(objects) => exclude_symlink_escaped(ctx.staging, objects),
        Err(_) => return Ok(TableGcOutcome::Skipped),
    };
    run_after_listed_objects(ctx);
    let listed_ids = match listed_parent_ids(ctx, &objects) {
        Ok(ids) => ids,
        Err(()) => return Ok(TableGcOutcome::Skipped),
    };
    if !parent_ids_agree_with_listed(&parent_ids, &listed_ids) {
        return Ok(TableGcOutcome::Skipped);
    }
    run_after_list(ctx);
    if !local_root_is_stable(ctx) {
        return Ok(TableGcOutcome::Skipped);
    }

    let mut expired_snapshots = Vec::new();
    let mut kept_expired_snapshots = Vec::new();
    let mut stale_manifests = Vec::new();
    let mut stale_data = Vec::new();

    for object in &objects {
        let Some(kind) = classify(&prefix, &object.path) else {
            continue;
        };
        let eligible = object_is_eligible(object, ctx.now, ctx.grace, ctx.margin, oldest);
        match kind {
            ObjectKind::Snapshot => {
                if !retained.paths.contains(&object.path) {
                    if eligible {
                        expired_snapshots.push(object);
                    } else {
                        kept_expired_snapshots.push(object);
                    }
                }
            }
            ObjectKind::Manifest => {
                if !live.manifests.contains(&object.path) && eligible {
                    stale_manifests.push(object);
                }
            }
            ObjectKind::Data => {
                if !live.files.contains(&object.path) && eligible {
                    stale_data.push(object);
                }
            }
        }
    }

    let mut protect_manifests = live.manifests.clone();
    let mut protect_files = live.files.clone();
    let mut deleted = 0usize;
    let mut failed = 0usize;
    let mut abort_dependents = false;

    let mut round_complete = true;

    // 仍因宽限期等留在盘上的过期 Snapshot，其引用不得先删。
    for object in &kept_expired_snapshots {
        if add_refs_from_snapshot_path(
            ctx,
            &object.path,
            &mut protect_manifests,
            &mut protect_files,
        )
        .await
        .is_err()
        {
            abort_dependents = true;
            round_complete = false;
        }
    }

    // 删除顺序：先过期 Snapshot，再非 Live Manifest，最后非 Live 数据文件。
    for object in expired_snapshots {
        match should_skip_delete(
            ctx,
            table,
            &mut retained,
            &mut protect_manifests,
            &mut protect_files,
            &object.path,
        )
        .await
        {
            Ok(true) => continue,
            Ok(false) => {}
            Err(_) => {
                abort_dependents = true;
                round_complete = false;
                break;
            }
        }
        match delete_one(ctx, &object.path, &object.location, parent_ids.as_ref()).await {
            Ok(DeleteOne::Done) => deleted += 1,
            Ok(DeleteOne::Replaced) => {
                failed += 1;
                abort_dependents = true;
                round_complete = false;
                break;
            }
            Ok(DeleteOne::Failed) | Err(_) => {
                failed += 1;
                if add_refs_from_snapshot_path(
                    ctx,
                    &object.path,
                    &mut protect_manifests,
                    &mut protect_files,
                )
                .await
                .is_err()
                {
                    abort_dependents = true;
                    round_complete = false;
                }
            }
        }
    }

    run_after_expired_snapshot_deletes(ctx)?;

    if !abort_dependents {
        // 仍留在盘上的 Manifest（含未到宽限期或删除失败的）必须保护其数据文件。
        for object in &objects {
            if !matches!(classify(&prefix, &object.path), Some(ObjectKind::Manifest)) {
                continue;
            }
            let will_delete = stale_manifests.iter().any(|item| item.path == object.path)
                && !protect_manifests.contains(&object.path);
            if will_delete {
                continue;
            }
            if add_refs_from_manifest_path(ctx, &object.path, &mut protect_files)
                .await
                .is_err()
            {
                abort_dependents = true;
                round_complete = false;
                break;
            }
        }
    }

    if !abort_dependents {
        for object in stale_manifests {
            match should_skip_delete(
                ctx,
                table,
                &mut retained,
                &mut protect_manifests,
                &mut protect_files,
                &object.path,
            )
            .await
            {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => {
                    abort_dependents = true;
                    round_complete = false;
                    break;
                }
            }
            match delete_one(ctx, &object.path, &object.location, parent_ids.as_ref()).await {
                Ok(DeleteOne::Done) => deleted += 1,
                Ok(DeleteOne::Replaced) => {
                    failed += 1;
                    abort_dependents = true;
                    round_complete = false;
                    break;
                }
                Ok(DeleteOne::Failed) | Err(_) => {
                    failed += 1;
                    if add_refs_from_manifest_path(ctx, &object.path, &mut protect_files)
                        .await
                        .is_err()
                    {
                        abort_dependents = true;
                        round_complete = false;
                    }
                }
            }
        }
    }

    run_after_stale_manifest_deletes(ctx)?;

    if !abort_dependents {
        for object in stale_data {
            match should_skip_delete(
                ctx,
                table,
                &mut retained,
                &mut protect_manifests,
                &mut protect_files,
                &object.path,
            )
            .await
            {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => {
                    round_complete = false;
                    break;
                }
            }
            match delete_one(ctx, &object.path, &object.location, parent_ids.as_ref()).await {
                Ok(DeleteOne::Done) => deleted += 1,
                Ok(DeleteOne::Replaced) => {
                    failed += 1;
                    round_complete = false;
                    break;
                }
                Ok(DeleteOne::Failed) | Err(_) => failed += 1,
            }
        }
    }

    // 指标用的 Live(R) 须含本轮吸收到的迟到 pin 的引用；宽限期/删除失败的额外保护集不并入 Live(R)。
    let live = if round_complete {
        match collect_live_set(ctx, table, &retained).await {
            Ok(updated) => updated,
            Err(_) => {
                round_complete = false;
                live
            }
        }
    } else {
        live
    };

    // 孤儿口径：已发布、不在 Live(R)、超过宽限期；含受 oldest_active_start 保护但仍未删的对象。
    match list_prefix_objects(ctx.objects, &prefix).await {
        Ok(objects) if round_complete => {
            let remaining = exclude_symlink_escaped(ctx.staging, objects);
            let mut remaining_orphans: u64 = 0;
            let mut remaining_bytes: u64 = 0;
            for object in &remaining {
                let Some(kind) = classify(&prefix, &object.path) else {
                    continue;
                };
                if object_is_published_orphan(
                    object, kind, &retained, &live, ctx.now, ctx.grace, ctx.margin,
                ) {
                    remaining_orphans += 1;
                    remaining_bytes = remaining_bytes.saturating_add(object.size);
                }
            }
            if let Some(metrics) = ctx.metrics {
                metrics.record_success(
                    table,
                    TableGcGauge {
                        retained_snapshots: retained.paths.len() as u64,
                        live_manifests: live.manifests.len() as u64,
                        live_files: live.files.len() as u64,
                        orphan_files: remaining_orphans,
                        orphan_bytes: remaining_bytes,
                        last_success_timestamp_seconds: 0,
                        delete_failures_total: failed as u64,
                    },
                    ctx.now,
                );
            }
        }
        _ => {
            if let Some(metrics) = ctx.metrics {
                metrics.record_delete_failures(table, failed as u64);
            }
        }
    }

    Ok(TableGcOutcome::Processed { deleted, failed })
}

fn prefix_fully_deleted(result: Result<PrefixDelete>) -> bool {
    matches!(
        result,
        Ok(PrefixDelete {
            remaining: 0,
            failed: 0,
        })
    )
}

struct RetainedSet {
    paths: BTreeSet<String>,
    snapshots: Vec<Snapshot>,
}

struct LiveSet {
    manifests: BTreeSet<String>,
    files: BTreeSet<String>,
}

async fn collect_retained(
    objects: &dyn ObjectStore,
    current_path: &str,
    pinned: &BTreeSet<String>,
    now: SystemTime,
    retention: Duration,
    margin: Duration,
) -> Result<RetainedSet> {
    let mut paths = BTreeSet::new();
    let mut snapshots = Vec::new();
    let mut chain: Vec<(String, crate::Snapshot, bool)> = Vec::new();
    let mut visited = HashSet::new();
    let mut cursor = Some(current_path.to_owned());
    let mut is_latest = true;
    while let Some(path) = cursor.take() {
        if !visited.insert(path.clone()) {
            break;
        }
        match load_snapshot_object(objects, &path).await {
            Ok(Some((snapshot, last_modified))) => {
                let keep = is_latest
                    || pinned.contains(&path)
                    || snapshot_within_retention(
                        &path,
                        Some(last_modified),
                        now,
                        retention,
                        margin,
                    );
                let parent = snapshot
                    .parent_path
                    .as_deref()
                    .map(|parent| resolve_parent_path(&path, parent));
                chain.push((path, snapshot, keep));
                is_latest = false;
                cursor = parent.filter(|parent| !visited.contains(parent));
            }
            Ok(None) if is_latest || pinned.contains(&path) => {
                return Err(Error::internal(format!("snapshot {path} is missing")));
            }
            Ok(None) => {
                // 非当前、非 pin 的父对象：仅当能从文件名确认已过保留期时视为链尾。
                if parent_missing_is_expired(&path, now, retention, margin) {
                    break;
                }
                return Err(Error::internal(format!(
                    "parent snapshot {path} is missing within the retention window"
                )));
            }
            Err(err) => return Err(err),
        }
    }

    // 父链上若仍有窗口内快照，通往它的已过期中间节点本轮也要保留，
    // 否则下一轮会在缺失的过期父节点处中断，误删仍在窗口内的祖先。
    let mut keep_bridge = false;
    for (path, snapshot, keep) in chain.into_iter().rev() {
        if keep {
            keep_bridge = true;
        }
        if keep_bridge {
            paths.insert(path);
            snapshots.push(snapshot);
        }
    }

    for path in pinned {
        if paths.contains(path) {
            continue;
        }
        let Some((snapshot, _)) = load_snapshot_object(objects, path).await? else {
            return Err(Error::internal(format!(
                "pinned snapshot {path} is missing"
            )));
        };
        paths.insert(path.clone());
        snapshots.push(snapshot);
    }
    if !paths.contains(current_path) {
        return Err(Error::internal("current snapshot was not retained"));
    }
    Ok(RetainedSet { paths, snapshots })
}

async fn collect_live_set(
    ctx: &GcContext<'_>,
    table: TableId,
    retained: &RetainedSet,
) -> Result<LiveSet> {
    let mut manifests = BTreeSet::new();
    for snapshot in &retained.snapshots {
        for manifest in &snapshot.manifests {
            manifests.insert(manifest.path.clone());
        }
    }
    let prepared = ctx.transactions.prepared_manifests(table).await?;
    for path in prepared {
        manifests.insert(path);
    }
    let mut files = BTreeSet::new();
    for path in &manifests {
        let manifest = load_manifest_object(ctx.objects, path).await?;
        for file in &manifest.files {
            files.insert(file.path.clone());
            if let Some(vector) = &file.deletion_vector {
                files.insert(vector.path.clone());
            }
        }
    }
    Ok(LiveSet { manifests, files })
}

fn snapshot_within_retention(
    path: &str,
    last_modified: Option<SystemTime>,
    now: SystemTime,
    retention: Duration,
    margin: Duration,
) -> bool {
    let Some(created) = object_created_at(path, last_modified).or(last_modified) else {
        return false;
    };
    // 保留窗口内（年龄不超过 retention）。比较时同样扣去时钟余量。
    !age_exceeds(now, created, retention, margin)
}

fn parent_missing_is_expired(
    path: &str,
    now: SystemTime,
    retention: Duration,
    margin: Duration,
) -> bool {
    // 文件已不在，只能从文件名 UUIDv7 判断；解析不出则无法确认，应由调用方跳过该表。
    let Some(created) = object_created_at(path, None) else {
        return false;
    };
    age_exceeds(now, created, retention, margin)
}

async fn fold_pins(
    objects: &dyn ObjectStore,
    retained: &mut RetainedSet,
    pinned: &BTreeSet<String>,
) -> Result<()> {
    for path in pinned {
        if retained.paths.contains(path) {
            continue;
        }
        let Some((snapshot, _)) = load_snapshot_object(objects, path).await? else {
            return Err(Error::internal(format!(
                "pinned snapshot {path} is missing"
            )));
        };
        retained.paths.insert(path.clone());
        retained.snapshots.push(snapshot);
    }
    Ok(())
}

async fn absorb_new_pins(
    ctx: &GcContext<'_>,
    table: TableId,
    retained: &mut RetainedSet,
    protect_manifests: &mut BTreeSet<String>,
    protect_files: &mut BTreeSet<String>,
) -> Result<()> {
    // 每次加载完新 pin 的引用后再同步读注册表，尚未吸收的路径继续补齐。
    loop {
        let before = retained.paths.clone();
        fold_pins(ctx.objects, retained, &ctx.pins.pinned_paths(table)).await?;
        let new_paths: Vec<String> = retained.paths.difference(&before).cloned().collect();
        for path in new_paths {
            add_refs_from_snapshot_path(ctx, &path, protect_manifests, protect_files).await?;
        }
        let again = ctx.pins.pinned_paths(table);
        if again.iter().all(|path| retained.paths.contains(path)) {
            return Ok(());
        }
    }
}

fn path_protected_by_pins(
    path: &str,
    retained: &RetainedSet,
    protect_manifests: &BTreeSet<String>,
    protect_files: &BTreeSet<String>,
) -> bool {
    retained.paths.contains(path)
        || protect_manifests.contains(path)
        || protect_files.contains(path)
}

async fn should_skip_delete(
    ctx: &GcContext<'_>,
    table: TableId,
    retained: &mut RetainedSet,
    protect_manifests: &mut BTreeSet<String>,
    protect_files: &mut BTreeSet<String>,
    path: &str,
) -> Result<bool> {
    loop {
        absorb_new_pins(ctx, table, retained, protect_manifests, protect_files).await?;
        if path_protected_by_pins(path, retained, protect_manifests, protect_files) {
            return Ok(true);
        }
        // 最终同步复核：若复核时又出现未吸收的 pin，继续补齐后再决定是否删除。
        // 复核结束到发起删除之间仍有极窄窗口；本片不另增删除准入协议。
        let again = ctx.pins.pinned_paths(table);
        if again.iter().all(|pinned| retained.paths.contains(pinned)) {
            return Ok(false);
        }
    }
}

async fn add_refs_from_manifest_path(
    ctx: &GcContext<'_>,
    path: &str,
    files: &mut BTreeSet<String>,
) -> Result<()> {
    let decoded = load_manifest_object(ctx.objects, path).await?;
    for file in &decoded.files {
        files.insert(file.path.clone());
        if let Some(vector) = &file.deletion_vector {
            files.insert(vector.path.clone());
        }
    }
    Ok(())
}

async fn add_refs_from_snapshot_path(
    ctx: &GcContext<'_>,
    path: &str,
    manifests: &mut BTreeSet<String>,
    files: &mut BTreeSet<String>,
) -> Result<()> {
    let Some((snapshot, _)) = load_snapshot_object(ctx.objects, path).await? else {
        return Err(Error::internal(format!(
            "remaining snapshot {path} is unreadable"
        )));
    };
    for manifest in &snapshot.manifests {
        manifests.insert(manifest.path.clone());
        let decoded = load_manifest_object(ctx.objects, &manifest.path).await?;
        for file in &decoded.files {
            files.insert(file.path.clone());
            if let Some(vector) = &file.deletion_vector {
                files.insert(vector.path.clone());
            }
        }
    }
    Ok(())
}

fn object_is_published_orphan(
    object: &ListedObject,
    kind: ObjectKind,
    retained: &RetainedSet,
    live: &LiveSet,
    now: SystemTime,
    grace: Duration,
    margin: Duration,
) -> bool {
    let created =
        object_created_at(&object.path, Some(object.last_modified)).unwrap_or(object.last_modified);
    if !should_collect_staged_orphan(now, created, grace, margin, None) {
        return false;
    }
    match kind {
        ObjectKind::Snapshot => !retained.paths.contains(&object.path),
        ObjectKind::Manifest => !live.manifests.contains(&object.path),
        ObjectKind::Data => !live.files.contains(&object.path),
    }
}

fn object_is_eligible(
    object: &ListedObject,
    now: SystemTime,
    grace: Duration,
    margin: Duration,
    oldest: Option<SystemTime>,
) -> bool {
    let created =
        object_created_at(&object.path, Some(object.last_modified)).unwrap_or(object.last_modified);
    should_collect_staged_orphan(now, created, grace, margin, oldest)
}

fn object_created_at(path: &str, fallback: Option<SystemTime>) -> Option<SystemTime> {
    if let Some(ms) = uuid_v7_millis_from_path(path) {
        return Some(millis_to_system_time(ms));
    }
    fallback
}

pub(crate) fn uuid_v7_millis_from_path(path: &str) -> Option<u64> {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.rsplit_once('.')?.0;
    if let Some((version, id)) = stem.split_once('_')
        && version.len() == 20
        && version.bytes().all(|byte| byte.is_ascii_digit())
    {
        return uuid_v7_millis(id.parse().ok()?);
    }
    uuid_v7_millis(stem.parse::<Uuid>().ok()?)
}

fn classify(prefix: &str, path: &str) -> Option<ObjectKind> {
    let rel = path.strip_prefix(prefix).unwrap_or(path);
    let rel = rel.trim_start_matches('/');
    let name = rel.rsplit('/').next().unwrap_or(rel);
    if is_unpublished_staging_name(name) {
        return None;
    }
    if rel.starts_with("snapshot/") {
        Some(ObjectKind::Snapshot)
    } else if rel.starts_with("manifest/") {
        Some(ObjectKind::Manifest)
    } else {
        Some(ObjectKind::Data)
    }
}

fn resolve_parent_path(current: &str, parent: &str) -> String {
    if parent.contains("/snapshot/") && !parent.starts_with("snapshot/") {
        return parent.to_owned();
    }
    if let Ok(prefix) = prefix_from_snapshot_path(current) {
        if let Some(rest) = parent.strip_prefix("snapshot/") {
            return format!("{prefix}snapshot/{rest}");
        }
        if !parent.contains('/') {
            return format!("{prefix}snapshot/{parent}");
        }
    }
    parent.to_owned()
}

fn age_exceeds(now: SystemTime, created: SystemTime, limit: Duration, margin: Duration) -> bool {
    // 与 should_collect_staged_orphan 相同：年龄 = now − created − margin，须超过 limit。
    should_collect_staged_orphan(now, created, limit, margin, None)
}

fn millis_to_system_time(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

fn system_time_millis(now: SystemTime) -> u64 {
    now.duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

async fn load_snapshot_object(
    objects: &dyn ObjectStore,
    path: &str,
) -> Result<Option<(Snapshot, SystemTime)>> {
    let location = ObjectPath::from(path);
    let get = match objects.get(&location).await {
        Ok(get) => get,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(err) => {
            return Err(Error::internal(format!("read object {path}: {err}")));
        }
    };
    let last_modified = SystemTime::from(get.meta.last_modified);
    let bytes = get
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("read object body {path}: {err}")))?;
    Ok(Some((decode_snapshot(path, &bytes)?, last_modified)))
}

async fn load_manifest_object(objects: &dyn ObjectStore, path: &str) -> Result<crate::Manifest> {
    let bytes = get_bytes(objects, path).await?;
    decode_manifest(path, &bytes)
}

async fn get_bytes(objects: &dyn ObjectStore, path: &str) -> Result<bytes::Bytes> {
    let location = ObjectPath::from(path);
    let get = objects
        .get(&location)
        .await
        .map_err(|err| Error::internal(format!("read object {path}: {err}")))?;
    get.bytes()
        .await
        .map_err(|err| Error::internal(format!("read object body {path}: {err}")))
}

async fn load_table_head(
    metadata: &dyn MetaStore,
    table: TableId,
) -> Result<Option<crate::TableHead>> {
    let raw = metadata
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("read table head: {err}")))?;
    match raw {
        Some(bytes) => Ok(Some(decode_table_head(&bytes)?)),
        None => Ok(None),
    }
}

async fn list_table_ids(metadata: &dyn MetaStore) -> Result<Vec<TableId>> {
    let pairs = list_meta_prefix(metadata, b"c/tb/").await?;
    let mut ids = Vec::with_capacity(pairs.len());
    for (key, _) in pairs {
        ids.push(table_id_from_key(&key, b"c/tb/")?);
    }
    Ok(ids)
}

async fn list_drop_table_ids(metadata: &dyn MetaStore) -> Result<HashSet<TableId>> {
    let pairs = list_meta_prefix(metadata, b"g/drop/").await?;
    let mut ids = HashSet::new();
    for (key, _) in pairs {
        ids.insert(table_id_from_key(&key, b"g/drop/")?);
    }
    Ok(ids)
}

async fn list_drop_markers(metadata: &dyn MetaStore) -> Result<Vec<(TableId, TableDropMarker)>> {
    let pairs = list_meta_prefix(metadata, b"g/drop/").await?;
    let mut out = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let table = table_id_from_key(&key, b"g/drop/")?;
        let marker = decode_table_drop(&value)?;
        out.push((table, marker));
    }
    Ok(out)
}

async fn list_orphan_tombstones(
    metadata: &dyn MetaStore,
) -> Result<HashMap<TableId, OrphanTombstone>> {
    let pairs = list_meta_prefix(metadata, b"g/orphan/").await?;
    let mut out = HashMap::new();
    for (key, value) in pairs {
        let table = table_id_from_key(&key, b"g/orphan/")?;
        out.insert(table, decode_orphan_tombstone(&value)?);
    }
    Ok(out)
}

async fn list_meta_prefix(
    metadata: &dyn MetaStore,
    prefix: &[u8],
) -> Result<Vec<(bytes::Bytes, bytes::Bytes)>> {
    let range = KeyRange::prefix(prefix);
    let mut cursor = None;
    let mut out = Vec::new();
    loop {
        let page = metadata
            .list(range.clone(), 256, cursor, ReadOptions::default())
            .await
            .map_err(|err| Error::internal(format!("list metadata prefix: {err}")))?;
        for (key, value) in page.pairs {
            out.push((key.0, value));
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(out);
        }
    }
}

fn table_id_from_key(key: &bytes::Bytes, prefix: &[u8]) -> Result<TableId> {
    let suffix = key
        .as_ref()
        .strip_prefix(prefix)
        .ok_or_else(|| Error::internal("metadata key missing expected prefix"))?;
    let bytes: [u8; 8] = suffix
        .try_into()
        .map_err(|_| Error::internal("metadata key id is not 8 bytes"))?;
    Ok(TableId(u64::from_be_bytes(bytes)))
}

fn table_id_from_prefix(prefix: &str) -> Result<TableId> {
    validate_storage_prefix(prefix)?;
    let path = prefix
        .strip_suffix('/')
        .ok_or_else(|| Error::internal("invalid table storage prefix"))?;
    let table = path
        .rsplit_once('/')
        .and_then(|(_, table)| table.strip_prefix("tbl_"))
        .ok_or_else(|| Error::internal("invalid table storage prefix"))?;
    if !table.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::internal("invalid table storage prefix"));
    }
    table
        .parse()
        .map(TableId)
        .map_err(|_| Error::internal("invalid table storage prefix"))
}

fn exclude_symlink_escaped(
    staging: Option<&DurableLocalFileSystem>,
    objects: Vec<ListedObject>,
) -> Vec<ListedObject> {
    let Some(staging) = staging else {
        return objects;
    };
    objects
        .into_iter()
        .filter(|object| !object_path_crosses_symlink(staging.root(), &object.path))
        .collect()
}

fn object_path_crosses_symlink(root: &std::path::Path, path: &str) -> bool {
    let mut cur = root.to_path_buf();
    for component in std::path::Path::new(path).components() {
        let std::path::Component::Normal(name) = component else {
            return true;
        };
        cur.push(name);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    false
}

async fn list_prefix_objects(objects: &dyn ObjectStore, prefix: &str) -> Result<Vec<ListedObject>> {
    let location = ObjectPath::from(prefix.trim_end_matches('/'));
    let mut stream = objects.list(Some(&location));
    let mut out = Vec::new();
    while let Some(meta) = stream
        .try_next()
        .await
        .map_err(|err| Error::internal(format!("list prefix {prefix}: {err}")))?
    {
        out.push(listed_from_meta(meta));
    }
    Ok(out)
}

fn listed_from_meta(meta: ObjectMeta) -> ListedObject {
    ListedObject {
        path: meta.location.as_ref().to_owned(),
        location: meta.location,
        size: meta.size,
        last_modified: SystemTime::from(meta.last_modified),
    }
}

async fn list_table_prefixes(objects: &dyn ObjectStore) -> Result<Vec<String>> {
    let root = objects
        .list_with_delimiter(None)
        .await
        .map_err(|err| Error::internal(format!("list storage root: {err}")))?;
    let mut prefixes = Vec::new();
    for db in root.common_prefixes {
        let db_name = db.as_ref().trim_end_matches('/');
        if !is_db_prefix(db_name) {
            continue;
        }
        let listing = objects
            .list_with_delimiter(Some(&db))
            .await
            .map_err(|err| Error::internal(format!("list database prefix {db}: {err}")))?;
        for table in listing.common_prefixes {
            let prefix = format!("{}/", table.as_ref().trim_end_matches('/'));
            if validate_storage_prefix(&prefix).is_ok() {
                prefixes.push(prefix);
            }
        }
    }
    Ok(prefixes)
}

fn is_db_prefix(name: &str) -> bool {
    name.strip_prefix("db_").is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    })
}

async fn prefix_latest_uuid_age_exceeds(ctx: &GcContext<'_>, prefix: &str) -> Result<bool> {
    let snapshot_prefix = format!("{}/snapshot", prefix.trim_end_matches('/'));
    let objects = list_prefix_objects(ctx.objects, &snapshot_prefix).await?;
    let mut newest: Option<u64> = None;
    for object in objects {
        if let Some(ms) = uuid_v7_millis_from_path(&object.path) {
            newest = Some(newest.map_or(ms, |current| current.max(ms)));
        }
    }
    let Some(ms) = newest else {
        return Ok(false);
    };
    Ok(age_exceeds(
        ctx.now,
        millis_to_system_time(ms),
        ctx.grace,
        ctx.margin,
    ))
}

async fn confirm_unowned_and_tombstone(
    ctx: &GcContext<'_>,
    table: TableId,
    prefix: &str,
) -> Result<TombstoneOutcome> {
    // 再读 MetaStore 确认 c/tb、t/head 与 g/drop 都没有该 id。
    let keys = [
        table_key(table),
        table_head_key(table),
        drop_table_key(table),
    ];
    let (_, values) = ctx
        .metadata
        .get_many(&keys, ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("confirm unowned prefix: {err}")))?;
    if values.iter().any(|value| value.is_some()) {
        // 确认读取成功且表已存在（或已在 DROP）：跳过该候选，可继续后续前缀。
        return Ok(TombstoneOutcome::Skipped);
    }
    let tombstone = OrphanTombstone::new(system_time_millis(ctx.now), prefix);
    let value = encode_orphan_tombstone(&tombstone)?;
    let ops = vec![
        MetaOp::Expect {
            key: table_key(table),
            expected: None,
        },
        MetaOp::Expect {
            key: table_head_key(table),
            expected: None,
        },
        MetaOp::Expect {
            key: drop_table_key(table),
            expected: None,
        },
        MetaOp::Put {
            key: orphan_table_key(table),
            value: value.into(),
        },
    ];
    match ctx.metadata.write_batch(ops).await {
        Ok(ferrolap_catalog::BatchOutcome::Applied { .. }) => Ok(TombstoneOutcome::Applied),
        Ok(ferrolap_catalog::BatchOutcome::Conflict { .. }) => Ok(TombstoneOutcome::Conflict),
        Err(err) => Err(Error::internal(format!("orphan tombstone write: {err}"))),
    }
}

async fn delete_prefix(
    ctx: &GcContext<'_>,
    prefix: &str,
    stop_if_pinned: Option<TableId>,
) -> Result<PrefixDelete> {
    // 本地后端从存储根逐级确认路径分量不是符号链接，再解除前缀内链接。
    // 无法安全检查或解除时停止该前缀，保留墓碑。
    if !local_root_is_stable(ctx) {
        return Ok(PrefixDelete {
            remaining: 1,
            failed: 0,
        });
    }
    if let Some(staging) = ctx.staging {
        let should_stop =
            || stop_if_pinned.is_some_and(|table| !ctx.pins.pinned_paths(table).is_empty());
        match prepare_local_prefix(staging, prefix, should_stop) {
            LocalPrefixState::Ready => {}
            LocalPrefixState::Missing => {
                // 入口 Missing 与最终检查共用确认逻辑：根身份或当前路径仍有前缀时保留墓碑。
                return Ok(PrefixDelete {
                    remaining: if finalize_missing(staging, prefix) == LocalPrefixCleanup::Missing {
                        0
                    } else {
                        1
                    },
                    failed: 0,
                });
            }
            LocalPrefixState::Blocked => {
                return Ok(PrefixDelete {
                    remaining: 1,
                    failed: 0,
                });
            }
        }
    }
    if !local_root_is_stable(ctx) {
        return Ok(PrefixDelete {
            remaining: 1,
            failed: 0,
        });
    }
    let parent_ids = match prefix_parent_ids_before_list(ctx, prefix) {
        Ok(ids) => ids,
        Err(()) => {
            return Ok(PrefixDelete {
                remaining: 1,
                failed: 0,
            });
        }
    };
    let objects = list_prefix_objects(ctx.objects, prefix).await?;
    run_after_listed_objects(ctx);
    let listed_ids = match listed_parent_ids(ctx, &objects) {
        Ok(ids) => ids,
        Err(()) => {
            return Ok(PrefixDelete {
                remaining: 1,
                failed: 0,
            });
        }
    };
    if !parent_ids_agree_with_listed(&parent_ids, &listed_ids) {
        return Ok(PrefixDelete {
            remaining: 1,
            failed: 0,
        });
    }
    run_after_listed_parents(ctx);
    let parent_ids = match extend_parent_ids_with_staging(ctx, prefix, parent_ids) {
        Ok(ids) => ids,
        Err(()) => {
            return Ok(PrefixDelete {
                remaining: 1,
                failed: 0,
            });
        }
    };
    run_after_list(ctx);
    if !local_root_is_stable(ctx) {
        return Ok(PrefixDelete {
            remaining: 1,
            failed: 0,
        });
    }
    let mut snapshots = Vec::new();
    let mut manifests = Vec::new();
    let mut data = Vec::new();
    for object in &objects {
        match classify(prefix, &object.path) {
            Some(ObjectKind::Snapshot) => snapshots.push(object),
            Some(ObjectKind::Manifest) => manifests.push(object),
            Some(ObjectKind::Data) => data.push(object),
            None => {}
        }
    }
    let mut failed = 0usize;
    let mut abort_dependents = false;
    let mut dir_replaced = false;
    for group in [&snapshots, &manifests, &data] {
        if abort_dependents {
            break;
        }
        for object in group {
            if stop_if_pinned.is_some_and(|table| !ctx.pins.pinned_paths(table).is_empty()) {
                abort_dependents = true;
                break;
            }
            match delete_one(ctx, &object.path, &object.location, parent_ids.as_ref()).await {
                Ok(DeleteOne::Done) => {}
                Ok(DeleteOne::Replaced) => {
                    failed += 1;
                    abort_dependents = true;
                    dir_replaced = true;
                    break;
                }
                Ok(DeleteOne::Failed) | Err(_) => {
                    failed += 1;
                    abort_dependents = true;
                    break;
                }
            }
        }
    }
    run_after_published(ctx);
    if !dir_replaced
        && let (Some(staging), Some(ids)) = (ctx.staging, parent_ids.as_ref())
        && !parent_identities_still_match(staging, ids)
    {
        dir_replaced = true;
    }
    let mut staging_uncertain = false;
    if dir_replaced || !local_root_is_stable(ctx) {
        staging_uncertain = true;
    } else if let Some(staging) = ctx.staging {
        match ctx.transactions.oldest_active_start().await {
            Ok(oldest) => {
                run_after_staging(ctx);
                if !local_root_is_stable(ctx)
                    || parent_ids
                        .as_ref()
                        .is_some_and(|ids| !parent_identities_still_match(staging, ids))
                {
                    staging_uncertain = true;
                } else {
                    match staging.list_unpublished_staging() {
                        Ok(candidates) => {
                            for (path, _) in candidates {
                                if !local_root_is_stable(ctx)
                                    || stop_if_pinned.is_some_and(|table| {
                                        !ctx.pins.pinned_paths(table).is_empty()
                                    })
                                {
                                    staging_uncertain |= !local_root_is_stable(ctx);
                                    break;
                                }
                                if parent_ids
                                    .as_ref()
                                    .is_some_and(|ids| !parent_identities_still_match(staging, ids))
                                {
                                    staging_uncertain = true;
                                    break;
                                }
                                if !staging_path_is_under_prefix(staging.root(), &path, prefix) {
                                    continue;
                                }
                                match staging.collect_one_unpublished_staging_in(
                                    &path,
                                    ctx.now,
                                    ctx.grace,
                                    ctx.margin,
                                    oldest,
                                    parent_ids.as_ref(),
                                ) {
                                    Ok(StagingOneResult::Deleted | StagingOneResult::Retained) => {}
                                    Ok(StagingOneResult::Replaced) => {
                                        staging_uncertain = true;
                                        break;
                                    }
                                    Ok(StagingOneResult::Failed) | Err(_) => failed += 1,
                                }
                                tokio::task::yield_now().await;
                            }
                        }
                        Err(_) => staging_uncertain = true,
                    }
                }
            }
            Err(_) => staging_uncertain = true,
        }
    }
    // 再列举一次，确认是否还有对象（含 list 隐藏的 `#<n>`）。
    if !local_root_is_stable(ctx) {
        staging_uncertain = true;
    }
    run_before_leftover_list(ctx);
    let leftover = if staging_uncertain {
        Vec::new()
    } else {
        list_prefix_objects(ctx.objects, prefix).await?
    };
    let mut remaining = leftover.len();
    if let Some(staging) = ctx.staging {
        if !local_root_is_stable(ctx)
            || !prefix_matches_recorded_identity(staging, prefix, parent_ids.as_ref())
        {
            staging_uncertain = true;
        } else {
            match staging.list_unpublished_staging() {
                Ok(candidates) => {
                    remaining += candidates
                        .iter()
                        .filter(|(path, _)| {
                            staging_path_is_under_prefix(staging.root(), path, prefix)
                        })
                        .count();
                }
                Err(_) => staging_uncertain = true,
            }
            if remaining == 0 && !staging_uncertain {
                match finalize_local_prefix(
                    staging,
                    prefix,
                    parent_ids.as_ref(),
                    ctx.before_remove_empty_dirs,
                    ctx.after_remove_empty_dirs,
                    ctx.after_open_prefix_for_residual,
                ) {
                    LocalPrefixCleanup::Missing | LocalPrefixCleanup::Clean => {}
                    LocalPrefixCleanup::Residual | LocalPrefixCleanup::Blocked => {
                        staging_uncertain = true;
                    }
                }
            }
        }
    }
    if staging_uncertain {
        remaining = remaining.max(1);
    }
    Ok(PrefixDelete { remaining, failed })
}

fn run_after_list(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_list {
        hook();
    }
}

fn run_after_listed_objects(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_listed_objects {
        hook();
    }
}

fn run_after_listed_parents(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_listed_parents {
        hook();
    }
}

fn run_after_delete(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_delete {
        hook();
    }
}

fn run_after_published(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_published {
        hook();
    }
}

fn run_after_staging(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.after_staging {
        hook();
    }
}

fn run_before_leftover_list(ctx: &GcContext<'_>) {
    if let Some(hook) = ctx.before_leftover_list {
        hook();
    }
}

fn run_after_expired_snapshot_deletes(ctx: &GcContext<'_>) -> Result<()> {
    if let Some(hook) = ctx.after_expired_snapshot_deletes {
        hook()?;
    }
    Ok(())
}

fn run_after_stale_manifest_deletes(ctx: &GcContext<'_>) -> Result<()> {
    if let Some(hook) = ctx.after_stale_manifest_deletes {
        hook()?;
    }
    Ok(())
}

fn local_root_is_stable(ctx: &GcContext<'_>) -> bool {
    let Some(staging) = ctx.staging else {
        return true;
    };
    // 无法锚定句柄的平台不做根身份比较（dev/inode 不可用或根句柄为空），
    // 清扫本身会跳过；前缀已不存在时仍允许按存在性检查去掉墓碑。
    if !local_dir_flags_supported() {
        return true;
    }
    staging.root_binding_matches_path()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DeleteOne {
    Done,
    Failed,
    Replaced,
}

fn prefix_parent_ids_before_list(
    ctx: &GcContext<'_>,
    prefix: &str,
) -> Result<Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>, ()> {
    let Some(staging) = ctx.staging else {
        return Ok(None);
    };
    match capture_prefix_tree_identities(staging, prefix) {
        Some(map) => Ok(Some(map)),
        None if local_dir_flags_supported() => Err(()),
        None => Ok(None),
    }
}

fn parent_ids_agree_with_listed(
    pre: &Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>,
    listed: &Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>,
) -> bool {
    match (pre, listed) {
        (Some(pre), Some(listed)) => listed.iter().all(|(key, id)| pre.get(key) == Some(id)),
        (None, None) => true,
        _ => false,
    }
}

fn listed_parent_ids(
    ctx: &GcContext<'_>,
    objects: &[ListedObject],
) -> Result<Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>, ()> {
    let Some(staging) = ctx.staging else {
        return Ok(None);
    };
    match capture_parent_identities(staging, objects.iter().map(|object| object.path.as_str())) {
        Some(map) => Ok(Some(map)),
        None if local_dir_flags_supported() => Err(()),
        None => Ok(None),
    }
}

fn relative_object_path(root: &std::path::Path, path: &std::path::Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    let mut acc = String::new();
    for component in rel.components() {
        let std::path::Component::Normal(name) = component else {
            return None;
        };
        if !acc.is_empty() {
            acc.push('/');
        }
        acc.push_str(&name.to_string_lossy());
    }
    if acc.is_empty() { None } else { Some(acc) }
}

fn extend_parent_ids_with_staging(
    ctx: &GcContext<'_>,
    prefix: &str,
    mut parent_ids: Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>,
) -> Result<Option<std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>, ()> {
    let Some(staging) = ctx.staging else {
        return Ok(parent_ids);
    };
    let Some(map) = parent_ids.as_mut() else {
        return Ok(parent_ids);
    };
    let candidates = staging.list_unpublished_staging().map_err(|_| ())?;
    let paths: Vec<String> = candidates
        .iter()
        .filter(|(path, _)| staging_path_is_under_prefix(staging.root(), path, prefix))
        .filter_map(|(path, _)| relative_object_path(staging.root(), path))
        .collect();
    match capture_parent_identities(staging, &paths) {
        Some(extra) => {
            for (key, id) in extra {
                match map.get(&key) {
                    // 列举前未见到的目录不补入，避免把替换后的新身份当成删除依据。
                    None => {}
                    Some(existing) if *existing == id => {}
                    Some(_) => return Err(()),
                }
            }
            Ok(parent_ids)
        }
        None if local_dir_flags_supported() => Err(()),
        None => Ok(parent_ids),
    }
}

fn delete_one_should_fail(ctx: &GcContext<'_>, path: &str) -> bool {
    ctx.fail_delete.is_some_and(|hook| hook(path))
}

async fn delete_one(
    ctx: &GcContext<'_>,
    path: &str,
    location: &ObjectPath,
    parent_ids: Option<&std::collections::HashMap<String, crate::staging_gc::LocalDirIdentity>>,
) -> Result<DeleteOne> {
    if delete_one_should_fail(ctx, path) {
        tokio::task::yield_now().await;
        return Ok(DeleteOne::Failed);
    }
    if !local_root_is_stable(ctx) {
        tokio::task::yield_now().await;
        return Ok(DeleteOne::Replaced);
    }
    if let Some(staging) = ctx.staging {
        let unlinked = match parent_ids {
            Some(ids) => unlink_relative_nofollow_in(staging, path, Some(ids)),
            None => unlink_relative_nofollow(staging, path),
        };
        let result = match unlinked {
            Ok(()) => Ok(DeleteOne::Done),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(DeleteOne::Done),
            Err(err) if is_replaced_directory_error(&err) => Ok(DeleteOne::Replaced),
            Err(_) => Ok(DeleteOne::Failed),
        };
        tokio::task::yield_now().await;
        run_after_delete(ctx);
        return result;
    }
    match ctx.objects.delete(location).await {
        Ok(()) => {
            tokio::task::yield_now().await;
            run_after_delete(ctx);
            Ok(DeleteOne::Done)
        }
        Err(object_store::Error::NotFound { .. }) => {
            tokio::task::yield_now().await;
            run_after_delete(ctx);
            Ok(DeleteOne::Done)
        }
        Err(_) => {
            tokio::task::yield_now().await;
            run_after_delete(ctx);
            Ok(DeleteOne::Failed)
        }
    }
}

async fn delete_meta_key(metadata: &dyn MetaStore, key: ferrolap_catalog::MetaKey) -> Result<bool> {
    match metadata.write_batch(vec![MetaOp::Delete { key }]).await {
        Ok(ferrolap_catalog::BatchOutcome::Applied { .. }) => Ok(true),
        Ok(ferrolap_catalog::BatchOutcome::Conflict { .. }) => Ok(false),
        Err(err) => Err(Error::internal(format!("delete metadata key: {err}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::create::snapshot_path;
    use ferrolap_common::{DbId, Version};

    #[test]
    fn uuid_v7_is_read_from_snapshot_and_data_names() {
        let id = Uuid::from_u128(0x0180_0000_04d2_7000_8000_0000_0000_0001);
        let path = snapshot_path(DbId(1), TableId(2), Version(3), id);
        assert_eq!(
            uuid_v7_millis_from_path(&path),
            Some((id.as_u128() >> 80) as u64)
        );
        let data = format!("db_1/tbl_2/data/{id}.parquet");
        assert_eq!(
            uuid_v7_millis_from_path(&data),
            Some((id.as_u128() >> 80) as u64)
        );
        assert!(uuid_v7_millis_from_path("db_1/tbl_2/data/not-a-uuid.bin").is_none());
    }

    #[test]
    fn classify_ignores_staging_and_splits_kinds() {
        let prefix = "db_1/tbl_2/";
        assert!(matches!(
            classify(prefix, "db_1/tbl_2/snapshot/1_x.json"),
            Some(ObjectKind::Snapshot)
        ));
        assert!(matches!(
            classify(prefix, "db_1/tbl_2/manifest/x.json"),
            Some(ObjectKind::Manifest)
        ));
        assert!(matches!(
            classify(prefix, "db_1/tbl_2/data/x.parquet"),
            Some(ObjectKind::Data)
        ));
        assert!(classify(prefix, "db_1/tbl_2/data/part.parquet#3").is_none());
    }

    #[test]
    fn pin_registry_refcounts_and_releases() {
        let registry = std::sync::Arc::new(SnapshotPinRegistry::new());
        let first = registry.pin(TableId(1), "snap-a");
        let second = registry.pin(TableId(1), "snap-a");
        let other = registry.pin(TableId(1), "snap-b");
        assert_eq!(registry.pinned_paths(TableId(1)).len(), 2);
        drop(first);
        assert_eq!(registry.pinned_paths(TableId(1)).len(), 2);
        drop(second);
        let left = registry.pinned_paths(TableId(1));
        assert_eq!(left.len(), 1);
        assert!(left.contains("snap-b"));
        drop(other);
        assert!(registry.pinned_paths(TableId(1)).is_empty());
    }

    #[test]
    fn parent_path_resolves_relative_and_absolute() {
        let current =
            "db_8/tbl_3/snapshot/00000000000000000002_0180000004d270008000000000000001.json";
        assert_eq!(
            resolve_parent_path(
                current,
                "snapshot/00000000000000000001_0180000004d270008000000000000001.json"
            ),
            "db_8/tbl_3/snapshot/00000000000000000001_0180000004d270008000000000000001.json"
        );
        assert_eq!(
            resolve_parent_path(
                current,
                "db_8/tbl_3/snapshot/00000000000000000001_0180000004d270008000000000000001.json"
            ),
            "db_8/tbl_3/snapshot/00000000000000000001_0180000004d270008000000000000001.json"
        );
    }

    #[tokio::test]
    async fn table_gc_deletes_expired_load_error_logs_and_keeps_the_rest() {
        use ferrolap_catalog::{MemMetaStore, MetaTxnManager, TxnOwner};
        use object_store::PutPayload;
        use object_store::memory::InMemory;
        use object_store::path::Path as StorePath;
        use std::sync::Arc;

        let store = InMemory::new();
        let log = StorePath::from("load_error_log/9.log");
        let note = StorePath::from("load_error_log/note.txt");
        let staged = StorePath::from("load_error_log/9.log#1");
        store
            .put(&log, PutPayload::from_static(b"row"))
            .await
            .unwrap();
        store
            .put(&note, PutPayload::from_static(b"keep"))
            .await
            .unwrap();
        store
            .put(&staged, PutPayload::from_static(b"stage"))
            .await
            .unwrap();
        let fresh = SystemTime::now();
        let (deleted, failed) = delete_expired_load_error_logs(&store, fresh, None).await;
        assert_eq!((deleted, failed), (0, 0));
        assert!(store.head(&log).await.is_ok());

        let meta = Arc::new(MemMetaStore::new());
        let transactions = MetaTxnManager::new(
            Arc::clone(&meta),
            TxnOwner {
                node_id: 1,
                incarnation: 1,
            },
            Arc::new(|| 1_700_000_000_000),
            Duration::from_secs(60),
        );
        let pins = SnapshotPinRegistry::new();
        let later = fresh + LOAD_ERROR_LOG_RETENTION + Duration::from_secs(5);
        let ctx = GcContext {
            objects: &store,
            metadata: meta.as_ref(),
            transactions: &transactions,
            pins: &pins,
            now: later,
            retention: Duration::from_secs(24 * 60 * 60),
            grace: Duration::from_secs(60 * 60),
            margin: Duration::from_secs(5 * 60),
            metrics: None,
            staging: None,
            after_list: None,
            after_listed_objects: None,
            after_listed_parents: None,
            fail_delete: None,
            after_delete: None,
            after_published: None,
            after_staging: None,
            before_leftover_list: None,
            before_remove_empty_dirs: None,
            after_remove_empty_dirs: None,
            after_open_prefix_for_residual: None,
            after_expired_snapshot_deletes: None,
            after_stale_manifest_deletes: None,
        };
        let stats = collect_table_gc(&ctx).await.unwrap();
        assert_eq!(stats.load_error_logs_deleted, 1);
        assert_eq!(stats.load_error_logs_delete_failures, 0);
        assert_eq!(stats.deleted, 0);
        assert_eq!(stats.delete_failures, 0);
        assert!(store.head(&log).await.is_err());
        assert!(store.head(&note).await.is_ok());
        assert!(store.head(&staged).await.is_ok());
    }
}
