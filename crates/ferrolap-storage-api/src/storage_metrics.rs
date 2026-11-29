//! 存储侧 `/metrics` 状态：暂存 GC 累计计数、当前表头运维 gauge 与 S4 按表系列。
//!
//! 契约见存储设计 r3.21 §5.7、§7.4。本模块只保存已发布状态，刮取时不得
//! 再加载 Snapshot。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrolap_common::{TableId, Version};

use crate::StagedOrphanGcStats;

/// 进程级暂存 GC 指标的一次读数（无标签）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StagingGcMetricsSnapshot {
    /// 累计已完成轮次的 `StagedOrphanGcStats.scanned`。
    pub scanned_total: u64,
    /// 累计已完成轮次的 `deleted`。
    pub deleted_total: u64,
    /// 累计已完成轮次的 `retained`。
    pub retained_total: u64,
    /// 累计已完成轮次中单文件元数据 / 删除失败数。
    pub failed_total: u64,
    /// 因读不到事务状态或整轮列举失败而跳过的轮次。
    pub rounds_skipped_total: u64,
    /// 最近一次完成收集的 Unix 秒；从未运行过或只有跳过轮为 0。
    pub last_run_timestamp_seconds: u64,
}

/// 泄漏的 `#`+数字暂存清理的进程级累计指标。
///
/// 这些系列不是 `Live(R)` 孤儿计数。memory / 未挂接后端不记录完成轮，
/// 读数保持全 0。
#[derive(Debug)]
pub struct StagingGcMetrics {
    scanned_total: AtomicU64,
    deleted_total: AtomicU64,
    retained_total: AtomicU64,
    failed_total: AtomicU64,
    rounds_skipped_total: AtomicU64,
    last_run_timestamp_seconds: AtomicU64,
}

impl StagingGcMetrics {
    /// 从未运行过的全零计数。
    pub fn new() -> Self {
        Self {
            scanned_total: AtomicU64::new(0),
            deleted_total: AtomicU64::new(0),
            retained_total: AtomicU64::new(0),
            failed_total: AtomicU64::new(0),
            rounds_skipped_total: AtomicU64::new(0),
            last_run_timestamp_seconds: AtomicU64::new(0),
        }
    }

    /// 将一次已完成轮次的 `StagedOrphanGcStats` 累加进去，并更新上次完成时间。
    ///
    /// `now` 为该轮收集完成时的墙钟，写入为 Unix 秒（早于纪元则记 0）。
    /// 删除数为 0 的成功轮同样更新时间。并发完成时只允许 `last_run` 向前推进，
    /// 较早一轮不得覆盖较新的完成时间。
    pub fn record_completed(&self, stats: &StagedOrphanGcStats, now: SystemTime) {
        self.scanned_total
            .fetch_add(stats.scanned as u64, Ordering::Relaxed);
        self.deleted_total
            .fetch_add(stats.deleted as u64, Ordering::Relaxed);
        self.retained_total
            .fetch_add(stats.retained as u64, Ordering::Relaxed);
        self.failed_total
            .fetch_add(stats.failed as u64, Ordering::Relaxed);
        let completed = unix_seconds(now);
        let mut current = self.last_run_timestamp_seconds.load(Ordering::Relaxed);
        while completed > current {
            match self.last_run_timestamp_seconds.compare_exchange_weak(
                current,
                completed,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
    }

    /// 记录一轮被跳过（不更新 `last_run_timestamp_seconds`）。
    pub fn record_skipped(&self) {
        self.rounds_skipped_total.fetch_add(1, Ordering::Relaxed);
    }

    /// 当前累计读数。
    pub fn snapshot(&self) -> StagingGcMetricsSnapshot {
        StagingGcMetricsSnapshot {
            scanned_total: self.scanned_total.load(Ordering::Relaxed),
            deleted_total: self.deleted_total.load(Ordering::Relaxed),
            retained_total: self.retained_total.load(Ordering::Relaxed),
            failed_total: self.failed_total.load(Ordering::Relaxed),
            rounds_skipped_total: self.rounds_skipped_total.load(Ordering::Relaxed),
            last_run_timestamp_seconds: self.last_run_timestamp_seconds.load(Ordering::Relaxed),
        }
    }
}

impl Default for StagingGcMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// 当前表头运维 gauge 的一条样本（`num_files` / `num_manifests`）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableHeadGauge {
    /// 当前表头所指数 Snapshot 的 `TableSummary.num_files`。
    pub num_files: u32,
    /// 同口径的 `num_manifests`。
    pub num_manifests: u32,
}

/// 按表保存的当前表头样本，或 DROP 后的墓碑。
///
/// `TableId` 不复用：撤掉样本后拒绝同一 `table_id` 再被迟到的提交写回。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableHeadGaugeEntry {
    Live {
        version: Version,
        gauge: TableHeadGauge,
    },
    Dropped,
}

/// 按 `table_id` 保存的当前表头文件 / Manifest 数。
///
/// 只在提交发布与 DROP 时维护，刮取时只读本表，不加载 Snapshot。
#[derive(Debug, Default)]
pub struct TableHeadGauges {
    inner: Mutex<BTreeMap<TableId, TableHeadGaugeEntry>>,
}

impl TableHeadGauges {
    /// 空表，没有任何样本。
    pub fn new() -> Self {
        Self::default()
    }

    /// 写入或覆盖该表当前表头的文件数与 Manifest 数。
    ///
    /// 比已记录版本更旧的写入被忽略；已 DROP 的 `table_id` 不会被重新插入。
    pub fn set(&self, table: TableId, version: Version, num_files: u32, num_manifests: u32) {
        let mut inner = self.lock();
        match inner.get(&table) {
            Some(TableHeadGaugeEntry::Dropped) => return,
            Some(TableHeadGaugeEntry::Live {
                version: current, ..
            }) if version < *current => {
                return;
            }
            _ => {}
        }
        inner.insert(
            table,
            TableHeadGaugeEntry::Live {
                version,
                gauge: TableHeadGauge {
                    num_files,
                    num_manifests,
                },
            },
        );
    }

    /// DROP 提交后撤掉该 `table_id` 的样本，并拒绝后续写回。
    pub fn remove(&self, table: TableId) {
        self.lock().insert(table, TableHeadGaugeEntry::Dropped);
    }

    /// 按 `table_id` 升序返回当前仍有效的样本，供 `/metrics` 渲染。
    pub fn entries(&self) -> Vec<(TableId, TableHeadGauge)> {
        self.lock()
            .iter()
            .filter_map(|(&id, entry)| match entry {
                TableHeadGaugeEntry::Live { gauge, .. } => Some((id, *gauge)),
                TableHeadGaugeEntry::Dropped => None,
            })
            .collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<TableId, TableHeadGaugeEntry>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn unix_seconds(now: SystemTime) -> u64 {
    now.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// 一张表最近一次成功完成的 S4 按表 GC 读数。
///
/// 口径见存储设计 §7.4：`Live(R)` 与已发布孤儿，不含 `#`+数字暂存，也不得
/// 用当前表头的 `ferrolap_table_files` / `ferrolap_table_manifests` 冒充。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableGcGauge {
    /// 保留集合 R 的 Snapshot 数。
    pub retained_snapshots: u64,
    /// `Live(R)` 中的 Manifest 数。
    pub live_manifests: u64,
    /// `Live(R)` 中的数据文件数（含删除向量路径，阶段 0 通常没有）。
    pub live_files: u64,
    /// 已发布、不在 `Live(R)`、超过宽限期、本轮结束后仍在的对象数。不含 `#`+数字暂存。
    pub orphan_files: u64,
    /// 与 `orphan_files` 同口径的字节数。
    pub orphan_bytes: u64,
    /// 最近一次该表 GC 成功完成收集的 Unix 秒。
    pub last_success_timestamp_seconds: u64,
    /// 该表累计删除失败次数。
    pub delete_failures_total: u64,
}

/// `/metrics` 一次刮取所需的按表 GC 样本。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableGcExport {
    /// 已有完整收集结果的 gauge。
    pub entries: Vec<(TableId, TableGcGauge)>,
    /// 尚无完整收集结果、仅有删除失败计数的表。
    pub failure_only: Vec<(TableId, u64)>,
}

/// 按 `table_id` 保存的完整 S4 GC 系列。
///
/// 只在按表 GC 完成或 DROP 时维护，刮取时只读本表，禁止加载 Snapshot。
/// `TableId` 不复用：撤掉样本后拒绝同一 `table_id` 再被写回。
#[derive(Debug, Default)]
pub struct TableGcMetrics {
    inner: Mutex<BTreeMap<TableId, TableGcEntry>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableGcEntry {
    Live(TableGcGauge),
    /// 尚无完整收集结果，只累计删除失败。
    FailuresOnly {
        delete_failures_total: u64,
    },
    Dropped,
}

impl TableGcMetrics {
    /// 空表，没有任何样本。
    pub fn new() -> Self {
        Self::default()
    }

    /// 写入该表本轮结束后的 gauge，并累加删除失败次数。
    ///
    /// `gauge.delete_failures_total` 为本轮失败增量。仅当本轮删除全部成功时
    /// 才刷新 `last_success`；已 DROP 的 `table_id` 不会被写回。
    pub fn record_success(&self, table: TableId, mut gauge: TableGcGauge, now: SystemTime) {
        let mut inner = self.lock();
        if matches!(inner.get(&table), Some(TableGcEntry::Dropped)) {
            return;
        }
        let (previous_failures, previous_success) = match inner.get(&table) {
            Some(TableGcEntry::Live(previous)) => (
                previous.delete_failures_total,
                previous.last_success_timestamp_seconds,
            ),
            Some(TableGcEntry::FailuresOnly {
                delete_failures_total,
            }) => (*delete_failures_total, 0),
            _ => (0, 0),
        };
        let round_failures = gauge.delete_failures_total;
        gauge.delete_failures_total = previous_failures.saturating_add(round_failures);
        if round_failures == 0 {
            gauge.last_success_timestamp_seconds = unix_seconds(now);
        } else {
            gauge.last_success_timestamp_seconds = previous_success;
        }
        inner.insert(table, TableGcEntry::Live(gauge));
    }

    /// 仅累加删除失败（本轮被跳过、不更新其它 gauge 与上次成功时间）。
    pub fn record_delete_failures(&self, table: TableId, failures: u64) {
        if failures == 0 {
            return;
        }
        let mut inner = self.lock();
        match inner.get_mut(&table) {
            Some(TableGcEntry::Dropped) => {}
            Some(TableGcEntry::Live(gauge)) => {
                gauge.delete_failures_total = gauge.delete_failures_total.saturating_add(failures);
            }
            Some(TableGcEntry::FailuresOnly {
                delete_failures_total,
            }) => {
                *delete_failures_total = delete_failures_total.saturating_add(failures);
            }
            None => {
                // 尚无完整样本时只记下失败次数，不导出零值 gauge。
                inner.insert(
                    table,
                    TableGcEntry::FailuresOnly {
                        delete_failures_total: failures,
                    },
                );
            }
        }
    }

    /// DROP 提交后撤掉该 `table_id` 的样本，并拒绝后续写回。
    pub fn remove(&self, table: TableId) {
        self.lock().insert(table, TableGcEntry::Dropped);
    }

    /// 一次加锁取得完整 gauge 与仅失败计数，避免刮取中途状态切换漏掉计数。
    pub fn export(&self) -> TableGcExport {
        let mut entries = Vec::new();
        let mut failure_only = Vec::new();
        for (&id, entry) in self.lock().iter() {
            match entry {
                TableGcEntry::Live(gauge) => entries.push((id, *gauge)),
                TableGcEntry::FailuresOnly {
                    delete_failures_total,
                } => failure_only.push((id, *delete_failures_total)),
                TableGcEntry::Dropped => {}
            }
        }
        TableGcExport {
            entries,
            failure_only,
        }
    }

    /// 按 `table_id` 升序返回已有完整收集结果的 gauge。
    pub fn entries(&self) -> Vec<(TableId, TableGcGauge)> {
        self.export().entries
    }

    /// 尚无完整收集结果、仅有删除失败计数的表，按 `table_id` 升序。
    pub fn failure_only_totals(&self) -> Vec<(TableId, u64)> {
        self.export().failure_only
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<TableId, TableGcEntry>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_rounds_accumulate_and_skipped_does_not_move_last_run() {
        let metrics = StagingGcMetrics::new();
        assert_eq!(metrics.snapshot(), StagingGcMetricsSnapshot::default());

        let first = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        metrics.record_completed(
            &StagedOrphanGcStats {
                scanned: 3,
                deleted: 1,
                retained: 2,
                failed: 0,
            },
            first,
        );
        let after_first = metrics.snapshot();
        assert_eq!(after_first.scanned_total, 3);
        assert_eq!(after_first.deleted_total, 1);
        assert_eq!(after_first.retained_total, 2);
        assert_eq!(after_first.last_run_timestamp_seconds, 1_700_000_000);

        metrics.record_skipped();
        metrics.record_skipped();
        let after_skip = metrics.snapshot();
        assert_eq!(after_skip.rounds_skipped_total, 2);
        assert_eq!(after_skip.last_run_timestamp_seconds, 1_700_000_000);
        assert_eq!(after_skip.scanned_total, 3);

        let second = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_100);
        metrics.record_completed(
            &StagedOrphanGcStats {
                scanned: 1,
                deleted: 0,
                retained: 1,
                failed: 1,
            },
            second,
        );
        let after_second = metrics.snapshot();
        assert_eq!(after_second.scanned_total, 4);
        assert_eq!(after_second.deleted_total, 1);
        assert_eq!(after_second.retained_total, 3);
        assert_eq!(after_second.failed_total, 1);
        assert_eq!(after_second.rounds_skipped_total, 2);
        assert_eq!(after_second.last_run_timestamp_seconds, 1_700_000_100);

        metrics.record_completed(
            &StagedOrphanGcStats {
                scanned: 2,
                deleted: 1,
                retained: 0,
                failed: 0,
            },
            first,
        );
        let after_stale = metrics.snapshot();
        assert_eq!(after_stale.scanned_total, 6);
        assert_eq!(after_stale.deleted_total, 2);
        assert_eq!(after_stale.last_run_timestamp_seconds, 1_700_000_100);
    }

    #[test]
    fn table_head_gauges_set_and_drop_remove() {
        let gauges = TableHeadGauges::new();
        gauges.set(TableId(2), Version(1), 4, 1);
        gauges.set(TableId(1), Version(1), 1, 1);
        gauges.set(TableId(2), Version(2), 5, 2);
        gauges.set(TableId(2), Version(1), 99, 99);
        let entries = gauges.entries();
        assert_eq!(entries[0].0, TableId(1));
        assert_eq!(entries[0].1.num_files, 1);
        assert_eq!(entries[1].0, TableId(2));
        assert_eq!(entries[1].1.num_files, 5);
        assert_eq!(entries[1].1.num_manifests, 2);
        gauges.remove(TableId(1));
        gauges.set(TableId(1), Version(3), 8, 3);
        let leftover = gauges.entries();
        assert_eq!(leftover.len(), 1);
        assert_eq!(leftover[0].0, TableId(2));
        gauges.remove(TableId(2));
        assert!(gauges.entries().is_empty());
    }

    #[test]
    fn table_gc_metrics_record_and_drop_remove() {
        let metrics = TableGcMetrics::new();
        let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        metrics.record_success(
            TableId(2),
            TableGcGauge {
                retained_snapshots: 3,
                live_manifests: 2,
                live_files: 5,
                orphan_files: 1,
                orphan_bytes: 10,
                last_success_timestamp_seconds: 0,
                delete_failures_total: 0,
            },
            now,
        );
        metrics.record_success(
            TableId(1),
            TableGcGauge {
                retained_snapshots: 1,
                live_manifests: 1,
                live_files: 1,
                ..TableGcGauge::default()
            },
            now,
        );
        let entries = metrics.entries();
        assert_eq!(entries[0].0, TableId(1));
        assert_eq!(entries[1].1.retained_snapshots, 3);
        assert_eq!(entries[1].1.delete_failures_total, 0);
        assert_eq!(entries[1].1.last_success_timestamp_seconds, 1_700_000_000);
        metrics.record_success(
            TableId(2),
            TableGcGauge {
                retained_snapshots: 2,
                live_manifests: 1,
                live_files: 2,
                delete_failures_total: 1,
                ..TableGcGauge::default()
            },
            SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_100),
        );
        let second = &metrics.entries()[1].1;
        assert_eq!(second.retained_snapshots, 2);
        assert_eq!(second.delete_failures_total, 1);
        assert_eq!(
            second.last_success_timestamp_seconds, 1_700_000_000,
            "删除未完成时不得刷新 last_success"
        );
        metrics.remove(TableId(1));
        metrics.record_success(
            TableId(1),
            TableGcGauge {
                retained_snapshots: 9,
                ..TableGcGauge::default()
            },
            now,
        );
        let leftover = metrics.entries();
        assert_eq!(leftover.len(), 1);
        assert_eq!(leftover[0].0, TableId(2));

        let fresh = TableGcMetrics::new();
        fresh.record_delete_failures(TableId(3), 2);
        assert!(
            fresh.entries().is_empty(),
            "首次仅记录失败时不得导出零值 gauge"
        );
        assert_eq!(fresh.failure_only_totals(), vec![(TableId(3), 2)]);
        let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        fresh.record_success(
            TableId(3),
            TableGcGauge {
                retained_snapshots: 1,
                delete_failures_total: 0,
                ..TableGcGauge::default()
            },
            now,
        );
        let exported = fresh.export();
        assert!(exported.failure_only.is_empty());
        assert_eq!(exported.entries.len(), 1);
        let entries = exported.entries;
        assert_eq!(entries[0].0, TableId(3));
        assert_eq!(entries[0].1.delete_failures_total, 2);
        assert_eq!(entries[0].1.retained_snapshots, 1);
        fresh.remove(TableId(3));
        fresh.record_delete_failures(TableId(3), 1);
        assert!(fresh.entries().is_empty());
        assert!(
            fresh.failure_only_totals().is_empty(),
            "已 DROP 的 table_id 不得再写回失败次数"
        );
    }
}
