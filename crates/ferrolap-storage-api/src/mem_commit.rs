use std::any::Any;
use std::collections::{BTreeMap, HashSet};
use std::future::{Future, ready};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};

use ferrolap_catalog::{
    BatchOutcome, MemMetaStore, MetaError, MetaStore, ReadOptions, decode_table_meta,
    table_head_key, table_key,
};
use ferrolap_common::{Error, ErrorKind, Result, TableId};

use crate::{
    CheckedCommitter, CommitExtras, CommitOp, CommitOutcome, CommitResult, Committer, FileChanges,
    Manifest, ManifestKind, ManifestRef, MetaOp, MetaWrite, SNAPSHOT_FORMAT_VERSION,
    SegmentFormatId, Snapshot, SnapshotDiff, SnapshotOp, TableHead, TableHeadGauges, TableSummary,
    Version, decode_manifest, decode_snapshot, decode_table_head, encode_snapshot,
    encode_table_head, new_file_id, prefix_from_snapshot_path, table_head_expect_from_get,
};

/// 默认表头 CAS 冲突重试次数，与 `storage.commit_max_retries` 的默认值一致。
pub(super) const MAX_RETRIES: u32 = ferrolap_common::DEFAULT_COMMIT_MAX_RETRIES;
pub(super) const MAX_FILES: u32 = 10_000;

/// Action taken after the current table head is read on a CAS attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AfterHeadRead {
    /// Continue this attempt with the head that was just read.
    Proceed,
    /// The published head moved; re-read it and start a new attempt.
    Retry,
}

/// Hooks around object-store commit steps 3–6 (storage design §5.5).
///
/// Default implementations succeed. Tests use them for fault injection; a
/// hook that returns an error aborts the attempt at that point. A failure
/// after the metadata batch has applied leaves the commit visible.
#[async_trait]
pub trait CommitHooks: Send + Sync {
    /// Called after the new Snapshot object is written.
    async fn after_snapshot_put(&self) -> Result<()> {
        Ok(())
    }

    /// Called immediately before the metadata write batch (the commit point).
    async fn before_meta_batch(&self) -> Result<()> {
        Ok(())
    }

    /// Called after the metadata write batch has applied.
    async fn after_meta_batch(&self) -> Result<()> {
        Ok(())
    }

    /// Called when the table-head Expect conflicts and a retry will follow.
    async fn on_head_conflict(&self, _retries: u32) -> Result<()> {
        Ok(())
    }

    /// Called after a successful commit point and before the outcome is returned.
    async fn before_publish(&self) -> Result<()> {
        Ok(())
    }

    /// Called after the current table head is read, at the start of each CAS attempt.
    ///
    /// Implementations may load the published Snapshot and its Manifests and
    /// abort the attempt if those objects are missing or corrupt. Return
    /// [`AfterHeadRead::Retry`] to discard this attempt and re-read the head,
    /// without touching the snapshot that was just found to be historical.
    async fn after_head_read(&self, _table: TableId, _head: &TableHead) -> Result<AfterHeadRead> {
        Ok(AfterHeadRead::Proceed)
    }

    /// Called after a successful commit point, with the published table head
    /// of this attempt. Used to fill the process snapshot cache (step 6).
    ///
    /// Default is a no-op so MemEngine commits do not re-read every Manifest.
    async fn publish_resolved(&self, _table: TableId, _head: &TableHead) -> Result<()> {
        Ok(())
    }
}

impl CommitHooks for () {}

tokio::task_local! {
    /// 当前提交任务附加的钩子（例如行存 INSERT 族的唯一键复检）。
    static EXTRA_COMMIT_HOOKS: Arc<dyn CommitHooks>;
}

/// 在 `future` 执行期间，为当前任务内的列存提交附加钩子 `hooks`。
///
/// 附加钩子只对同一任务内执行的提交生效，并发提交互不影响；附加钩子在
/// 每次 CAS 尝试读取表头之后被调用，可用于在表头冲突重试时基于最新
/// Snapshot 复检提交条件。
pub async fn with_extra_commit_hooks<F>(hooks: Arc<dyn CommitHooks>, future: F) -> F::Output
where
    F: std::future::Future,
{
    EXTRA_COMMIT_HOOKS.scope(hooks, future).await
}

/// 返回当前任务经 [`with_extra_commit_hooks`] 附加的提交钩子。
pub fn extra_commit_hooks() -> Option<Arc<dyn CommitHooks>> {
    EXTRA_COMMIT_HOOKS.try_with(Arc::clone).ok()
}

/// Publishes MemEngine snapshots through conditional metadata batches.
///
/// Share the metadata and object stores with the table handles. With in-memory
/// stores, the new snapshot and metadata extras become visible together within
/// the process when the batch applies.
///
/// Head CAS conflicts in the same data epoch can retry against the latest
/// snapshot, up to `storage.commit_max_retries` retries (ten by default; the
/// first attempt is not counted, so at most n + 1 attempts). An epoch change ends the commit with a
/// nonretryable conflict. A failed extra precondition is returned to the caller.
pub struct MemCommitter<S: MetaStore + ?Sized = dyn MetaStore> {
    meta: Arc<S>,
    store: Arc<dyn ObjectStore>,
    hooks: Arc<dyn CommitHooks>,
    max_files: u32,
    max_retries: u32,
    table_head_gauges: Arc<Mutex<Option<Arc<TableHeadGauges>>>>,
}

impl<S: MetaStore + ?Sized> Clone for MemCommitter<S> {
    fn clone(&self) -> Self {
        Self {
            meta: self.meta.clone(),
            store: self.store.clone(),
            hooks: self.hooks.clone(),
            max_files: self.max_files,
            max_retries: self.max_retries,
            table_head_gauges: self.table_head_gauges.clone(),
        }
    }
}

impl MemCommitter {
    /// Uses the same stores as the table handles. Pair MemMetaStore only with
    /// an in-memory object store.
    pub fn new(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            meta,
            store,
            hooks: Arc::new(()),
            max_files: MAX_FILES,
            max_retries: MAX_RETRIES,
            table_head_gauges: Arc::new(Mutex::new(None)),
        }
    }

    /// Install commit-step hooks used for fault injection and cache publication.
    pub fn with_hooks(mut self, hooks: Arc<dyn CommitHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Set `max_files_per_table` for the commit-time check (storage design
    /// §6.3, step 3). The default is 10,000.
    pub fn with_max_files(mut self, max_files: u32) -> Self {
        self.max_files = max_files;
        self
    }

    /// Set `storage.commit_max_retries` (storage design §5.5): table-head CAS
    /// retries after the first attempt, so a commit makes at most
    /// `max_retries + 1` attempts. The default is 10; `Config::validate`
    /// rejects values above 100. When the retries
    /// are used up the commit returns a retryable `Conflict`.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Checks cancellation or the deadline at each attempt's publication point.
    ///
    /// With MemMetaStore the check runs under its metadata lock, after preconditions
    /// pass. Other stores run it immediately before submitting the batch, so a
    /// caller that needs a single publication point must treat a passed check as
    /// final (see the INSERT publish gate in `ferrolap-session`). The check must
    /// not access the metadata store.
    pub async fn commit_checked(
        &self,
        table: TableId,
        pending: crate::PendingCommit,
        extras: CommitExtras,
        check: impl Fn() -> Result<()>,
    ) -> Result<CommitOutcome> {
        if let Some(meta) = (self.meta.as_ref() as &dyn Any).downcast_ref::<MemMetaStore>() {
            return self
                .commit_with(table, pending, extras, |ops| {
                    ready(checked_memory_batch(meta, ops, &check))
                })
                .await;
        }

        let check = &check;
        self.commit_with(table, pending, extras, |ops| async move {
            check().map_err(PublishError::Failed)?;
            self.meta.write_batch(ops).await.map_err(publish_error)
        })
        .await
    }
}

fn meta_error(error: MetaError) -> Error {
    let message = error.to_string();
    match error {
        MetaError::Timeout => Error::new(ErrorKind::Timeout, message).with_retryable(true),
        MetaError::Unavailable => Error::backend_transient(message),
        MetaError::TooLarge { .. } => Error::new(ErrorKind::ResourceExhausted, message),
        MetaError::Unsupported(_) => Error::unsupported(message),
        MetaError::LeaseNotFound(_) | MetaError::OutcomeUnknown | MetaError::Internal(_) => {
            Error::internal(message)
        }
    }
}

/// 发布闭包（第 4 步）的错误：`OutcomeUnknown` 要交给 `commit_with` 回读表头
/// 判定（存储设计 §5.5「提交结果不明时的回读」），不能先转成 `Error`。
enum PublishError {
    /// `write_batch` 返回 `MetaError::OutcomeUnknown`：批次可能已生效，也可能未生效。
    OutcomeUnknown,
    /// 其他错误（含发布检查失败），已确定批次未生效，原样返回给调用方。
    Failed(Error),
}

type PublishResult = std::result::Result<BatchOutcome, PublishError>;

fn publish_error(error: MetaError) -> PublishError {
    match error {
        MetaError::OutcomeUnknown => PublishError::OutcomeUnknown,
        other => PublishError::Failed(meta_error(other)),
    }
}

pub(super) async fn read_head(
    meta: &(impl MetaStore + ?Sized),
    table: TableId,
) -> Result<(Bytes, TableHead)> {
    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(meta_error)?
        .ok_or_else(|| missing_head(table))?;
    let head = decode_table_head(&raw)?;
    Ok((raw, head))
}

fn missing_head(table: TableId) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("table {} has no head", table.0),
    )
}

pub(super) async fn get_object(store: &dyn ObjectStore, path: &str) -> Result<Bytes> {
    let object = store
        .get(
            &Path::parse(path)
                .map_err(|err| Error::internal(format!("invalid object path {path}: {err}")))?,
        )
        .await
        .map_err(|err| Error::internal(format!("get object {path}: {err}")))?;
    object
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("read object {path}: {err}")))
}

pub(super) async fn put_object(store: &dyn ObjectStore, path: &str, bytes: Vec<u8>) -> Result<()> {
    store
        .put_opts(&Path::from(path), bytes.into(), PutMode::Create.into())
        .await
        .map_err(|err| Error::internal(format!("create object {path}: {err}")))?;
    Ok(())
}

pub(super) async fn read_snapshot(
    store: &dyn ObjectStore,
    table: TableId,
    version: Version,
    path: &str,
) -> Result<Snapshot> {
    let snapshot = decode_snapshot(path, &get_object(store, path).await?)?;
    if snapshot.table_id != table || snapshot.version != version {
        return Err(Error::internal(format!(
            "Snapshot identity mismatch at {path}"
        )));
    }
    Ok(snapshot)
}

pub(super) async fn read_manifest(
    store: &dyn ObjectStore,
    table: TableId,
    reference: &ManifestRef,
) -> Result<Manifest> {
    let path = &reference.path;
    let manifest = decode_manifest(path, &get_object(store, path).await?)?;
    if manifest.table_id != table || manifest.kind != reference.kind {
        return Err(Error::internal(format!(
            "Manifest identity mismatch at {path}"
        )));
    }
    Ok(manifest)
}

fn extra_ops(extras: CommitExtras, limit: usize) -> Result<Vec<MetaOp>> {
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    if ops.len().saturating_add(2) > limit
        || ops.iter().any(|op| {
            let key = match op {
                MetaOp::Expect { key, .. } | MetaOp::Put { key, .. } | MetaOp::Delete { key } => {
                    key
                }
                MetaOp::PutLeased { .. } => unreachable!(),
            };
            [b"t/head/".as_slice(), b"c/", b"g/", b"id/"]
                .iter()
                .any(|prefix| key.as_slice().starts_with(prefix))
        })
    {
        return Err(Error::internal(
            "commit extras exceed the batch limit or touch reserved keys",
        ));
    }
    Ok(ops)
}

#[async_trait]
impl<S: MetaStore + ?Sized> Committer for MemCommitter<S> {
    async fn commit(
        &self,
        table: TableId,
        pending: crate::PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        self.commit_with(table, pending, extras, |ops| async {
            self.meta.write_batch(ops).await.map_err(publish_error)
        })
        .await
    }
}

#[async_trait]
impl CheckedCommitter for MemCommitter {
    async fn commit_with_check(
        &self,
        table: TableId,
        pending: crate::PendingCommit,
        extras: CommitExtras,
        check: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<CommitOutcome> {
        self.commit_checked(table, pending, extras, check).await
    }

    fn attach_table_head_gauges(&self, gauges: Arc<TableHeadGauges>) {
        MemCommitter::attach_table_head_gauges(self, gauges);
    }
}

impl MemCommitter<MemMetaStore> {
    /// Uses a process-local metadata store and an in-memory object store.
    pub fn new_in_memory(meta: Arc<MemMetaStore>, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            meta,
            store,
            hooks: Arc::new(()),
            max_files: MAX_FILES,
            max_retries: MAX_RETRIES,
            table_head_gauges: Arc::new(Mutex::new(None)),
        }
    }

    /// Install commit-step hooks used for fault injection and cache publication.
    pub fn with_hooks(mut self, hooks: Arc<dyn CommitHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Commits through the in-memory metadata batch with a final publication check.
    ///
    /// The check runs with the metadata lock held, after preconditions pass.
    /// Returning an error prevents publication. The check must not access the
    /// metadata store.
    pub async fn commit_checked(
        &self,
        table: TableId,
        pending: crate::PendingCommit,
        extras: CommitExtras,
        check: impl Fn() -> Result<()>,
    ) -> Result<CommitOutcome> {
        self.commit_with(table, pending, extras, |ops| {
            ready(checked_memory_batch(self.meta.as_ref(), ops, &check))
        })
        .await
    }
}

fn checked_memory_batch(
    meta: &MemMetaStore,
    ops: Vec<MetaOp>,
    check: impl Fn() -> Result<()>,
) -> PublishResult {
    meta.write_batch_checked(ops, check)
        .map_err(publish_error)?
        .map_err(PublishError::Failed)
}

impl<S: MetaStore + ?Sized> MemCommitter<S> {
    /// 把当前表头运维 gauge 接到本提交器，成功发布后写入 `num_files` / `num_manifests`。
    pub fn attach_table_head_gauges(&self, gauges: Arc<TableHeadGauges>) {
        *self
            .table_head_gauges
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(gauges);
    }

    fn record_table_head_gauges(&self, table: TableId, version: Version, summary: &TableSummary) {
        if let Some(gauges) = self
            .table_head_gauges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            gauges.set(table, version, summary.num_files, summary.num_manifests);
        }
    }

    /// 第 4 步批次返回 `OutcomeUnknown` 后回读表头一次，判定本轮批次是否已生效
    /// （存储设计 §5.5「提交结果不明时的回读」）。
    ///
    /// `before` 是本轮第 3 步读到并用作 `Expect` 的原始表头字节，`written` 是
    /// 本轮写入的新表头。返回 `Ok(())` 表示已生效；未生效返回可重试的
    /// `Internal`；表头不存在返回 `TableNotFound`；回读失败、无法解码或与二者都
    /// 不符时返回不可重试的 `Internal`。必须在表级提交锁内调用：锁保证批次生效
    /// 到回读之间没有别的提交推进表头。
    async fn resolve_unknown_outcome(
        &self,
        table: TableId,
        before: &Bytes,
        written: &TableHead,
    ) -> Result<()> {
        let raw = match self
            .meta
            .get(table_head_key(table).as_slice(), ReadOptions::default())
            .await
        {
            Ok(Some(raw)) => raw,
            Ok(None) => return Err(missing_head(table)),
            Err(error) => {
                return Err(Error::internal(format!(
                    "提交结果不明：回读表 {} 的表头失败：{error}",
                    table.0
                )));
            }
        };
        if raw == *before {
            return Err(Error::backend_transient(format!(
                "提交结果不明，回读表头确认批次未生效（表 {}）",
                table.0
            )));
        }
        match decode_table_head(&raw) {
            Ok(head)
                if head.version == written.version
                    && head.snapshot_path == written.snapshot_path
                    && head.data_epoch == written.data_epoch =>
            {
                Ok(())
            }
            Ok(_) => Err(Error::internal(format!(
                "提交结果不明，表头与本轮不符（表 {}）",
                table.0
            ))),
            Err(error) => Err(Error::internal(format!(
                "提交结果不明：回读表 {} 的表头无法解码：{error}",
                table.0
            ))),
        }
    }

    async fn commit_with<F: Future<Output = PublishResult>>(
        &self,
        table: TableId,
        pending: crate::PendingCommit,
        extras: CommitExtras,
        publish: impl Fn(Vec<MetaOp>) -> F,
    ) -> Result<CommitOutcome> {
        let extras = extra_ops(extras, self.meta.limits().max_batch_ops)?;
        let start = Instant::now();
        let key = table_head_key(table);
        for retries in 0..=self.max_retries {
            let (raw, head) = read_head(self.meta.as_ref(), table).await?;
            let expect = table_head_expect_from_get(key.clone(), Some(raw.clone()));
            match self.hooks.after_head_read(table, &head).await? {
                AfterHeadRead::Proceed => {}
                AfterHeadRead::Retry => continue,
            }
            // 嵌入式引擎为 MemEngine 行存 INSERT 族提交附加的钩子（唯一键复检）。
            if let Some(extra) = extra_commit_hooks()
                && extra.after_head_read(table, &head).await? == AfterHeadRead::Retry
            {
                continue;
            }
            if head.data_epoch != pending.expected_data_epoch {
                return Err(Error::conflict("data_epoch changed since writer bind"));
            }
            if pending.base_version > head.version {
                return Err(Error::conflict(
                    "commit base version is incompatible with the current head",
                ));
            }
            let parent = read_snapshot(
                self.store.as_ref(),
                table,
                head.version,
                &head.snapshot_path,
            )
            .await?;
            // 裁定：有 TableMeta 时对照当前表 schema_version；pending < 当前且中间
            // 只有 ADD/DROP COLUMN 时兼容。无 TableMeta（底层提交夹具）时回退对照 Snapshot。
            match self
                .meta
                .get(table_key(table).as_slice(), ReadOptions::default())
                .await
            {
                Ok(Some(raw)) => {
                    let table_schema_version = decode_table_meta(&raw)?.schema_version;
                    if pending.expected_schema_version > table_schema_version {
                        return Err(Error::conflict(
                            "SchemaChanged: commit schema version differs from the current table schema",
                        ));
                    }
                    // pending < 当前：M7 仅 ADD/DROP 递增 schema_version，兼容提交。
                    let _ = table_schema_version;
                }
                Ok(None) => {
                    if parent.schema_version != pending.expected_schema_version {
                        return Err(Error::conflict(
                            "SchemaChanged: commit schema version differs from the current Snapshot",
                        ));
                    }
                }
                Err(err) => {
                    return Err(Error::internal(format!(
                        "read table meta during commit: {err}"
                    )));
                }
            }
            let version = Version(
                head.version
                    .0
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("table version overflow"))?,
            );
            let mut manifests = parent.manifests;
            let (operation, additions, epoch) = match &pending.op {
                CommitOp::Append { manifests } => (
                    SnapshotOp::Append { txn: pending.txn },
                    manifests.as_slice(),
                    head.data_epoch,
                ),
                CommitOp::Replace { remove, add } => {
                    // 行存 Replace（含 RowCompaction）：强制 head.version == base_version。
                    // 否则旧版 PkIndex 追加在清单末尾会覆盖并发 UPSERT/DELETE（丢失更新 / 行复活）。
                    // 列存 ColumnSegment Replace / ManifestMerge 不受影响。
                    // 注意：必须立即返回 Conflict，不得在 CAS 循环中用同一 pending 重试。
                    let remove_paths: HashSet<&str> =
                        remove.iter().map(|path| path.as_str()).collect();
                    let touches_row = add.iter().any(|reference| {
                        matches!(
                            reference.kind,
                            ManifestKind::RowSegment | ManifestKind::PkIndex
                        )
                    }) || manifests.iter().any(|reference| {
                        remove_paths.contains(reference.path.as_str())
                            && matches!(
                                reference.kind,
                                ManifestKind::RowSegment | ManifestKind::PkIndex
                            )
                    });
                    if touches_row && pending.base_version != head.version {
                        return Err(Error::conflict(
                            "row Replace requires exact head.version == pending.base_version",
                        ));
                    }
                    let paths: HashSet<_> = remove.iter().collect();
                    let old_len = manifests.len();
                    manifests.retain(|reference| !paths.contains(&reference.path));
                    if old_len - manifests.len() != paths.len() {
                        return Err(Error::conflict("replace inputs changed since writer bind"));
                    }
                    (
                        SnapshotOp::Replace {
                            reason: "replace".to_owned(),
                            txn: pending.txn,
                        },
                        add.as_slice(),
                        head.data_epoch,
                    )
                }
                CommitOp::Truncate => {
                    manifests.clear();
                    let epoch = head
                        .data_epoch
                        .checked_add(1)
                        .ok_or_else(|| Error::internal("data_epoch overflow"))?;
                    (SnapshotOp::Truncate, &[][..], epoch)
                }
            };
            if retries == 0 {
                for reference in additions {
                    read_manifest(self.store.as_ref(), table, reference).await?;
                }
            }
            let mut paths: HashSet<_> = manifests
                .iter()
                .map(|reference| reference.path.as_str())
                .collect();
            if additions
                .iter()
                .any(|reference| !paths.insert(&reference.path))
            {
                return Err(Error::conflict("commit would reuse a visible Manifest"));
            }
            manifests.extend(additions.iter().cloned().map(|mut reference| {
                reference.added_in_version = version;
                reference
            }));
            let mut summary = summarize(&manifests, self.max_files)?;
            // MemEngine 点查替身用 MemPkIndex；生产 PkIndexV0 走 Manifest 汇总行数，避免误读。
            if summary.num_manifests > 0
                && !manifests
                    .iter()
                    .any(|reference| reference.kind == ManifestKind::ColumnSegment)
            {
                let mut indexes = Vec::new();
                let mut mem_pk_only = true;
                for reference in manifests
                    .iter()
                    .filter(|reference| reference.kind == ManifestKind::PkIndex)
                {
                    let manifest = read_manifest(self.store.as_ref(), table, reference).await?;
                    if manifest
                        .files
                        .iter()
                        .any(|file| file.format != SegmentFormatId::MemPkIndex)
                    {
                        mem_pk_only = false;
                        break;
                    }
                    indexes.push(manifest);
                }
                if mem_pk_only && !indexes.is_empty() {
                    let index =
                        crate::mem_lookup::load_index(self.store.as_ref(), indexes.iter()).await?;
                    summary.num_rows =
                        index.values().filter(|value| value.is_some()).count() as u64;
                }
            }
            let snapshot_id = new_file_id();
            let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
            let snapshot_path = format!("{prefix}snapshot/{:020}_{snapshot_id}.json", version.0);
            let snapshot = Snapshot {
                format_version: SNAPSHOT_FORMAT_VERSION,
                snapshot_id,
                table_id: table,
                version,
                parent_version: Some(head.version),
                parent_path: Some(head.snapshot_path),
                schema_version: parent.schema_version,
                timestamp_ms: crate::create::uuid_v7_millis(snapshot_id).unwrap_or_default() as i64,
                operation,
                manifests,
                summary,
                properties: parent.properties,
            };
            put_object(
                self.store.as_ref(),
                &snapshot_path,
                encode_snapshot(&snapshot)?,
            )
            .await?;
            self.hooks.after_snapshot_put().await?;
            let new_head = TableHead::new(version, &snapshot_path, epoch);
            let mut ops = vec![
                MetaOp::Expect {
                    key: expect.key,
                    expected: expect.expected,
                },
                MetaOp::Put {
                    key: key.clone(),
                    value: encode_table_head(&new_head)?.into(),
                },
            ];
            ops.extend(extras.iter().cloned());
            self.hooks.before_meta_batch().await?;
            let applied = match publish(ops).await {
                Ok(BatchOutcome::Applied { .. }) => true,
                Ok(BatchOutcome::Conflict {
                    key: failed,
                    actual,
                }) if failed != key => {
                    return Ok(CommitOutcome::PreconditionFailed {
                        key: failed,
                        actual,
                    });
                }
                Ok(BatchOutcome::Conflict { actual, .. }) if retries == self.max_retries => {
                    let raw = actual.ok_or_else(|| missing_head(table))?;
                    if decode_table_head(&raw)?.data_epoch != pending.expected_data_epoch {
                        return Err(Error::conflict("data_epoch changed since writer bind"));
                    }
                    false
                }
                Ok(BatchOutcome::Conflict { .. }) => {
                    self.hooks.on_head_conflict(retries).await?;
                    false
                }
                Err(PublishError::Failed(error)) => return Err(error),
                Err(PublishError::OutcomeUnknown) => {
                    // 仍在表级提交锁内（列存 Committer 持锁调用本函数），回读判定。
                    self.resolve_unknown_outcome(table, &raw, &new_head).await?;
                    true
                }
            };
            if applied {
                self.record_table_head_gauges(table, version, &snapshot.summary);
                self.hooks.after_meta_batch().await?;
                self.hooks.before_publish().await?;
                let _ = self.hooks.publish_resolved(table, &new_head).await;
                return Ok(CommitOutcome::Committed(CommitResult {
                    table,
                    version,
                    snapshot_path,
                    base_version: pending.base_version,
                    retries,
                    lock_wait: Duration::ZERO,
                    commit_time: start.elapsed(),
                    stats: pending.stats,
                }));
            }
        }
        Err(Error::conflict("table head commit retry limit exceeded").with_retryable(true))
    }
}

fn summarize(manifests: &[ManifestRef], max_files: u32) -> Result<TableSummary> {
    let num_files: u64 = manifests
        .iter()
        .map(|reference| u64::from(reference.num_files))
        .sum();
    if num_files > u64::from(max_files) {
        return Err(Error::new(
            ErrorKind::ResourceExhausted,
            format!(
                "table file limit exceeded: {num_files} files > max_files_per_table {max_files}; \
                 enable Compaction or load in larger batches"
            ),
        ));
    }
    Ok(TableSummary {
        num_rows: manifests
            .iter()
            .filter(|reference| reference.kind != ManifestKind::PkIndex)
            .try_fold(0u64, |rows, reference| rows.checked_add(reference.num_rows))
            .ok_or_else(|| Error::internal("Snapshot row count overflow"))?,
        bytes: manifests
            .iter()
            .try_fold(0u64, |bytes, reference| bytes.checked_add(reference.bytes))
            .ok_or_else(|| Error::internal("Snapshot byte count overflow"))?,
        num_files: num_files as u32,
        num_manifests: manifests
            .len()
            .try_into()
            .map_err(|_| Error::internal("Manifest count overflow"))?,
        columns: Vec::new(),
    })
}

#[async_trait]
impl<S: MetaStore + ?Sized> SnapshotDiff for MemCommitter<S> {
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges> {
        if from > to {
            return Err(Error::invalid_argument(
                "changes_between requires from <= to",
            ));
        }
        let mut changes = FileChanges {
            added: Vec::new(),
            removed: Vec::new(),
            truncated: false,
        };
        let (_, head) = read_head(self.meta.as_ref(), table).await?;
        if from == to {
            if from > head.version {
                return Err(Error::invalid_argument(
                    "changes_between version does not exist",
                ));
            }
            return Ok(changes);
        }
        if to > head.version {
            return Err(Error::invalid_argument(
                "changes_between end version is ahead of the table head",
            ));
        }
        let mut snapshot = read_snapshot(
            self.store.as_ref(),
            table,
            head.version,
            &head.snapshot_path,
        )
        .await?;
        let mut end = None;
        while snapshot.version > from {
            if snapshot.version == to {
                end = Some(self.files(&snapshot).await?);
            }
            if snapshot.version <= to && snapshot.operation == SnapshotOp::Truncate {
                changes.truncated = true;
            }
            let parent_version = Version(snapshot.version.0 - 1);
            let parent_path = snapshot
                .parent_path
                .as_deref()
                .filter(|_| snapshot.parent_version == Some(parent_version))
                .ok_or_else(|| Error::internal("invalid Snapshot parent link"))?;
            snapshot =
                read_snapshot(self.store.as_ref(), table, parent_version, parent_path).await?;
        }
        let start = self.files(&snapshot).await?;
        let end = end.ok_or_else(|| Error::internal("missing end Snapshot"))?;
        changes.added = end
            .values()
            .filter(|file| !start.contains_key(&file.path))
            .cloned()
            .collect();
        changes.removed = start
            .values()
            .filter(|file| !end.contains_key(&file.path))
            .cloned()
            .collect();
        Ok(changes)
    }
}

impl<S: MetaStore + ?Sized> MemCommitter<S> {
    async fn files(&self, snapshot: &Snapshot) -> Result<BTreeMap<String, crate::DataFileEntry>> {
        let mut files = BTreeMap::new();
        for reference in &snapshot.manifests {
            for file in read_manifest(self.store.as_ref(), snapshot.table_id, reference)
                .await?
                .files
            {
                files.insert(file.path.clone(), file);
            }
        }
        Ok(files)
    }
}
