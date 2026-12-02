use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use ferrolap_catalog::{MetaStore, MetaTxnManager, TxnManager, TxnOwner};
use ferrolap_storage_api::{DurableLocalFileSystem, GcContext, SnapshotPinRegistry};
use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

pub fn txn_manager(meta: Arc<dyn MetaStore>) -> MetaTxnManager<dyn MetaStore> {
    MetaTxnManager::new(
        meta,
        TxnOwner {
            node_id: 1,
            incarnation: 1,
        },
        Arc::new(|| {
            let elapsed = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        }),
        Duration::from_secs(60),
    )
}

struct KillOnDrop(Option<std::process::Child>);

impl KillOnDrop {
    fn kill_and_wait(&mut self) -> io::Result<ExitStatus> {
        let child = self.0.as_mut().expect("子进程已经回收");
        if child.try_wait()?.is_none() {
            child.kill()?;
        }
        let started = Instant::now();
        loop {
            if let Some(status) = child.try_wait()? {
                self.0.take();
                return Ok(status);
            }
            if started.elapsed() >= Duration::from_secs(5) {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "等待子进程退出超时",
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if self.0.is_some() {
            let _ = self.kill_and_wait();
        }
    }
}

pub async fn list_paths(store: &dyn ObjectStore) -> Vec<String> {
    store
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

pub async fn current_live_paths(store: &dyn ObjectStore, snapshot_path: &str) -> Vec<String> {
    let mut live = vec![snapshot_path.to_owned()];
    let bytes = store
        .get(&ObjectPath::from(snapshot_path))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = ferrolap_storage_api::decode_snapshot(snapshot_path, &bytes).unwrap();
    for manifest in &snapshot.manifests {
        live.push(manifest.path.clone());
        let bytes = store
            .get(&ObjectPath::from(manifest.path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = ferrolap_storage_api::decode_manifest(&manifest.path, &bytes).unwrap();
        for file in decoded.files {
            live.push(file.path);
        }
    }
    live.sort();
    live
}

/// 等到子进程发布基线并进入注入点后，发送 SIGKILL 并回收子进程。
pub fn kill_at_handshake(root: &Path, helper: &str, point: &str, env: &[(&str, &OsStr)]) {
    let child = Command::new(std::env::current_exe().unwrap())
        .envs(env.iter().copied())
        .args(["--exact", helper, "--nocapture"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .expect("无法启动 kill 子进程");
    let mut child = KillOnDrop(Some(child));
    let started = Instant::now();
    while !root.join("HANG").is_file() {
        let status = child.0.as_mut().unwrap().try_wait().unwrap();
        assert!(
            status.is_none(),
            "{point}：等待 HANG 时子进程提前退出，耗时 {:?}，{status:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "{point}：等待 HANG 超时，耗时 {:?}，READY={}",
            started.elapsed(),
            root.join("READY").is_file()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        root.join("READY").is_file(),
        "{point}：子进程必须先发布 READY"
    );
    let status = child
        .kill_and_wait()
        .unwrap_or_else(|err| panic!("{point}：握手后回收子进程失败：{err}"));
    assert!(!status.success(), "{point}：子进程意外成功退出");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(9),
            "{point}：子进程未被 SIGKILL，{status:?}"
        );
    }
}

/// 用未来的 GC 时间越过保留期和宽限期，避免用例等待真实时间流逝。
pub fn gc_context<'a>(
    objects: &'a dyn ObjectStore,
    metadata: &'a dyn MetaStore,
    transactions: &'a dyn TxnManager,
    pins: &'a SnapshotPinRegistry,
    staging: Option<&'a DurableLocalFileSystem>,
) -> GcContext<'a> {
    GcContext {
        objects,
        metadata,
        transactions,
        pins,
        now: SystemTime::now() + Duration::from_secs(25 * 3600),
        retention: Duration::from_secs(60),
        grace: Duration::from_secs(10),
        margin: Duration::from_secs(2),
        metrics: None,
        staging,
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
    }
}
