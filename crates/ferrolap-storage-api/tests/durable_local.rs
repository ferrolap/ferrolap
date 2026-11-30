//! Backend semantics for memory and `DurableLocalFileSystem`, plus the local
//! close fence and a mid-write kill test (storage S1 / M4 Q3).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_storage_api::DurableLocalFileSystem;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{Error as ObjError, ObjectStore, ObjectStoreExt, PutMode, PutPayload};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ferrolap-q3-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Releases a two-party barrier on drop so a failed assertion cannot leave
/// the writer parked in the pre-commit hook.
struct BarrierRelease {
    barrier: Arc<std::sync::Barrier>,
    released: bool,
}

impl BarrierRelease {
    fn new(barrier: Arc<std::sync::Barrier>) -> Self {
        Self {
            barrier,
            released: false,
        }
    }

    fn release(&mut self) {
        if !self.released {
            self.released = true;
            self.barrier.wait();
        }
    }
}

impl Drop for BarrierRelease {
    fn drop(&mut self) {
        self.release();
    }
}

async fn assert_backend_semantics(store: &dyn ObjectStore) {
    let path = ObjectPath::from("a/b/obj.bin");
    let payload = Bytes::from_static(b"hello world");
    store.put(&path, payload.clone().into()).await.unwrap();

    let got = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(got, payload);

    let range = store.get_range(&path, 6..11).await.unwrap();
    assert_eq!(&range[..], b"world");

    let listed: Vec<_> = store
        .list(None)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.expect("list item"))
        .collect();
    assert!(
        listed.iter().any(|item| item.location == path),
        "list must include the written object, got {listed:?}"
    );
    assert!(
        listed.iter().all(
            |item| !item
                .location
                .as_ref()
                .split('/')
                .next_back()
                .is_some_and(|name| name.rsplit_once('#').is_some_and(|(_, suffix)| {
                    !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
                }))
        ),
        "list must hide #<n> temporary files, got {listed:?}"
    );

    store.delete(&path).await.unwrap();
    let err = store.get(&path).await.unwrap_err();
    assert!(
        matches!(err, ObjError::NotFound { .. }),
        "deleted object must be NotFound, got {err:?}"
    );

    store
        .put_opts(&path, payload.clone().into(), PutMode::Create.into())
        .await
        .unwrap();
    let conflict = store
        .put_opts(
            &path,
            Bytes::from_static(b"other-bytes").into(),
            PutMode::Create.into(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(conflict, ObjError::AlreadyExists { .. }),
        "PutMode::Create must not overwrite, got {conflict:?}"
    );
    let got = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(
        got, payload,
        "Create conflict must leave the original bytes"
    );

    let multipart_path = ObjectPath::from("mp/obj.bin");
    let mut upload = store.put_multipart(&multipart_path).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"part-a-"))
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_static(b"part-b"))
        .await
        .unwrap();
    upload.complete().await.unwrap();
    let got = store
        .get(&multipart_path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&got[..], b"part-a-part-b");
}

#[tokio::test]
async fn memory_backend_semantics() {
    maybe_run_kill_helper();
    let store = InMemory::new();
    assert_backend_semantics(&store).await;
}

#[tokio::test]
async fn local_backend_semantics() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("semantics");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    assert_backend_semantics(&store).await;

    let err = store
        .put_opts(
            &ObjectPath::from("update.bin"),
            Bytes::from_static(b"x").into(),
            PutMode::Update(object_store::UpdateVersion {
                e_tag: None,
                version: None,
            })
            .into(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, ObjError::NotImplemented { .. }),
        "local PutMode::Update must be NotImplemented, got {err:?}"
    );
}

#[tokio::test]
async fn list_hides_staging_files_during_in_flight_put() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("hide-temp");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("staged.bin");
    let (started_tx, started_rx) = mpsc::channel();
    let release = Arc::new(std::sync::Barrier::new(2));
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        let _ = started_tx.send(());
        release_hook.wait();
    })));

    let writer = store.clone();
    let write_path = path.clone();
    let write = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(writer.put(&write_path, Bytes::from_static(b"payload").into()))
    });

    started_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("put must reach the pre-commit hook");

    let listed: Vec<_> = store
        .list(None)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.expect("list item"))
        .collect();
    assert!(
        listed.is_empty(),
        "in-flight #<n> files must be hidden from list, got {listed:?}"
    );
    let err = store.get(&path).await.unwrap_err();
    assert!(matches!(err, ObjError::NotFound { .. }));

    let staging: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains('#'))
        .collect();
    assert!(
        !staging.is_empty(),
        "the staging file must exist on the filesystem during the hook"
    );

    let mut release = BarrierRelease::new(release);
    release.release();
    write.await.unwrap().unwrap();
}

#[tokio::test]
async fn close_refuses_later_operations_and_waits_for_in_flight() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("close");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    store
        .put(
            &ObjectPath::from("ok.bin"),
            Bytes::from_static(b"ok").into(),
        )
        .await
        .unwrap();

    let entered = Arc::new(Mutex::new(false));
    let release = Arc::new(std::sync::Barrier::new(2));
    let entered_flag = Arc::clone(&entered);
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        *entered_flag.lock().unwrap() = true;
        release_hook.wait();
    })));

    let writer = store.clone();
    let write = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(writer.put(
            &ObjectPath::from("in-flight.bin"),
            Bytes::from_static(b"x").into(),
        ))
    });

    // Wait until the hook has the write inside the fence.
    let started = SystemTime::now();
    loop {
        if *entered.lock().unwrap() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(10),
            "in-flight put did not reach the hook"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let closer = store.clone();
    let close = std::thread::spawn(move || closer.close());
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !close.is_finished(),
        "close must wait for the in-flight put"
    );
    let mut release = BarrierRelease::new(release);
    release.release();
    close.join().expect("close thread");
    write.await.unwrap().unwrap();

    let err = store
        .put(
            &ObjectPath::from("after.bin"),
            Bytes::from_static(b"no").into(),
        )
        .await
        .unwrap_err();
    let message = err.to_string();
    assert!(
        message.contains("closed"),
        "operations after close must fail, got {message}"
    );
    store.close();
}

#[tokio::test]
async fn close_waits_for_cancelled_put() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("cancel-close");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let release = Arc::new(std::sync::Barrier::new(2));
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        let _ = started_tx.send(());
        release_hook.wait();
    })));

    let writer = store.clone();
    let write = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(writer.put(
            &ObjectPath::from("cancelled.bin"),
            Bytes::from_static(b"x").into(),
        ))
    });

    started_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("put must reach the pre-commit hook");
    write.abort();

    let closer = store.clone();
    let close = std::thread::spawn(move || closer.close());
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !close.is_finished(),
        "close must wait for I/O that outlived the cancelled request"
    );
    let mut release = BarrierRelease::new(release);
    release.release();
    close.join().expect("close thread");
}

#[tokio::test]
async fn close_does_not_wait_for_an_idle_multipart_upload() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("mp-idle-close");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("mp.bin");
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"payload"))
        .await
        .unwrap();

    let closer = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        closer.close();
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("close must not wait for an idle multipart handle");
    let err = upload.complete().await.unwrap_err();
    assert!(
        err.to_string().contains("closed"),
        "complete after close must fail, got {err}"
    );
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().contains('#'))
        .map(|entry| entry.path())
        .collect();
    assert!(
        leftovers.is_empty(),
        "failed complete must remove its staging file, still had {leftovers:?}"
    );

    let reopened = DurableLocalFileSystem::open(dir.path()).unwrap();
    let err = reopened.get(&path).await.unwrap_err();
    assert!(
        err.to_string().contains("not found")
            || err.to_string().contains("NotFound")
            || err.to_string().contains("not found"),
        "closed idle handle must not publish, got {err}"
    );
}

#[tokio::test]
async fn dropping_an_old_handle_does_not_remove_a_newer_upload() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("mp-reuse");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("mp.bin");
    let mut first = store.put_multipart(&path).await.unwrap();
    first
        .put_part(PutPayload::from_static(b"old"))
        .await
        .unwrap();
    store.close();
    let err = first.complete().await.unwrap_err();
    assert!(err.to_string().contains("closed"), "{err}");

    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let mut second = store.put_multipart(&path).await.unwrap();
    second
        .put_part(PutPayload::from_static(b"new-payload"))
        .await
        .unwrap();
    drop(first);
    second.complete().await.unwrap();
    let got = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(&got[..], b"new-payload");
}

#[tokio::test]
async fn close_waits_for_an_in_flight_complete() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("mp-close");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("mp.bin");
    let entered = Arc::new(Mutex::new(false));
    let release = Arc::new(std::sync::Barrier::new(2));
    let entered_flag = Arc::clone(&entered);
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        *entered_flag.lock().unwrap() = true;
        release_hook.wait();
    })));
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"payload"))
        .await
        .unwrap();

    let complete = tokio::task::spawn_blocking({
        let mut upload = upload;
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(upload.complete())
        }
    });

    let started = SystemTime::now();
    loop {
        if *entered.lock().unwrap() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(10),
            "complete did not reach the hook"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let closer = store.clone();
    let close = std::thread::spawn(move || closer.close());
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !close.is_finished(),
        "close must wait for the in-flight complete"
    );
    let mut release = BarrierRelease::new(release);
    release.release();
    close.join().expect("close thread");
    complete.await.unwrap().unwrap();

    let reopened = DurableLocalFileSystem::open(dir.path()).unwrap();
    let got = reopened.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(&got[..], b"payload");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_complete_then_dropping_the_handle_does_not_delete_the_staging_file() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("mp-cancel-drop");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("mp.bin");
    let entered = Arc::new(Mutex::new(false));
    let release = Arc::new(std::sync::Barrier::new(2));
    let entered_flag = Arc::clone(&entered);
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        *entered_flag.lock().unwrap() = true;
        release_hook.wait();
    })));
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"payload"))
        .await
        .unwrap();

    let complete = tokio::spawn(async move { upload.complete().await });
    let started = SystemTime::now();
    loop {
        if *entered.lock().unwrap() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(10),
            "complete did not reach the hook"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    complete.abort();
    let _ = complete.await;
    let mut release = BarrierRelease::new(release);
    release.release();

    let started = SystemTime::now();
    let got = loop {
        match store.get(&path).await {
            Ok(got) => break got.bytes().await.unwrap(),
            Err(_) => {
                assert!(
                    started.elapsed().unwrap() < Duration::from_secs(10),
                    "published object did not appear after cancelled complete continued"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    };
    assert_eq!(&got[..], b"payload");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_complete_cleans_staging_file_if_rename_fails() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("mp-cancel-fail");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    let path = ObjectPath::from("mp.bin");
    std::fs::create_dir_all(store.root().join("mp.bin")).unwrap();
    let entered = Arc::new(Mutex::new(false));
    let release = Arc::new(std::sync::Barrier::new(2));
    let entered_flag = Arc::clone(&entered);
    let release_hook = Arc::clone(&release);
    store.set_pre_commit_hook(Some(Arc::new(move || {
        *entered_flag.lock().unwrap() = true;
        release_hook.wait();
    })));
    let mut upload = store.put_multipart(&path).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"payload"))
        .await
        .unwrap();

    let complete = tokio::spawn(async move { upload.complete().await });
    let started = SystemTime::now();
    loop {
        if *entered.lock().unwrap() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(10),
            "complete did not reach the hook"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    complete.abort();
    let _ = complete.await;
    let mut release = BarrierRelease::new(release);
    release.release();

    let started = SystemTime::now();
    loop {
        let leftover: Vec<_> = std::fs::read_dir(store.root())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().contains('#'))
            .collect();
        if leftover.is_empty() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(10),
            "staging file leaked after cancelled complete failed to rename: {leftover:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[tokio::test]
async fn list_stream_stops_after_close_without_walking() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("list-close");
    let store = DurableLocalFileSystem::open(dir.path()).unwrap();
    store
        .put(
            &ObjectPath::from("visible.bin"),
            Bytes::from_static(b"ok").into(),
        )
        .await
        .unwrap();
    let mut stream = store.list(None);
    let mut offset_stream = store.list_with_offset(None, &ObjectPath::from("visible.bin"));
    store.close();
    for (label, stream) in [
        ("list", &mut stream),
        ("list_with_offset", &mut offset_stream),
    ] {
        let err = stream.next().await.expect("one closed error").unwrap_err();
        assert!(
            err.to_string().contains("closed"),
            "{label} opened before close must fail, got {err}"
        );
        assert!(
            stream.next().await.is_none(),
            "{label} must end after a single closed error"
        );
    }
}

const KILL_PAYLOAD: &[u8] = b"partial-or-complete-payload";

fn hang_after_handshake(staged: PathBuf) -> Arc<dyn Fn() + Send + Sync> {
    Arc::new(move || {
        let _ = std::fs::write(&staged, b"1");
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    })
}

fn maybe_run_kill_helper() {
    let Ok(root) = std::env::var("FERROLAP_Q3_KILL_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let staged = root.join("STAGED");
    let objects = root.join("objects");
    let point = std::env::var("FERROLAP_Q3_KILL_POINT").unwrap_or_else(|_| "pre_commit".to_owned());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let store = DurableLocalFileSystem::open(&objects).unwrap();
        let hook = hang_after_handshake(staged);
        match point.as_str() {
            "pre_fsync" => store.set_pre_fsync_hook(Some(hook)),
            "pre_commit" => store.set_pre_commit_hook(Some(hook)),
            "post_commit" => store.set_post_commit_hook(Some(hook)),
            "pre_parent_fsync" => store.set_pre_parent_fsync_hook(Some(hook)),
            other => panic!("unknown kill point {other}"),
        }
        let mode =
            std::env::var("FERROLAP_Q3_KILL_MODE").unwrap_or_else(|_| "overwrite".to_owned());
        let path = ObjectPath::from("target.bin");
        let payload = Bytes::from_static(KILL_PAYLOAD);
        let _ = match mode.as_str() {
            "overwrite" => store.put(&path, payload.into()).await,
            "create" => {
                store
                    .put_opts(&path, payload.into(), PutMode::Create.into())
                    .await
            }
            other => panic!("unknown kill mode {other}"),
        };
    });
    std::process::exit(0);
}

#[test]
fn kill_helper() {
    maybe_run_kill_helper();
}

struct KillOnDrop(Option<std::process::Child>);

impl KillOnDrop {
    fn kill_and_wait(&mut self) -> std::process::ExitStatus {
        let mut child = self.0.take().expect("child already taken");
        child.kill().expect("SIGKILL helper");
        child.wait().expect("wait helper")
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[tokio::test]
async fn kill_mid_write_leaves_no_visible_target() {
    maybe_run_kill_helper();
    let dir = ScratchDir::new("kill");
    let child = Command::new(std::env::current_exe().unwrap())
        .env("FERROLAP_Q3_KILL_ROOT", dir.path())
        .args(["--exact", "kill_helper", "--nocapture"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mid-write helper");
    let mut child = KillOnDrop(Some(child));

    let staged = dir.path().join("STAGED");
    let started = SystemTime::now();
    loop {
        if staged.is_file() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(20),
            "helper must create the STAGED handshake file before rename"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let status = child.kill_and_wait();
    assert!(!status.success(), "helper must not exit successfully");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(9),
            "helper must exit from SIGKILL, got {status:?}"
        );
    }

    let store = DurableLocalFileSystem::open(dir.path().join("objects")).unwrap();
    let path = ObjectPath::from("target.bin");
    let err = store.get(&path).await.unwrap_err();
    assert!(
        matches!(err, ObjError::NotFound { .. }),
        "target must not exist after a mid-write kill, got {err:?}"
    );
    let listed: Vec<_> = store
        .list(None)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.expect("list item"))
        .collect();
    assert!(
        listed.is_empty(),
        "list must not show the target or #<n> temporary files, got {listed:?}"
    );
}

async fn kill_at_durable_point(point: &str, mode: &str, target_must_exist: bool) {
    maybe_run_kill_helper();
    let dir = ScratchDir::new(&format!("kill-{point}-{mode}"));
    let child = Command::new(std::env::current_exe().unwrap())
        .env("FERROLAP_Q3_KILL_ROOT", dir.path())
        .env("FERROLAP_Q3_KILL_POINT", point)
        .env("FERROLAP_Q3_KILL_MODE", mode)
        .args(["--exact", "kill_helper", "--nocapture"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mid-write helper");
    let mut child = KillOnDrop(Some(child));

    let staged = dir.path().join("STAGED");
    let started = SystemTime::now();
    loop {
        if staged.is_file() {
            break;
        }
        assert!(
            started.elapsed().unwrap() < Duration::from_secs(20),
            "helper must create the STAGED handshake file at {point}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let status = child.kill_and_wait();
    assert!(!status.success(), "helper must not exit successfully");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(9),
            "helper must exit from SIGKILL, got {status:?}"
        );
    }

    let store = DurableLocalFileSystem::open(dir.path().join("objects")).unwrap();
    let path = ObjectPath::from("target.bin");
    let listed: Vec<_> = store
        .list(None)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|item| item.expect("list item"))
        .collect();
    if target_must_exist {
        let got = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(&got[..], KILL_PAYLOAD);
        assert_eq!(
            listed.len(),
            1,
            "only the published object may remain, got {listed:?}"
        );
        assert_eq!(listed[0].location, path);
    } else {
        let err = store.get(&path).await.unwrap_err();
        assert!(
            matches!(err, ObjError::NotFound { .. }),
            "target must not exist after a {point} kill, got {err:?}"
        );
        assert!(
            listed.is_empty(),
            "list must not show the target or #<n> temporary files, got {listed:?}"
        );
    }
}

#[tokio::test]
async fn kill_before_fsync_leaves_no_visible_target() {
    kill_at_durable_point("pre_fsync", "overwrite", false).await;
}

#[tokio::test]
async fn kill_after_rename_keeps_complete_target() {
    kill_at_durable_point("post_commit", "overwrite", true).await;
}

#[tokio::test]
async fn kill_before_parent_fsync_keeps_complete_target() {
    kill_at_durable_point("pre_parent_fsync", "overwrite", true).await;
}

#[tokio::test]
async fn kill_before_hard_link_leaves_no_visible_target() {
    kill_at_durable_point("pre_commit", "create", false).await;
}

#[tokio::test]
async fn kill_after_hard_link_keeps_complete_target() {
    kill_at_durable_point("post_commit", "create", true).await;
}

/// 测试失败时也释放占用的 spawn_blocking 任务，避免运行时在拆卸时挂住。
struct UnblockOnDrop(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for UnblockOnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

#[test]
fn close_completes_when_caller_blocking_pool_is_saturated() {
    maybe_run_kill_helper();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = ScratchDir::new("mp-close-sat");
        let store = DurableLocalFileSystem::open(dir.path()).unwrap();
        let path = ObjectPath::from("mp.bin");
        let entered = Arc::new(Mutex::new(false));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let release_rx = Mutex::new(Some(release_rx));
        let entered_flag = Arc::clone(&entered);
        store.set_pre_commit_hook(Some(Arc::new(move || {
            *entered_flag.lock().unwrap() = true;
            if let Some(rx) = release_rx.lock().unwrap().take() {
                // 失败路径丢弃发送端即可解除等待，不会卡在双参与者屏障上。
                let _ = rx.blocking_recv();
            }
        })));
        // 先准备上传和分片，再占满阻塞池，避免旧实现在创建分片时就挂住。
        let mut upload = store.put_multipart(&path).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"payload"))
            .await
            .unwrap();

        let (occupied_tx, occupied_rx) = mpsc::channel();
        let (block_tx, block_rx) = tokio::sync::oneshot::channel::<()>();
        let _unblock = UnblockOnDrop(Some(block_tx));
        let parked = tokio::task::spawn_blocking(move || {
            let _ = occupied_tx.send(());
            let _ = block_rx.blocking_recv();
        });
        let occupied_since = SystemTime::now();
        loop {
            if occupied_rx.try_recv().is_ok() {
                break;
            }
            assert!(
                occupied_since.elapsed().unwrap() < Duration::from_secs(5),
                "blocking pool should be occupied"
            );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(5));
        }

        let complete = tokio::spawn(async move { upload.complete().await });
        let started = SystemTime::now();
        loop {
            if *entered.lock().unwrap() {
                break;
            }
            assert!(
                started.elapsed().unwrap() < Duration::from_secs(10),
                "complete did not reach the hook while the caller blocking pool was full"
            );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(10));
        }

        let closer_store = store.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let closer = std::thread::spawn(move || {
            closer_store.close();
            let _ = done_tx.send(());
        });
        let _ = release_tx.send(());
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("close must finish even if the caller blocking pool is saturated");
        closer.join().unwrap();
        complete.await.unwrap().expect("complete should finish");
        drop(_unblock);
        parked.await.unwrap();
    });
}
