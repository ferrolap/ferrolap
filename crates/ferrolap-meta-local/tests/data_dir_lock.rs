//! Process mutex tests for `<data_dir>/LOCK` (test-plan §4.4 M3 item 4 / F22).
//!
//! These tests drive the public `DataDirLock` API. A child process is the same
//! test binary, entered via `FERROLAP_LOCK_HELPER_*` environment variables.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_meta_local::DataDirLock;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-lock-{tag}-{}-{nanos}",
            std::process::id()
        ));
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

fn maybe_run_helper() {
    let Ok(dir) = std::env::var("FERROLAP_LOCK_HELPER_DIR") else {
        return;
    };
    let mode = std::env::var("FERROLAP_LOCK_HELPER_MODE").unwrap_or_default();
    match mode.as_str() {
        "try" => match DataDirLock::acquire(&dir) {
            Ok(_lock) => std::process::exit(0),
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(2);
            }
        },
        "hold" => {
            let _lock = DataDirLock::acquire(&dir).expect("helper should acquire the lock");
            println!("LOCK_HELD");
            let _ = std::io::Write::flush(&mut std::io::stdout());
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        }
        other => {
            eprintln!("unknown FERROLAP_LOCK_HELPER_MODE={other:?}");
            std::process::exit(99);
        }
    }
}

fn spawn_helper(dir: &Path, mode: &str) -> Command {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.env("FERROLAP_LOCK_HELPER_DIR", dir)
        .env("FERROLAP_LOCK_HELPER_MODE", mode)
        .args([
            "--exact",
            "second_process_fails_with_clear_error",
            "--nocapture",
        ])
        .stdin(Stdio::null());
    cmd
}

#[test]
fn acquire_creates_lock_file_and_can_be_reacquired_after_drop() {
    maybe_run_helper();
    let dir = ScratchDir::new("reacquire");
    let lock_path = dir.path().join("LOCK");
    {
        let _lock = DataDirLock::acquire(dir.path()).expect("first acquire");
        assert!(
            lock_path.is_file(),
            "acquire must create {}",
            lock_path.display()
        );
    }
    let _lock = DataDirLock::acquire(dir.path()).expect("reacquire after drop");
}

#[test]
fn second_process_fails_with_clear_error() {
    maybe_run_helper();
    let dir = ScratchDir::new("conflict");
    let _lock = DataDirLock::acquire(dir.path()).expect("parent acquire");
    let output = spawn_helper(dir.path(), "try")
        .output()
        .expect("spawn lock helper");
    assert_ne!(output.status.code(), Some(0), "second process must fail");
    assert_eq!(output.status.code(), Some(2), "helper try-mode exits 2");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("LOCK"),
        "error must mention LOCK, got: {stderr}"
    );
    let lower = stderr.to_ascii_lowercase();
    assert!(
        lower.contains("another process")
            || lower.contains("other process")
            || stderr.contains("另一个进程")
            || stderr.contains("其他进程"),
        "error must say another process holds the lock, got: {stderr}"
    );
}

#[test]
fn lock_reacquired_after_holder_is_killed() {
    maybe_run_helper();
    let dir = ScratchDir::new("kill");
    let mut child = spawn_helper(dir.path(), "hold")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn holder");
    let stdout = child.stdout.take().expect("holder stdout");
    // The cargo test harness may print a blank line and "running 1 test"
    // before the helper's LOCK_HELD. Wait for that exact line, not the first line.
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line == "LOCK_HELD" {
                let _ = tx.send(());
                break;
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(15))
        .expect("holder must report LOCK_HELD before we kill it");
    // Child::kill sends SIGKILL on Unix, matching test-plan "进程被 kill".
    child.kill().expect("kill -9 the holder");
    let status = child.wait().expect("wait for killed holder");
    assert!(!status.success(), "holder must not exit successfully");
    let _lock = DataDirLock::acquire(dir.path())
        .expect("lock must be acquirable after the holder is killed");
}
