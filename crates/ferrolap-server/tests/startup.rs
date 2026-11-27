use std::fs;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_ferrolapd")
}

fn sample_config() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conf/ferrolap.toml")
}

struct ScratchDir(std::path::PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch(name: &str) -> ScratchDir {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ferrolapd-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&dir).unwrap();
    ScratchDir(dir)
}

#[test]
fn version_without_args() {
    let output = Command::new(bin()).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("ferrolapd 0.1.0"));
}

#[test]
fn sample_config_starts_and_exits() {
    let dir = scratch("sample");
    let mut body = fs::read_to_string(sample_config()).unwrap();
    body = body.replace(
        r#"data_dir = "./data""#,
        &format!(r#"data_dir = "{}""#, dir.0.join("data").display()),
    );
    let path = dir.0.join("ferrolap.toml");
    fs::write(&path, body).unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("ferrolapd 0.1.0"));
    assert!(stdout.contains("config ok (mysql)"));
    assert!(stdout.contains("listen 127.0.0.1"));
}

#[test]
fn postgres_enabled_refuses_startup() {
    let dir = scratch("postgres");
    let path = dir.0.join("bad.toml");
    fs::write(
        &path,
        "[server]\nlisten_host = \"127.0.0.1\"\n[postgres]\nenabled = true\n",
    )
    .unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("[postgres] enabled=true"));
}

#[test]
fn empty_root_password_off_loopback_refuses_startup() {
    let dir = scratch("root");
    let path = dir.0.join("wide.toml");
    fs::write(
        &path,
        "[server]\nlisten_host = \"0.0.0.0\"\n[[auth.users]]\nname = \"root\"\npassword_sha1 = \"\"\n",
    )
    .unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("empty password"));
}

/// MVP §6.2 / 2026-11-27 P5 定案：任一空密码账户（不只是 root）在非回环地址上
/// 都会让 ferrolapd 拒绝启动。
#[test]
fn empty_password_account_off_loopback_refuses_startup() {
    // `SHA1(SHA1("password"))`.
    let hash = "*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19";
    let cases = [
        (
            "reader",
            format!(
                "[server]\nlisten_host = \"0.0.0.0\"\n[[auth.users]]\nname = \"root\"\npassword_sha1 = \"{hash}\"\n[[auth.users]]\nname = \"reader\"\npassword_sha1 = \"\"\n"
            ),
        ),
        // No root entry: the implicit root has an empty password.
        (
            "root",
            format!(
                "[server]\nlisten_host = \"::\"\n[[auth.users]]\nname = \"app\"\npassword_sha1 = \"{hash}\"\n"
            ),
        ),
    ];
    for (user, body) in cases {
        let dir = scratch("empty-account");
        let path = dir.0.join("wide.toml");
        fs::write(&path, body).unwrap();
        let output = Command::new(bin())
            .arg("--config")
            .arg(&path)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{user}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains("refusing to start"), "{stderr}");
        assert!(
            stderr.contains(&format!("user \"{user}\" has an empty password")),
            "{stderr}"
        );
    }
}

#[test]
fn grace_period_not_above_timeout_ceiling_refuses_startup() {
    // Test plan I-15 / Q-T12, third case: process-level refusal before LOCK.
    let dir = scratch("grace");
    let path = dir.0.join("grace.toml");
    fs::write(
        &path,
        "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"data\"\norphan_grace_period = \"35m\"\ntxn_timeout = \"30m\"\ngc_clock_skew_margin = \"5m\"\n",
    )
    .unwrap();
    let output = Command::new(bin())
        .current_dir(&dir.0)
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("refusing to start"), "{stderr}");
    assert!(stderr.contains("orphan_grace_period"), "{stderr}");
    assert!(
        !dir.0.join("data").exists(),
        "refused startup must not create the data directory"
    );
}

#[test]
fn missing_root_off_loopback_refuses_startup() {
    let dir = scratch("missing-root");
    let path = dir.0.join("wide.toml");
    fs::write(&path, "[server]\nlisten_host = \"0.0.0.0\"\n").unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("empty password"));
}

#[test]
fn invalid_listen_host_refuses_startup() {
    let dir = scratch("invalid-listen-host");
    let path = dir.0.join("bad.toml");
    fs::write(&path, "[server]\nlisten_host = \"localhost\"\n").unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("not an IP address"));
}

#[test]
fn invalid_duration_refuses_startup() {
    let dir = scratch("invalid-duration");
    let path = dir.0.join("bad.toml");
    fs::write(&path, "[storage]\ntxn_timeout = \"soon\"\n").unwrap();
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("invalid duration"));
}

#[test]
fn startup_applies_configured_query_limits() {
    let dir = scratch("query-limits");
    let path = dir.0.join("query.toml");
    fs::write(
        &path,
        format!(
            "[server]\nmax_concurrent_queries = 3\nqueue_timeout = '2s'\n[query]\nquery_timeout = '7s'\n[storage]\ndata_dir = '{}'\n",
            dir.0.join("data").display()
        ),
    )
    .unwrap();

    let engine = ferrolap_server::run_with(Some(&path)).unwrap();
    assert_eq!(
        engine.query_limits(),
        (
            3,
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(7),
        )
    );
}

#[test]
fn s3_backend_refuses_startup_with_nonzero_exit() {
    // M4 Q7 定案第 3 条：backend = s3 启动失败，进程非零退出（DEP-06 Unsupported）。
    let dir = scratch("s3-backend");
    let path = dir.0.join("s3.toml");
    fs::write(
        &path,
        "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"data\"\nbackend = \"s3\"\n",
    )
    .unwrap();
    let output = Command::new(bin())
        .current_dir(&dir.0)
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("unsupported: s3 backend unsupported in current phase"),
        "{stderr}"
    );
}

#[test]
fn unknown_backend_refuses_startup_as_invalid_argument() {
    // M4 Q7 定案第 3 条：未知 backend 值返回 InvalidArgument，不回退到 memory。
    let dir = scratch("unknown-backend");
    let path = dir.0.join("unknown.toml");
    fs::write(
        &path,
        "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"data\"\nbackend = \"tape\"\n",
    )
    .unwrap();
    let output = Command::new(bin())
        .current_dir(&dir.0)
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("invalid argument"), "{stderr}");
    assert!(stderr.contains("tape"), "{stderr}");
    assert!(
        !dir.0.join("data").exists(),
        "invalid configuration must not create the data directory"
    );
}
