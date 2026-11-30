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

/// 以 `backend = "s3"` 启动 ferrolapd；`s3_section` 为空时不写 `[storage.s3]`。
/// 凭据用占位值，不连接真实服务。
fn run_s3(tag: &str, s3_section: &str, credentials: bool) -> (Option<i32>, String) {
    let dir = scratch(tag);
    let path = dir.0.join("s3.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"data\"\nbackend = \"s3\"\n{s3_section}"
        ),
    )
    .unwrap();
    let mut command = Command::new(bin());
    command.current_dir(&dir.0).arg("--config").arg(&path);
    if credentials {
        command
            .env("AWS_ACCESS_KEY_ID", "placeholder-id")
            .env("AWS_SECRET_ACCESS_KEY", "placeholder-secret");
    } else {
        command
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY");
    }
    let output = command.output().unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains("placeholder-secret"), "{stderr}");
    (output.status.code(), stderr)
}

/// 对任何请求都回 200 的 HTTP 服务：不支持只创建写（第二次 Create 也成功）。
fn always_ok_server() -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut length = 0usize;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let header = line.trim_end().to_ascii_lowercase();
                        if header.is_empty() {
                            break;
                        }
                        if let Some(value) = header.strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0u8; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    let reply = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"probe\"\r\n\r\n";
                    if writer.write_all(reply.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    endpoint
}

#[test]
fn s3_backend_requires_its_section_and_credentials() {
    // 存储设计 §4.2：缺 `[storage.s3]` 或缺凭据环境变量时 InvalidArgument，非零退出。
    let (code, stderr) = run_s3("s3-no-section", "", true);
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("requires a [storage.s3] section"),
        "{stderr}"
    );
    let section = "[storage.s3]\nendpoint = \"http://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\n";
    let (code, stderr) = run_s3("s3-no-credentials", section, false);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("AWS_ACCESS_KEY_ID"), "{stderr}");
    let (code, stderr) = run_s3(
        "s3-unknown-key",
        "[storage.s3]\nendpoint = \"http://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\nsecret = \"x\"\n",
        true,
    );
    assert_eq!(code, Some(1));
    assert!(stderr.contains("secret"), "{stderr}");
}

#[test]
fn s3_backend_refuses_https_with_nonzero_exit() {
    // 阶段 0 只支持 http：https endpoint 返回 Unsupported，拒绝启动。
    let section = "[storage.s3]\nendpoint = \"https://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\n";
    let (code, stderr) = run_s3("s3-https", section, true);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("unsupported"), "{stderr}");
    assert!(stderr.contains("https"), "{stderr}");
}

#[test]
fn s3_backend_refuses_startup_when_the_conditional_write_probe_fails() {
    // 存储设计 §4.4：后端不支持只创建写（第二次 Create 也成功）时拒绝启动。
    let endpoint = always_ok_server();
    let section = format!("[storage.s3]\nendpoint = \"{endpoint}\"\nbucket = \"ferrolap-test\"\n");
    let (code, stderr) = run_s3("s3-probe", &section, true);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("unsupported"), "{stderr}");
    assert!(stderr.contains("conditional write probe"), "{stderr}");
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
