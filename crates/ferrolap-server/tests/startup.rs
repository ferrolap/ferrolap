use std::fs;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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

struct Reap {
    status: std::process::ExitStatus,
    killed: bool,
}

/// `timeout` 内没有退出就 SIGKILL，并一直等到子进程被回收。
fn wait_reap(child: &mut std::process::Child, timeout: std::time::Duration) -> Reap {
    use std::time::Instant;

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Reap {
                status,
                killed: false,
            };
        }
        if Instant::now() >= deadline {
            let _ = Command::new("kill")
                .args(["-KILL", &child.id().to_string()])
                .status();
            let kill_deadline = Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    return Reap {
                        status,
                        killed: true,
                    };
                }
                if Instant::now() >= kill_deadline {
                    return Reap {
                        status: child.wait().unwrap(),
                        killed: true,
                    };
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// 成功启动后进程会一直监听，直到收到 SIGTERM。失败路径自己退出。
fn output_and_stop(command: &mut Command) -> std::process::Output {
    use std::io::Read;
    use std::process::{Output, Stdio};
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdout_pipe = child.stdout.take().unwrap();
    let mut stderr_pipe = child.stderr.take().unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ready);
    let stdout_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            match stdout_pipe.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf
                        .windows(b"ferrolapd ready".len())
                        .any(|window| window == b"ferrolapd ready")
                    {
                        flag.store(true, Ordering::SeqCst);
                    }
                }
                Err(_) => break,
            }
        }
        buf
    });
    let stderr_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            match stderr_pipe.read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        }
        buf
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if ready.load(Ordering::SeqCst) || Instant::now() > deadline {
            let _ = Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = wait_reap(&mut child, Duration::from_secs(10)).status;
    Output {
        status,
        stdout: stdout_handle.join().unwrap(),
        stderr: stderr_handle.join().unwrap(),
    }
}

const IMPLICIT_BACKEND_WARNING: &str =
    "WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失";

#[test]
fn version_without_args() {
    let output = Command::new(bin()).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("ferrolapd 0.1.0"));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains(IMPLICIT_BACKEND_WARNING), "{stderr}");
}

#[test]
fn warns_only_when_storage_backend_is_omitted() {
    for (body, expected_warnings) in [
        ("", 1),
        ("[storage]\n# backend = 'memory'\n", 1),
        ("storage.backend = 'memory'\n", 0),
        ("storage = { backend = \"memory\" }\n", 0),
        ("[storage]\nbackend = \"memory\"\n", 0),
        ("[storage]\nbackend = \"local\"\n", 0),
    ] {
        let dir = scratch("backend-warning");
        let path = dir.0.join("ferrolap.toml");
        let body = format!("{body}\n[http]\nport = 0\n[mysql]\nport = 0\n");
        fs::write(&path, &body).unwrap();
        let mut command = Command::new(bin());
        command.current_dir(&dir.0).arg("--config").arg(&path);
        let output = output_and_stop(&mut command);
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{body:?}: {stderr}");
        assert_eq!(
            stderr.matches(IMPLICIT_BACKEND_WARNING).count(),
            expected_warnings,
            "{body:?}: {stderr}"
        );
    }
}

#[test]
fn sample_config_starts_and_exits() {
    let dir = scratch("sample");
    let mut body = fs::read_to_string(sample_config()).unwrap();
    body = body.replace(
        r#"data_dir = "./data""#,
        &format!(r#"data_dir = "{}""#, dir.0.join("data").display()),
    );
    body = body.replace("port = 8030", "port = 0");
    body = body.replace("port = 9030", "port = 0");
    let path = dir.0.join("ferrolap.toml");
    fs::write(&path, body).unwrap();
    let mut command = Command::new(bin());
    command.arg("--config").arg(&path);
    let output = output_and_stop(&mut command);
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

fn write_listen_config(dir: &ScratchDir, listeners: &str) -> std::path::PathBuf {
    let path = dir.0.join("ferrolap.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n{listeners}",
            dir.0.join("data").display()
        ),
    )
    .unwrap();
    path
}

fn spawn_piped(
    path: &std::path::Path,
) -> (std::process::Child, Arc<Mutex<String>>, Arc<Mutex<String>>) {
    use std::process::Stdio;

    let mut child = Command::new(bin())
        .arg("--config")
        .arg(path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let out = Arc::new(Mutex::new(String::new()));
    let err = Arc::new(Mutex::new(String::new()));
    let out_captured = Arc::clone(&out);
    let err_captured = Arc::clone(&err);
    std::thread::spawn(move || drain_pipe(stdout, out_captured));
    std::thread::spawn(move || drain_pipe(stderr, err_captured));
    (child, out, err)
}

fn drain_pipe(mut pipe: impl std::io::Read, into: Arc<Mutex<String>>) {
    let mut tmp = [0u8; 256];
    loop {
        match pipe.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => into
                .lock()
                .unwrap()
                .push_str(&String::from_utf8_lossy(&tmp[..n])),
        }
    }
}

fn wait_for_stdout(seen: &Mutex<String>, marker: &str) -> String {
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let text = seen.lock().unwrap().clone();
        if text.contains(marker) {
            return text;
        }
        assert!(
            Instant::now() < deadline,
            "missing {marker}: {text} / still waiting"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn mysql_bind_failure_exits_nonzero() {
    let dir = scratch("mysql-bind");
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port();
    let path = write_listen_config(&dir, &format!("[mysql]\nport = {port}\n[http]\nport = 0\n"));
    let (mut child, stdout, stderr) = spawn_piped(&path);
    let reap = wait_reap(&mut child, std::time::Duration::from_secs(20));
    let out = stdout.lock().unwrap().clone();
    let err = stderr.lock().unwrap().clone();
    assert!(!reap.killed, "bind failure hung\n{out}\n{err}");
    assert!(!reap.status.success(), "{out}\n{err}");
    assert!(err.contains("bind mysql listener"), "{err}");
    assert!(!out.contains("ferrolapd ready"), "{out}");
    drop(held);
}

#[test]
fn http_disabled_keeps_mysql_accepting_until_signaled() {
    use std::io::Read;

    let dir = scratch("http-off");
    let path = write_listen_config(&dir, "[mysql]\nport = 0\n[http]\nenabled = false\n");
    let (mut child, stdout, stderr) = spawn_piped(&path);
    let text = wait_for_stdout(&stdout, "ferrolapd ready");
    assert!(
        !text.contains("http listening"),
        "{text}\n{}",
        stderr.lock().unwrap()
    );
    let addr = text
        .lines()
        .find_map(|line| line.strip_prefix("mysql listening "))
        .expect("mysql address");
    let mut mysql = std::net::TcpStream::connect(addr).unwrap();
    mysql
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0u8; 8];
    assert!(mysql.read(&mut buf).unwrap() > 0, "mysql did not greet");
    assert!(child.try_wait().unwrap().is_none(), "process exited early");
    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    let reap = wait_reap(&mut child, std::time::Duration::from_secs(10));
    assert!(!reap.killed, "{}", stderr.lock().unwrap());
    assert!(reap.status.success(), "{:?}", reap.status);
}

#[test]
fn sigterm_serves_shutting_down_then_exits() {
    use std::io::{Read, Write};
    use std::sync::atomic::AtomicBool;

    let dir = scratch("sigterm");
    let path = write_listen_config(&dir, "[mysql]\nport = 0\n[http]\nport = 0\n");
    let (mut child, stdout, stderr) = spawn_piped(&path);
    let text = wait_for_stdout(&stdout, "ferrolapd ready");
    let addr = text
        .lines()
        .find_map(|line| line.strip_prefix("http listening "))
        .expect("http address")
        .to_owned();
    let saw = Arc::new(Mutex::new(String::new()));
    let saw_ok = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let saw_poll = Arc::clone(&saw);
    let ok_poll = Arc::clone(&saw_ok);
    let stop_poll = Arc::clone(&stop);
    let poller = std::thread::spawn(move || {
        while !stop_poll.load(Ordering::SeqCst) {
            let Ok(mut stream) = std::net::TcpStream::connect(&addr) else {
                continue;
            };
            stream
                .set_read_timeout(Some(std::time::Duration::from_millis(200)))
                .unwrap();
            let _ = write!(
                stream,
                "GET /api/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            );
            let mut body = String::new();
            let _ = stream.read_to_string(&mut body);
            if body.contains("\"status\":\"ok\"") {
                ok_poll.store(true, Ordering::SeqCst);
            }
            if body.contains("\"status\":\"shutting_down\"") {
                *saw_poll.lock().unwrap() = body;
                break;
            }
        }
    });
    let ready_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !saw_ok.load(Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < ready_deadline,
            "health did not answer ok before the signal"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let _ = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    let reap = wait_reap(&mut child, std::time::Duration::from_secs(10));
    stop.store(true, Ordering::SeqCst);
    poller.join().unwrap();
    let body = saw.lock().unwrap().clone();
    assert!(
        body.contains("\"status\":\"shutting_down\""),
        "stdout:\n{text}\nstderr:\n{}\nbody:\n{body}",
        stderr.lock().unwrap()
    );
    assert!(body.contains("\"live\":true"), "{body}");
    assert!(body.contains("\"ready\":false"), "{body}");
    assert!(!reap.killed, "shutdown hung");
    assert!(
        reap.status.success(),
        "{:?} {}",
        reap.status,
        stderr.lock().unwrap()
    );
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

const PLACEHOLDER_KEY_ID: &str = "AKIDPLACEHOLDER7Q2Z";
const PLACEHOLDER_SECRET: &str = "placeholder-secret-5f3c9e";

/// 以 `backend = "s3"` 启动 ferrolapd；`s3_section` 为空时不写 `[storage.s3]`。
/// 凭据用占位值，不连接真实服务；断言两个占位凭据都不出现在 stdout / stderr。
fn run_s3(tag: &str, s3_section: &str, credentials: bool) -> (Option<i32>, String) {
    let dir = scratch(tag);
    let path = dir.0.join("s3.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nport = 0\n[storage]\ndata_dir = \"data\"\nbackend = \"s3\"\n{s3_section}"
        ),
    )
    .unwrap();
    let mut command = Command::new(bin());
    command.current_dir(&dir.0).arg("--config").arg(&path);
    if credentials {
        command
            .env("AWS_ACCESS_KEY_ID", PLACEHOLDER_KEY_ID)
            .env("AWS_SECRET_ACCESS_KEY", PLACEHOLDER_SECRET);
    } else {
        command
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY");
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for text in [&stdout, &stderr] {
        assert!(!text.contains(PLACEHOLDER_KEY_ID), "{text}");
        assert!(!text.contains(PLACEHOLDER_SECRET), "{text}");
    }
    (output.status.code(), stderr)
}

/// 一次收到的 HTTP 请求：方法、路径与 `If-None-Match` 头。
type SeenRequest = (String, String, Option<String>);

/// 对任何请求都回 200 的 HTTP 服务：不支持只创建写（第二次 Create 也成功）。
/// 返回 endpoint 与收到的请求记录。
fn always_ok_server() -> (String, Arc<Mutex<Vec<SeenRequest>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut request_line = String::new();
                    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                        return;
                    }
                    let mut parts = request_line.split_whitespace();
                    let method = parts.next().unwrap_or("").to_owned();
                    let target = parts.next().unwrap_or("").to_owned();
                    let mut length = 0usize;
                    let mut if_none_match = None;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let header = line.trim_end();
                        if header.is_empty() {
                            break;
                        }
                        let Some((name, value)) = header.split_once(':') else {
                            continue;
                        };
                        let name = name.trim().to_ascii_lowercase();
                        let value = value.trim();
                        if name == "content-length" {
                            length = value.parse().unwrap_or(0);
                        } else if name == "if-none-match" {
                            if_none_match = Some(value.to_owned());
                        }
                    }
                    let mut body = vec![0u8; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    log.lock().unwrap().push((method, target, if_none_match));
                    let reply = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"probe\"\r\n\r\n";
                    if writer.write_all(reply.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (endpoint, seen)
}

#[test]
fn s3_backend_requires_its_section_and_credentials() {
    // 存储设计 §4.2：缺 `[storage.s3]` 或缺凭据环境变量时 InvalidArgument，非零退出。
    let (code, stderr) = run_s3("s3-no-section", "", true);
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("invalid argument") && stderr.contains("requires a [storage.s3] section"),
        "{stderr}"
    );
    let section = "[storage.s3]\nendpoint = \"http://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\n";
    let (code, stderr) = run_s3("s3-no-credentials", section, false);
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"),
        "{stderr}"
    );
}

#[test]
fn s3_section_rejects_unknown_keys_without_echoing_them() {
    // `deny_unknown_fields`：配置里误写的凭据键被拒绝，值不回显到 stderr。
    let (code, stderr) = run_s3(
        "s3-unknown-key",
        "[storage.s3]\nendpoint = \"http://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\nsecret_access_key = \"config-secret-value-81d2\"\n",
        true,
    );
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("unknown field `secret_access_key`"),
        "{stderr}"
    );
    assert!(!stderr.contains("config-secret-value-81d2"), "{stderr}");
}

#[test]
fn s3_backend_refuses_https_with_nonzero_exit() {
    // 阶段 0 只支持 http：https endpoint 返回 Unsupported，拒绝启动；与凭据是否齐全无关。
    let section = "[storage.s3]\nendpoint = \"https://127.0.0.1:9\"\nbucket = \"ferrolap-test\"\n";
    for credentials in [true, false] {
        let (code, stderr) = run_s3("s3-https", section, credentials);
        assert_eq!(code, Some(1));
        assert!(
            stderr.contains("unsupported: storage.s3.endpoint: https is not supported"),
            "{stderr}"
        );
    }
}

#[test]
fn s3_backend_refuses_startup_when_the_conditional_write_probe_fails() {
    // 存储设计 §4.4：后端不支持只创建写（第二次 Create 也成功）时拒绝启动，
    // 并删除探测对象。
    let (endpoint, seen) = always_ok_server();
    let section = format!("[storage.s3]\nendpoint = \"{endpoint}\"\nbucket = \"ferrolap-test\"\n");
    let (code, stderr) = run_s3("s3-probe", &section, true);
    assert_eq!(code, Some(1));
    assert!(
        stderr.contains("unsupported: object store conditional write probe at _ferrolap/probe/"),
        "{stderr}"
    );
    assert!(
        stderr.contains("second Create on an existing object returned HTTP 200"),
        "{stderr}"
    );
    let seen = seen.lock().unwrap().clone();
    let methods: Vec<&str> = seen.iter().map(|(m, _, _)| m.as_str()).collect();
    assert_eq!(methods, ["PUT", "PUT", "DELETE"], "{seen:?}");
    let key = &seen[0].1;
    assert!(
        key.starts_with("/ferrolap-test/_ferrolap/probe/"),
        "{seen:?}"
    );
    assert!(seen.iter().all(|(_, k, _)| k == key), "{seen:?}");
    assert_eq!(seen[0].2.as_deref(), Some("*"));
    assert_eq!(seen[1].2.as_deref(), Some("*"));
}

/// 本机 MinIO：真实 `ferrolapd` 进程经工厂与启动探测成功启动并关闭（退出码 0），
/// 前缀下不留探测对象。被显式运行但缺环境变量时直接失败。
#[test]
#[ignore = "需要本机 MinIO：FERROLAP_TEST_S3_ENDPOINT / _BUCKET 与 AWS 凭据环境变量"]
fn s3_ferrolapd_starts_and_closes_on_minio() {
    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must be set for the ignored S3 tests"))
    };
    let endpoint = var("FERROLAP_TEST_S3_ENDPOINT");
    let bucket = var("FERROLAP_TEST_S3_BUCKET");
    var("AWS_ACCESS_KEY_ID");
    var("AWS_SECRET_ACCESS_KEY");
    let prefix = format!("ferrolapd-startup-{}-{}", std::process::id(), {
        use std::hash::{BuildHasher, Hasher};
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u64(NEXT_PREFIX.fetch_add(1, Ordering::Relaxed));
        format!("{:016x}", hasher.finish())
    });
    let storage = ferrolap_common::StorageConfig {
        backend: ferrolap_common::StorageBackend::S3,
        s3: Some(ferrolap_common::StorageS3Config {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
            prefix: prefix.clone(),
            region: "us-east-1".to_owned(),
            allow_http: false,
        }),
        ..Default::default()
    };
    // 先建清理守卫：之后任一断言失败也会清理该前缀。
    let guard = MinioPrefix(ferrolap_storage_api::build_object_store(&storage).unwrap());
    let dir = scratch("s3-minio-start");
    let path = dir.0.join("s3.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nport = 0\n[storage]\ndata_dir = \"data\"\nbackend = \"s3\"\n[storage.s3]\nendpoint = \"{endpoint}\"\nbucket = \"{bucket}\"\nprefix = \"{prefix}\"\n"
        ),
    )
    .unwrap();
    let mut command = Command::new(bin());
    command.current_dir(&dir.0).arg("--config").arg(&path);
    let output = output_and_stop(&mut command);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    assert!(
        dir.0.join("data").join("LOCK").exists(),
        "LOCK file is created"
    );
    assert!(
        !dir.0.join("data").join("storage").exists(),
        "s3 writes no local objects"
    );
    let left = guard.purge();
    assert!(
        left.is_empty(),
        "the startup probe must leave no objects: {left:?}"
    );
}

/// MinIO 用例前缀守卫：`purge` 删除并返回删除前的对象；Drop（含 panic）时
/// 尽力清理，不掩盖原始失败。
struct MinioPrefix(Arc<dyn object_store::ObjectStore>);

impl MinioPrefix {
    fn purge(&self) -> Vec<String> {
        let store = Arc::clone(&self.0);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                use futures::TryStreamExt;
                let Ok(paths) = store
                    .list(None)
                    .map_ok(|meta| meta.location)
                    .try_collect::<Vec<_>>()
                    .await
                else {
                    return vec!["<list failed>".to_owned()];
                };
                for path in &paths {
                    let _ = object_store::ObjectStoreExt::delete(store.as_ref(), path).await;
                }
                paths.iter().map(ToString::to_string).collect()
            })
    }
}

impl Drop for MinioPrefix {
    fn drop(&mut self) {
        let _ = self.purge();
    }
}

static NEXT_PREFIX: AtomicU64 = AtomicU64::new(0);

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
