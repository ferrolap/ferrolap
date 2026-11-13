use std::fs;
use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_ferrolapd")
}

fn sample_config() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conf/ferrolap.toml")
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
    let output = Command::new(bin())
        .arg("--config")
        .arg(sample_config())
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
}

#[test]
fn postgres_enabled_refuses_startup() {
    let dir = std::env::temp_dir().join("ferrolapd-postgres-test");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("bad.toml");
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
    let _ = fs::remove_file(path);
}

#[test]
fn empty_root_password_off_loopback_refuses_startup() {
    let dir = std::env::temp_dir().join("ferrolapd-root-test");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("wide.toml");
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
    let _ = fs::remove_file(path);
}
