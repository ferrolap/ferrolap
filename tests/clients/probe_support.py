"""管理前台服务、临时口令和真实客户端进程。"""

import errno
import hashlib
import json
import os
import secrets
import selectors
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROBES = HERE / "probes"
ROOT = HERE.parent.parent


def env(name):
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"缺少环境变量 {name}，请参照 tests/clients/README.md")
    return value


def require_path(name, suffix="", executable=True):
    path = Path(env(name)) / suffix if suffix else Path(env(name))
    if not path.is_file() or (executable and not os.access(path, os.X_OK)):
        raise SystemExit(f"{name} 指向的文件不可用: {path}")
    return str(path.resolve()) if name not in ("PY84", "PY97") else os.path.abspath(path)


def private_file(path, contents):
    with open(path, "x", opener=lambda p, flags: os.open(p, flags, 0o600)) as output:
        output.write(contents)


def raise_interrupt(_signal, _frame):
    raise KeyboardInterrupt


def wait_for_port(stdout, log, stderr_path):
    deadline = time.monotonic() + 60
    pending = b""
    prefix = b"listening 127.0.0.1:"
    with selectors.DefaultSelector() as selector:
        selector.register(stdout, selectors.EVENT_READ)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not selector.select(timeout=remaining):
                raise RuntimeError(f"等待监听超时，请检查 {stderr_path}")
            # 直接读取就绪的字节，避免 readline 等待换行或预读下一行。
            chunk = os.read(stdout.fileno(), 4096)
            if not chunk:
                raise RuntimeError(f"服务在监听前退出，请检查 {stderr_path}")
            log.write(chunk)
            *lines, pending = (pending + chunk).split(b"\n")
            for line in lines:
                if line.startswith(prefix):
                    port = line.removeprefix(prefix).rstrip(b"\r")
                    if port.isdigit() and len(port) <= 5 and 0 < int(port) <= 65535:
                        return int(port)


@contextmanager
def server(out, max_connections=1024):
    out.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, raise_interrupt)
    # 用 Cargo 元数据定位 target，兼容环境变量及仓库的 Cargo 配置。
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"], cwd=ROOT))
    subprocess.run(["cargo", "build", "--locked", "--release", "-p", "ferrolap-server",
                    "--example", "probe_server"], cwd=ROOT, check=True)
    binary = Path(metadata["target_directory"]) / "release/examples/probe_server"
    scratch = Path(tempfile.mkdtemp(prefix="server-", dir=out))
    password = secrets.token_hex(24)
    private_file(scratch / "password", password + "\n")
    token = hashlib.sha1(hashlib.sha1(password.encode()).digest()).hexdigest().upper()
    config = scratch / "probe.toml"
    private_file(config, f"""[server]
listen_host = "127.0.0.1"
[mysql]
port = 0
max_connections = {max_connections}
[storage]
backend = "local"
data_dir = {json.dumps(str(scratch / "data"), ensure_ascii=False)}
[[auth.users]]
name = "root"
password_sha1 = "*{token}"
[[auth.users]]
name = "probe_empty"
password_sha1 = ""
""")
    with (scratch / "stderr.log").open("w") as errors:
        process = subprocess.Popen([str(binary), "--config", str(config)], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=errors, text=True, start_new_session=True)
        try:
            with (scratch / "stdout.log").open("wb") as output:
                port = wait_for_port(process.stdout, output, errors.name)
            yield port, process.pid, scratch / "password"
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=45)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise RuntimeError("服务在 stdin EOF 后 45 秒内未关闭")
            finally:
                process.stdout.close()


class ClientLaunchError(OSError):
    pass


class Client:
    def __init__(self, name, kind, executable, jar=None):
        self.name = name
        self.kind = kind
        self.executable = executable
        self.jar = jar

    def command(self, port, password, user="root", database=None, flags=()):
        child = os.environ.copy()
        child.pop("PROBE_DB", None)
        child.update(PROBE_PORT=str(port), PROBE_USER=user, MYSQL_PWD=password,
                     MYSQL_HISTFILE=os.devnull)
        if database:
            child["PROBE_DB"] = database
        if self.kind == "cli":
            child["PROBE_MYSQL"] = self.executable
            args = [str(PROBES / "cli.sh"), *flags]
            if database:
                args.append(f"--database={database}")
        elif self.kind == "jdbc":
            args = [self.executable, "-cp", self.jar, str(PROBES / "Probe.java")]
        else:
            args = [self.executable, "-u", str(PROBES / f"{self.kind}_probe.py")]
        return args, child

    def run(self, port, password, log, sql="", user="root", database=None, flags=(),
            loader_trace=False, timeout=45, env_overrides=None):
        args, child = self.command(port, password, user, database, flags)
        for key, value in (env_overrides or {}).items():
            if value is None:
                child.pop(key, None)
            else:
                child[key] = value
        if loader_trace:
            child["LD_DEBUG"] = "files"
            child["LD_DEBUG_OUTPUT"] = str(log.with_suffix(".loader"))
        with log.open("w") as output:
            try:
                return subprocess.run(args, env=child, input=sql, text=True, stdout=output,
                                      stderr=subprocess.STDOUT, timeout=timeout).returncode
            except OSError as exc:
                if exc.errno not in (errno.ENOENT, errno.EACCES, errno.ENOEXEC):
                    raise
                print(exc, file=output)
                raise ClientLaunchError(str(exc)) from exc


def tsv(path, rows):
    with path.open("w", encoding="utf-8") as output:
        for row in rows:
            output.write("\t".join(str(value).replace("\t", " ").replace("\n", " ")
                                   .replace("\r", " ") for value in row) + "\n")
