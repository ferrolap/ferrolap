"""以单个 PyMySQL 进程保持空闲连接，采集 probe_server（release 构建）的 RSS。

正式签收应测量发布二进制 ferrolapd；本入口不改为拉起 ferrolapd。
"""

import hashlib
import os
import platform
import resource
import subprocess
import sys
import time
from contextlib import ExitStack, closing, suppress
from pathlib import Path

from probe_support import ROOT, require_path, server


def sample(pid):
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    return {key[:-1]: int(value) for key, value, unit in
            (line.split() for line in status if line.startswith(("VmRSS:", "VmHWM:")))
            if unit == "kB"}


def socket_count(pid):
    count = 0
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        # 目录枚举后，服务端可能已关闭某个描述符。
        with suppress(FileNotFoundError):
            count += os.readlink(fd).startswith("socket:[")
    return count


def measure(out, count):
    import pymysql

    class IdleConnection(pymysql.connections.Connection):
        # 只完成认证。问候和默认握手响应已使用 utf8mb4；
        # 跳过默认 connect() 中的 SET NAMES，另用 autocommit=None 跳过 SET AUTOCOMMIT。
        def set_character_set(self, charset, collation=None):
            self.charset = charset
            self.collation = collation

    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip())
    with server(out, max_connections=max(1024, count + 1)) as (port, pid, credential):
        password = credential.read_text().strip()
        base = sample(pid)
        with ExitStack() as connections:
            idle_ids = set()
            for _ in range(count):
                conn = connections.enter_context(closing(IdleConnection(
                    host="127.0.0.1", port=port, user="root", password=password,
                    ssl_disabled=True, autocommit=None, connect_timeout=5)))
                idle_ids.add(conn.thread_id())
            time.sleep(5)
            samples = []
            for index in range(3):
                if index:
                    time.sleep(1)
                samples.append(sample(pid))
            # 在最后一次 RSS 采样后取证，先数 socket，再打开观察连接。
            # 进程在取证阶段异常视为取证失败（退出 2），不当作未跑完（退出 1）。
            sockets = None
            evidence_ok = False
            try:
                sockets = socket_count(pid)
                with closing(IdleConnection(
                        host="127.0.0.1", port=port, user="root", password=password,
                        ssl_disabled=True, autocommit=None, connect_timeout=5,
                        read_timeout=15)) as observer, observer.cursor() as cursor:
                    cursor.execute("SHOW PROCESSLIST")
                    sleeping = [row[0] for row in cursor.fetchall() if row[4] == "Sleep"]
                    observer_id = observer.thread_id()
                matched = len(idle_ids.intersection(sleeping))
                evidence_ok = matched == count
                processlist = (f"共 {len(sleeping)} 条 Sleep，其中 {matched} "
                               f"条匹配本次创建的连接 ID，观察连接 ID 为 {observer_id}。")
                if not evidence_ok:
                    processlist += f" 取证失败：匹配数 {matched} ≠ 建立数 {count}。"
            except (pymysql.MySQLError, OSError, IndexError) as exc:
                evidence_ok = False
                processlist = f"取证失败：{exc!r}。"
    peak = max(s["VmRSS"] for s in samples)
    delta = peak - base["VmRSS"]
    cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")), platform.machine())
    memory = Path("/proc/meminfo").read_text().splitlines()[0]
    dist = platform.freedesktop_os_release()["PRETTY_NAME"]
    rust = subprocess.check_output(["rustc", "--version"], cwd=ROOT, text=True).strip()
    digest = hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest()
    under_limit = peak * 1024 < 200_000_000
    if count == 1000:
        meets_gate = evidence_ok and under_limit
        gate = ("满足门槛" if meets_gate else "未满足门槛") + "：VmRSS " + (
            "低于" if under_limit else "达到或超过") + " 200 MB（十进制）"
        if not evidence_ok:
            gate += "，且连接取证失败"
    else:
        meets_gate = None
        gate = "门槛不适用（连接数与 1000 条的资源门禁口径不同）"
    evidence = "成功" if evidence_ok else "失败"
    gate_value = "满足" if meets_gate else ("不适用" if meets_gate is None else "未满足")
    report = f"""# PQ-RES-01 空闲连接 RSS

**E0 本地，已跑但非正式机型（正式口径 E4/E5 c6a.4xlarge 级 Ubuntu 24.04），不能代替签收数字。**
本入口测量的是探测用 `probe_server` 示例进程（release 构建），不是发布二进制 `ferrolapd`。正式签收应测量 `ferrolapd`；本次不改测量对象。

- 建立 {count} 条连接，稳定 5 秒后每隔 1 秒共采样三次。
- 0 连接基线 VmRSS / VmHWM 为 {base['VmRSS']} / {base['VmHWM']} KiB。
- 三次 VmRSS / VmHWM（KiB）为 {[(p['VmRSS'], p['VmHWM']) for p in samples]}。
- 测量完成：**是**。取证：**{evidence}**。门槛：**{gate_value}**。
- 门禁值 VmRSS（取最大，不扣基线）为 **{peak} KiB（{peak * 1024 / 1_000_000:.3f} MB）**，{gate}。
- RSS 增量为 {delta} KiB，每连接增量为 {delta / count:.3f} KiB。

## 采样后连接证据

- 服务端 PID {pid} 的 `/proc/{pid}/fd` 中有 {sockets if sockets is not None else "未统计"} 个 socket 描述符（含监听等 socket，在观察连接打开前统计）。
- 独立观察连接执行 `SHOW PROCESSLIST`：{processlist}

## 构建与机器指纹

- Git HEAD `{head}`
- 构建前 `git status --porcelain` {"非空（存在未提交改动）" if dirty else "为空"}。
- Cargo.lock SHA-256 `{digest}`
- `{rust}`，release 构建，系统 glibc malloc，未使用 jemalloc。
- CPU {cpu}，{os.cpu_count()} 个逻辑核，本进程可用 {len(os.sched_getaffinity(0))} 个逻辑核。
- 内存 {memory.split(':', 1)[1].strip()}。
- Linux `{platform.release()}`，{dist}。
"""
    (out / "idle_rss.md").write_text(report)
    print(f"测量完成=是 满足门槛={gate_value} 取证={evidence}；"
          f"{count} 条空闲连接 VmRSS {peak} KiB，见 {out / 'idle_rss.md'}")
    # 测量已完成时：取证失败或 N=1000 且超过门槛则返回 2，与未跑完的退出码 1 区分。
    if not evidence_ok or (count == 1000 and not under_limit):
        return 2
    return 0


if __name__ == "__main__":
    py84 = require_path("PY84")
    if os.path.abspath(sys.executable) != py84:
        os.execv(py84, [py84, __file__, *sys.argv[1:]])
    if len(sys.argv) not in (2, 3):
        print(f"用法: {sys.argv[0]} <outdir> [N=1000]", file=sys.stderr)
        sys.exit(64)
    out = Path(sys.argv[1]).resolve()
    try:
        count = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
    except ValueError:
        print("N 必须为正整数且小于 2^32", file=sys.stderr)
        sys.exit(64)
    if not 0 < count < 2**32:
        print("N 必须为正整数且小于 2^32", file=sys.stderr)
        sys.exit(64)
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < count + 64:
        print(f"文件描述符上限为 {soft}，请将 ulimit -n 提高到至少 {count + 64}",
              file=sys.stderr)
        sys.exit(64)
    out.mkdir(parents=True, exist_ok=True)
    try:
        sys.exit(measure(out, count))
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        (out / "idle_rss.md").write_text(f"# PQ-RES-01 空闲连接 RSS\n\n"
                                         f"**E0 本地，未跑完。测量完成：否。**\n\n{exc}\n")
        sys.exit(f"RSS 测量中止: {exc}")
