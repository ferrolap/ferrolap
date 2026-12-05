"""记录 §3 的实际握手、客户端诊断与动态加载证据。"""

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from capture_proxy import Proxy
from probe_support import Client, env, require_path, server, tsv


def fingerprint(client):
    if client.kind == "cli":
        version = subprocess.check_output([client.executable, "--no-defaults",
                                           "--no-login-paths", "--version"], text=True)
        binary = client.executable
        home = Path(binary).parent.parent
        archive = home.parent / "dl" / (home.name + ".tar.xz")
        if archive.is_file():
            with archive.open("rb") as package:
                version += f"tarball SHA-256 {hashlib.file_digest(package, 'sha256').hexdigest()}  {archive.name}\n"
        else:
            version += f"未找到安装包 {archive.name}，可按 README 单独核对 SHA-256。\n"
    else:
        output = subprocess.check_output([
            client.executable, "-c",
            "import MySQLdb._mysql as m; from importlib.metadata import version;"
            "print(m.__file__); print(version('mysqlclient')); print(m.get_client_info())"
        ], text=True)
        binary, version = output.split("\n", 1)
    links = subprocess.check_output(["ldd", binary], text=True, stderr=subprocess.STDOUT)
    return version + links


def client_error(raw):
    cli = re.search(r"^ERROR (\d+) \(([A-Z0-9]{5})\):", raw, re.MULTILINE)
    if cli:
        return cli.groups()
    # mysqlclient 的异常元组带 errno，SQLSTATE 从线上 ERR 包单独记录。
    python = re.search(r"^MySQLdb\.\w+: \((\d+),", raw, re.MULTILINE)
    return (python[1] if python else "—", "—")


def authswitch_only_success(events, rc):
    """该连接的第一条 login 必须是 caching_sha2_password，随后按序出现 AuthSwitchRequest(mysql_native_password)、认证 OK。"""
    if rc != 0:
        return False
    by_connection = {}
    for event in events:
        by_connection.setdefault(event["connection"], []).append(event)
    for stream in by_connection.values():
        first_login = next((event for event in stream if event["event"] == "login"), None)
        if first_login is None or first_login.get("plugin") != "caching_sha2_password":
            continue
        seen_switch = False
        started = False
        for event in stream:
            if event is first_login:
                started = True
                continue
            if not started:
                continue
            kind = event["event"]
            if not seen_switch and kind == "auth_switch" and event.get("plugin") == "mysql_native_password":
                seen_switch = True
            elif seen_switch and kind == "ok" and event.get("command_id") == 0:
                return True
            elif kind == "err" and event.get("command_id") == 0:
                break
            elif kind == "login":
                break
    return False


def run_authswitch(out, port, password, clients):
    out.mkdir(parents=True, exist_ok=True)
    plugin_dir = (Path(env("MYSQL97_HOME")) / "lib/plugin").resolve()
    plugin = plugin_dir / "mysql_native_password.so"
    overview = ["# PQ-HS-09 实测记录", "",
                "| 变体 | 客户端 | 凭据 | 客户端首个登录包插件 | AuthSwitchRequest | 认证终包 | 线上 errno / SQLSTATE | 客户端 errno / SQLSTATE | 观察到插件加载 | 退出码 |",
                "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    sections = [f"tarball 插件文件 `{plugin}` 存在 = {plugin.is_file()}。"
                "表中的「—」表示未捕获或该来源未提供该字段。\n",
                "## 客户端指纹\n"]
    for client in clients:
        sections.append(f"### {client.name}\n\n```text\n{fingerprint(client)}```\n")

    modes = {
        "default": "使用客户端编译期插件目录。官方 tarball 的默认目录为 "
                   "`/usr/local/mysql/lib/plugin`。若 tarball 只解压到其他位置且该目录未安装插件，"
                   "日志中的 2059 来自该路径加载失败。",
        "plugin-dir": "§3 主观察组，对应插件目录配置正确的标准安装。CLI 使用 `--plugin-dir`，"
                      "mysqlclient 使用 `LIBMYSQL_PLUGIN_DIR`。客户端使用各自的默认认证插件。",
        "default-auth": "CLI 补充对照。指定插件目录并通过 "
                        "`--default-auth=mysql_native_password` 配置客户端首个登录包插件。",
        "authswitch": "强制客户端首个登录包为 `caching_sha2_password`，同时提供可加载的 "
                      "`mysql_native_password` 插件，检验能否仅靠 AuthSwitch 连通。"
                      "CLI 使用 `--plugin-dir` 与 `--default-auth=caching_sha2_password`；"
                      "mysqlclient 使用 `LIBMYSQL_PLUGIN_DIR` 与 `auth_plugin`；"
                      "PyMySQL 使用库内 `_DEFAULT_AUTH_PLUGIN` 测试钩子；"
                      "Connector/J 设置 `defaultAuthenticationPlugin`。",
    }
    rows = []
    samples = []
    attempts = []
    for mode, description in modes.items():
        sections.append(f"## {mode}\n\n{description}\n")
        cohort = list(clients)
        if mode == "authswitch":
            cohort.extend(extra_authswitch_clients())
        for client in cohort:
            if mode == "default-auth" and client.kind != "cli":
                continue
            flags = ()
            # 清理继承值，避免默认组意外用到宿主环境的插件目录。
            overrides = {"LIBMYSQL_PLUGIN_DIR": None, "PROBE_AUTH_PLUGIN": None}
            if mode == "authswitch":
                overrides["PROBE_AUTH_PLUGIN"] = "caching_sha2_password"
            if mode != "default":
                if client.kind == "cli":
                    flags = (f"--plugin-dir={plugin_dir}",)
                    if mode == "default-auth":
                        flags += ("--default-auth=mysql_native_password",)
                    elif mode == "authswitch":
                        flags += ("--default-auth=caching_sha2_password",)
                elif client.kind == "mysqlclient":
                    overrides["LIBMYSQL_PLUGIN_DIR"] = str(plugin_dir)
            sections.append(f"### {client.name}\n")
            terminals = {}
            for label, user, credential in (
                ("correct", "root", password), ("wrong", "root", "wrong-probe-password"),
                ("unknown", "probe_unknown", password),
            ):
                prefix = out / f"{client.name}-{mode}-{label}"
                capture = out / (prefix.name + ".jsonl")
                capture.unlink(missing_ok=True)
                log = out / (prefix.name + ".log")
                for old in out.glob(prefix.name + ".loader.*"):
                    old.unlink()
                with Proxy(port, capture) as proxy:
                    try:
                        rc = client.run(proxy.port, credential, log, user=user, flags=flags,
                                        loader_trace=True, env_overrides=overrides)
                    except subprocess.TimeoutExpired:
                        rc = "超时"
                    events = proxy.drain()

                auth = [event for event in events
                        if event["event"] in ("greeting", "login", "auth_switch", "auth_switch_response")
                        or (event["event"] in ("ok", "err") and event.get("command_id") == 0)]
                terminal = next((item for item in reversed(auth) if item["event"] in ("ok", "err")), {})
                terminals[label] = terminal
                login = next((item.get("plugin") for item in auth if item["event"] == "login"), None)
                switches = [item["plugin"] for item in auth if item["event"] == "auth_switch"]
                traces = sorted(out.glob(prefix.name + ".loader.*"))
                native_load = [line.strip() for trace in traces
                               for line in trace.read_text(errors="replace").splitlines()
                               if "mysql_native_password.so" in line]
                loaded = any("opening file=" in entry for entry in native_load)
                load_status = ("是" if loaded else "未观察到") if traces else "无加载日志"
                raw = log.read_text(errors="replace")
                errno, state = client_error(raw)
                wire_result = terminal.get("event", "无终包").upper()
                wire_error = f"{terminal.get('errno') or '—'} / {terminal.get('sqlstate') or '—'}"
                switch = ", ".join(switches) or "未捕获"
                overview.append(f"| {mode} | {client.name} | {label} | {login or '—'} | {switch} | "
                                f"{wire_result} | {wire_error} | {errno} / {state} | {load_status} | {rc} |")
                sections.append(f"#### {label}\n\n"
                                f"参数 `{list(flags)}`，`LIBMYSQL_PLUGIN_DIR` "
                                f"`{overrides['LIBMYSQL_PLUGIN_DIR'] or '未设置'}`。"
                                f"加载日志 `{[trace.name for trace in traces]}`。\n"
                                f"\n```text\n{json.dumps(auth, ensure_ascii=False, indent=2)}\n"
                                f"{raw}\n"
                                f"{chr(10).join(native_load) or '加载日志无 mysql_native_password.so 条目'}\n```\n")
                rows.append(("PQ-HS-09", client.name, "RECORD",
                             f"{mode}/{label} rc={rc} AuthSwitch={switch} 终包={wire_result} "
                             f"线上={wire_error} 客户端={errno} / {state} 插件加载={load_status}，"
                             f"见 {log.name} 和 {capture.name}"))
                if label == "correct":
                    first = login or "—"
                    ok = authswitch_only_success(auth, rc)
                    attempts.append((mode, client.name, first, switch, wire_result, rc, ok))
                    if ok:
                        samples.append((mode, client.name, first, log.name, capture.name))
                if label == "correct" and mode == "default" and client.kind == "mysqlclient":
                    init = [item["sql"] or item["name"] for item in events
                            if item["event"] == "command" and item["name"] != "COM_QUIT"]
                    rows.append(("PQ-MC-02", client.name, "RECORD", json.dumps(init, ensure_ascii=False)))

            # 对比线上报错，完整文案保留在各用例明细中。
            errors = [terminals[label] for label in ("wrong", "unknown")]
            if all(e.get("event") == "err" for e in errors):
                normalized = [re.sub(r"for user '[^']+'", "for user '<user>'", e["message"])
                              for e in errors]
                sections.append("错误密码与未知用户的认证终包均为 1045 / 28000 = "
                                f"{all((e['errno'], e['sqlstate']) == (1045, '28000') for e in errors)}。"
                                f"归一化报错一致 = {normalized[0] == normalized[1]}。\n")
    summary = ["## 仅靠 AuthSwitch 的成功样本\n",
               "判定标准：正确口令下，同一连接内按顺序出现客户端首个登录包 "
               "`caching_sha2_password`、`AuthSwitchRequest(mysql_native_password)` "
               "与认证 OK，且退出码为 0。\n"]
    if samples:
        summary.append(f"共 {len(samples)} 条成功样本：\n")
        for mode, name, first, log_name, capture_name in samples:
            summary.append(f"- `{mode}` / `{name}`，客户端首个登录包 `{first}`，"
                           f"见 `{log_name}` 与 `{capture_name}`。\n")
    else:
        summary.append("本次未获得成功样本。已尝试的正确口令组合与结果：\n")
        for mode, name, first, switch, result, rc, _ok in attempts:
            summary.append(f"- `{mode}` / `{name}`：客户端首个登录包 `{first}`，AuthSwitch `{switch}`，"
                           f"终包 {result}，退出码 {rc}。\n")
    (out / "authswitch_9x.md").write_text("\n".join(overview + [""] + sections + summary),
                                          encoding="utf-8")
    tsv(out / "authswitch_9x.tsv", rows)
    return rows


def extra_authswitch_clients():
    extras = []
    java_home, jar_dir, py84 = (os.environ.get("JAVA_HOME"), os.environ.get("CONNECTOR_J_DIR"),
                                os.environ.get("PY84"))
    if java_home and jar_dir:
        java = Path(java_home) / "bin/java"
        jar = Path(jar_dir) / "mysql-connector-j-9.7.0.jar"
        if java.is_file() and jar.is_file():
            extras.append(Client("jdbc-9.7.0", "jdbc", str(java.resolve()),
                                 str(jar.resolve())))
    if py84 and Path(py84).is_file():
        extras.append(Client("pymysql-1.2.4", "pymysql", py84))
    return extras


def clients_9x():
    return [Client("cli-9.7.4.1", "cli", require_path("MYSQL97_HOME", "bin/mysql")),
            Client("mysqlclient-9.7.4.1", "mysqlclient", require_path("PY97"))]


if __name__ == "__main__":
    out = Path(sys.argv[1]).resolve()
    clients = clients_9x()
    try:
        with server(out) as (port, _, credential):
            run_authswitch(out, port, credential.read_text().strip(), clients)
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(f"AuthSwitch 记录中止: {exc}")
