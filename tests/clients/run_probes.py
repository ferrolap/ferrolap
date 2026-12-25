"""按清单汇总真实客户端的逐项断言，通过抓包检查文本协议结果。"""

import json
import re
import socket
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from authswitch_9x import clients_9x, fingerprint, run_authswitch
from capture_proxy import Proxy
from probe_support import HERE, Client, ClientLaunchError, require_path, server, tsv

HS = {1, 2, 3, 4, 5, 7, 8, 10, 11, 12, 13}
COMMON = {1, 4, 5, 8, 9, 10, 11}
PLUGIN = "mysql_native_password"
REQUIRED = sum(1 << shift for shift in (3, 9, 13, 15, 16, 17, 19, 24))
NAMES = "SET NAMES utf8mb4"
CHARSETS = ("SELECT @@character_set_client, @@character_set_connection, "
            "@@character_set_results, @@collation_connection")
RESULTS = "SET character_set_results = NULL"
AUTOCOMMIT = "SET autocommit=1"
SERVER_STATUS_AUTOCOMMIT = 0x0002
SERVER_MORE_RESULTS_EXISTS = 0x0008
VAR_NAMES = """session.auto_increment_increment character_set_client character_set_connection
character_set_results character_set_server collation_server collation_connection init_connect
interactive_timeout license lower_case_table_names max_allowed_packet net_write_timeout
performance_schema sql_mode system_time_zone time_zone transaction_isolation wait_timeout""".split()
JDBC_VARIABLES = "SELECT  " + ", ".join(f"@@{name} AS {name.split('.')[-1]}" for name in VAR_NAMES)
SQL_MODE = ("ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,"
            "ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION")
DEFAULT_VARS = ["1", *(["utf8mb4"] * 4), "utf8mb4_general_ci", "utf8mb4_general_ci",
                "", "28800", "Apache-2.0", "0", "67108864", "60", "1",
                SQL_MODE, "UTC", "SYSTEM", "REPEATABLE-READ", "28800"]
MAX_PACKET = "SELECT @@max_allowed_packet"
SHOW_WARNINGS = "SHOW WARNINGS"
UNKNOWN_SET = "SET @@probe_unknown_variable = 1"
DATAFUSION = ["SET datafusion.execution.batch_size = 1",
              "SET `datafusion.execution.batch_size` = 1"]
INVALID_DATE = "SELECT CAST('0001-01-01' AS DATE)"
MISSING_TABLE = "SELECT * FROM probe_missing_table"
MISSING_COLUMN = "SELECT probe_missing_column FROM smoke"
MULTI_OK = "SELECT 41; SELECT 42"
MULTI_ERR = "SELECT 43; " + MISSING_TABLE + "; INSERT INTO smoke (id) VALUES (99)"
MULTI_REJECT = "INSERT INTO smoke (id) VALUES (99); SELECT 42"
VERSION = "select @@version_comment limit 1"
DATABASE = "SELECT DATABASE()"
CREATE = ("CREATE TABLE smoke (id INT NOT NULL, b BOOLEAN, ti TINYINT, si SMALLINT, bi BIGINT, "
          "f FLOAT, d DOUBLE, n DECIMAL(10,2), dt DATE, stamp DATETIME, j JSON, "
          "c CHAR(4), v VARCHAR(16), s STRING, bin VARBINARY) "
          "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1")
INSERT = ("INSERT INTO smoke VALUES "
          "(1,true,-8,-16,-64,2.0,2.0,1.20,'2024-02-29','2024-02-29 01:02:03',"
          "'{\"x\":1}','字','词','串',X'4142'),"
          "(2,false,NULL,NULL,NULL,2.0,2.0,NULL,NULL,'2024-02-29 01:02:03.123456',"
          "NULL,NULL,NULL,NULL,NULL)")
TYPES = "SELECT id,b,ti,si,bi,f,d,n,dt,stamp,j,c,v,s,bin FROM smoke WHERE id <= 2 ORDER BY id"
ROLLBACK_ROWS = "SELECT id FROM smoke WHERE id >= 3 ORDER BY id"
MULTI_ROWS = "SELECT count(*) FROM smoke WHERE id = 99"


def applicable(kind):
    entries = {pq("HS", n) for n in HS} | {pq("CM", n) for n in COMMON}
    by_client = {
        "cli": ("CLI", range(1, 5), (2, 3, 7)),
        "jdbc": ("JDBC", range(1, 5), ()),
        "pymysql": ("PY", (1, 2), (2, 3, 6, 7)),
        "mysqlclient": ("MC", (1,), (3,)),
    }
    group, numbers, commands = by_client[kind]
    return entries | {pq(group, n) for n in numbers} | {pq("CM", n) for n in commands}


def pq(group, index):
    return f"PQ-{group}-{index:02d}"


def check(condition, detail):
    if not condition:
        raise AssertionError(detail)


class ProductFailure(AssertionError):
    pass


def check_response(condition, detail):
    if not condition:
        raise ProductFailure(detail)


class Results:
    def __init__(self):
        self.rows = []
        self.gate = defaultdict(dict)
        self.failure_types = {}

    def verdict(self, client, id_, action):
        from pymysql import MySQLError

        failure_type = None
        try:
            detail = action() or "断言通过"
            status = "PASS"
        except (AssertionError, KeyError, ValueError, IndexError, TypeError, StopIteration,
                OSError, subprocess.TimeoutExpired, MySQLError) as exc:
            status, detail = "FAIL", str(exc) or type(exc).__name__
            if isinstance(exc, ProductFailure):
                failure_type = "产品"
            elif isinstance(exc, ClientLaunchError):
                failure_type = "环境"
        if client == "jdbc-26.10.0":
            self.rows.append((id_, client, "RECORD", f"{status}: {detail}"))
        else:
            self.rows.append((id_, client, status, detail))
            self.gate[client][id_] = status
            if failure_type:
                self.failure_types[id_, client] = failure_type

    def report(self, out, matrix):
        for client in matrix:
            if client.name == "jdbc-26.10.0":
                continue
            missing = applicable(client.kind) - self.gate[client.name].keys()
            for id_ in sorted(missing):
                self.rows.append((id_, client.name, "NOT_RUN", "运行提前结束，缺少该项证据"))
                self.gate[client.name][id_] = "NOT_RUN"
        tsv(out / "results.tsv", self.rows)
        by_id = defaultdict(list)
        for client, statuses in self.gate.items():
            print(f"{client}: {sum(v == 'PASS' for v in statuses.values())}/{len(statuses)}")
            for id_, status in statuses.items():
                by_id[id_].append((client, status))
        check(len(by_id) == 33, f"清单覆盖应为 33 项，实际 {len(by_id)} 项")
        summary = []
        for id_, states in sorted(by_id.items()):
            failures = [client if status == "FAIL" else f"{client}（{status}）"
                        for client, status in sorted(states) if status != "PASS"]
            kinds = [(client, self.failure_types.get((id_, client)))
                     for client, status in sorted(states) if status != "PASS"]
            known = {kind for _, kind in kinds}
            if len(known) == 1 and None not in known:
                failure_type = known.pop()
            else:
                failure_type = "、".join(f"{client}（{kind}）" for client, kind in kinds if kind)
            summary.append((id_, "FAIL" if failures else "PASS", "、".join(failures) or "—",
                            failure_type or "—"))
        passed = sum(status == "PASS" for _, status, _, _ in summary)
        lines = ["# M5 / P9 客户端探测汇总", "",
                 f"总体通过 {passed}/33（按 probe_queries.md §1.1 统计）。", "",
                 "| PQ-id | 总体状态 | 失败客户端 | 失败原因类型 |", "| --- | --- | --- | --- |"]
        lines.extend(f"| {id_} | {status} | {failures} | {kind} |"
                     for id_, status, failures, kind in summary)
        (out / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"总体: {passed}/33")
        for row in self.rows:
            if row[2] == "FAIL":
                print("\t".join(row))
        return any(row[2] in ("FAIL", "NOT_RUN") for row in self.rows)


class Exchange:
    def __init__(self, events):
        self.events = events

    def select(self, event, **keys):
        return [item for item in self.events if item["event"] == event
                and all(item.get(key) == value for key, value in keys.items())]

    def auth(self):
        return next((e for e in self.events if e["event"] in ("ok", "err")
                     and e.get("command_id") == 0), {})

    def commands(self, code=None):
        return self.select("command", **({"code": code} if code is not None else {}))

    def response(self, command):
        return Exchange([e for e in self.events if e.get("command_id") == command["command_id"]
                         and e["connection"] == command["connection"]])

    def queries(self, sql):
        return [self.response(cmd) for cmd in self.commands(3) if cmd["sql"] == sql]

    def query(self, sql, occurrence=0):
        matches = self.queries(sql)
        check(len(matches) > occurrence, f"未抓到语句 {sql}")
        return matches[occurrence]

    def values(self):
        return [e["values"] for e in self.select("row")]

    def success(self):
        errors = self.select("err")
        check_response(not errors, f"收到服务端错误: {errors}")
        check(self.select("ok") or self.select("eof"), f"没有成功终包: {self.events}")

    def error(self, errno, state):
        errors = self.select("err")
        detail = f"期望 {errno} / {state}，实得 {self.events}"
        check(errors or self.select("ok") or self.select("eof"), detail)
        check_response(len(errors) == 1 and (errors[0]["errno"], errors[0]["sqlstate"])
                       == (errno, state), detail)
        return errors[0]

    def expect(self, expected):
        # 单语句回读须恰好一个终包，且不得带 SERVER_MORE_RESULTS_EXISTS。
        assert_result_sets(self, [dict(rows=expected, more=False)])

    def result_sets(self):
        sets = []
        current = []
        for event in self.events:
            if event["event"] == "command":
                continue
            current.append(event)
            if event["event"] in ("ok", "eof", "err"):
                sets.append(Exchange(current))
                current = []
        check(not current, f"结果集未以终包结束: {current}")
        check(sets, f"没有结果集终包: {self.events}")
        return sets


def assert_result_sets(exchange, expected):
    sets = exchange.result_sets()
    check(len(sets) == len(expected),
          f"结果集数量期望 {len(expected)}，实得 {len(sets)}: {exchange.events}")
    for index, (actual, spec) in enumerate(zip(sets, expected), start=1):
        if "error" in spec:
            actual.error(*spec["error"])
            continue
        terminals = actual.select("ok") + actual.select("eof")
        check_response(not actual.select("err"), f"第 {index} 个结果集收到错误: {actual.events}")
        check(len(terminals) == 1, f"第 {index} 个结果集应恰有一个终包: {actual.events}")
        status = terminals[0]["status"]
        more = bool(status & SERVER_MORE_RESULTS_EXISTS)
        check(more is spec["more"],
              f"第 {index} 个结果集 SERVER_MORE_RESULTS_EXISTS 期望 {spec['more']}，"
              f"实得 {more}（status={status:#06x}）")
        rows = spec.get("rows", [])
        check_response(actual.values() == rows,
                       f"第 {index} 个结果集行期望 {rows}，实得 {actual.values()}")


REPLAY_ERRORS = {
    DATAFUSION[0]: (1235, "42000"),
    DATAFUSION[1]: (1235, "42000"),
    MISSING_TABLE: (1146, "42S02"),
    MISSING_COLUMN: (1054, "42S22"),
    INVALID_DATE: (1235, "42000"),
    MULTI_ERR: (1146, "42S02"),
    MULTI_REJECT: (1235, "42000"),
}
# SHOW WARNINGS 属于 M7 辅助项，只要求驱动消费了终包，不把成功与否计入回放门禁。
REPLAY_OPTIONAL = {SHOW_WARNINGS}


def assert_replay(client, run, log, queries):
    if client.kind == "cli":
        check(run.returncode == 0, f"客户端退出码: {run.returncode}")
        return
    text = log.read_text(errors="replace")
    stmts = []
    sql = None
    summary = None
    for line in text.splitlines():
        if line.startswith("> "):
            sql = line[2:]
        elif line.startswith("PROBE_STMT\t"):
            parts = line.split("\t")
            check(len(parts) >= 2 and sql is not None, f"无法解析回放标记: {line}")
            stmts.append((sql, parts[1], parts[2] if len(parts) > 2 else None,
                          parts[3] if len(parts) > 3 else None))
        elif line.startswith("PROBE_REPLAY\t"):
            summary = line
    check(summary and "failed=0" in summary,
          f"回放未完整结束或存在未消费失败: {summary or '缺少 PROBE_REPLAY'}，退出码 {run.returncode}")
    check(run.returncode == 0, f"客户端退出码: {run.returncode}，{summary}")
    check(len(stmts) == len(queries),
          f"PROBE_STMT 数量期望 {len(queries)}，实得 {len(stmts)}，不能只凭退出码 0 判定")
    for index, ((sql, status, errno, state), expected_sql) in enumerate(zip(stmts, queries), start=1):
        check(sql == expected_sql,
              f"第 {index} 条回放语句顺序或文本不符：期望 {expected_sql}，实得 {sql}")
        expected = REPLAY_ERRORS.get(sql)
        if expected:
            code = int(errno) if errno and errno.isdigit() else errno
            check(status == "err" and code == expected[0]
                  and (state in (expected[1], "—", None)),
                  f"{sql} 期望驱动报告 {expected[0]} / {expected[1]}，实得 {status} {errno} {state}")
        elif sql in REPLAY_OPTIONAL:
            check(status in ("ok", "err"),
                  f"{sql} 回放未消费结果: {status} {errno} {state}")
        else:
            check(status == "ok", f"{sql} 期望驱动成功消费结果，实得 {status} {errno} {state}")


def processlist_ids(port, password):
    from probes.pymysql_probe import connect

    with closing(connect(port, "root", password)) as conn, conn.cursor() as cursor:
        cursor.execute("SHOW PROCESSLIST")
        return {row[0] for row in cursor.fetchall()}


def wait_sessions(port, password, ids, present, message):
    leftover = set()
    visible = set()
    deadline = time.monotonic() + 7
    while time.monotonic() <= deadline:
        visible = ids & processlist_ids(port, password)
        leftover = ids - visible
        if present and not leftover:
            return
        if not present and not visible:
            return
        time.sleep(0.05)
    detail = sorted(leftover if present else visible)
    raise AssertionError(f"{message}: {detail}")


def drop_without_quit(conn):
    sock = conn._sock
    reader = getattr(conn, "_rfile", None)
    conn._sock = None
    conn._rfile = None
    if reader is not None:
        try:
            reader.close()
        except OSError:
            pass
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    sock.close()


def assert_session_cleanup(run, port, password):
    from probes.pymysql_probe import connect

    greetings = run.select("greeting")
    check(greetings, "缺少问候包连接 ID")
    check(run.commands(1) and run.select("closed"), "缺少 COM_QUIT 或连接关闭记录")
    smoke_ids = {item["connection_id"] for item in greetings}
    wait_sessions(port, password, smoke_ids, False,
                  "COM_QUIT 后冒烟连接仍出现在 SHOW PROCESSLIST")

    conn = connect(port, "root", password)
    quit_id = conn.thread_id()
    wait_sessions(port, password, {quit_id}, True,
                  "COM_QUIT 前连接未出现在 SHOW PROCESSLIST")
    conn.close()
    wait_sessions(port, password, {quit_id}, False,
                  "COM_QUIT 后会话仍出现在 SHOW PROCESSLIST")

    conn = connect(port, "root", password)
    dropped = conn.thread_id()
    wait_sessions(port, password, {dropped}, True,
                  "对端掉线前连接未出现在 SHOW PROCESSLIST")
    drop_without_quit(conn)
    wait_sessions(port, password, {dropped}, False,
                  "对端掉线后会话仍出现在 SHOW PROCESSLIST")
    return (f"冒烟连接 {sorted(smoke_ids)} 在 COM_QUIT 后已从 SHOW PROCESSLIST 消失；"
            f"对照连接 {quit_id} 关闭前可见、COM_QUIT 后消失；"
            f"对照连接 {dropped} 掉线前可见、对端掉线后消失")


def sql_input(client, queries):
    if client.kind != "cli":
        return "".join(query + "\n" for query in queries)
    # 使用自定义分隔符，把包含分号的请求原样交给服务端。
    commands = []
    for query in queries:
        if query == ":ping":
            commands.append("SELECT 1%%")
        elif query.startswith(":db "):
            commands.append(r"\u " + query[4:])
        else:
            commands.append(query + "%%")
    return "\n".join(commands) + "\n"


def smoke_script(client, db):
    replay = [VERSION, DATABASE, "SHOW DATABASES"] if client.kind == "cli" else []
    if client.kind == "jdbc":
        # 先读取默认连接留下的状态，再做允许补发的字符集探测。
        replay += ["SELECT @@character_set_results", "SELECT @@autocommit", NAMES, CHARSETS]
    if client.kind == "pymysql":
        replay += [CHARSETS, "SELECT @@autocommit"]
    replay += [MAX_PACKET, f"CREATE DATABASE {db}", f":db {db}", DATABASE,
               "SHOW DATABASES", ":ping", CREATE, "SHOW TABLES", INSERT, TYPES,
               "BEGIN", "INSERT INTO smoke (id) VALUES (3)", "ROLLBACK",
               "BEGIN", "INSERT INTO smoke (id) VALUES (4)", "COMMIT", ROLLBACK_ROWS,
               UNKNOWN_SET, SHOW_WARNINGS, *DATAFUSION, MISSING_TABLE, MISSING_COLUMN, INVALID_DATE]
    if client.kind in ("cli", "mysqlclient"):
        replay += [MULTI_OK, MULTI_ERR, MULTI_ROWS, "BEGIN; INSERT INTO smoke (id) VALUES (5); COMMIT",
                   "SELECT id FROM smoke WHERE id = 5"]
    if client.kind == "pymysql":
        replay += [MULTI_REJECT, MULTI_ROWS]
    return replay


def attempt(client, directory, port, label, password, queries=(), user="root", database=None):
    log = directory / (label + ".log")
    path = directory / (label + ".jsonl")
    path.unlink(missing_ok=True)
    with Proxy(port, path) as proxy:
        flags = ("--batch", "--raw", "--force", "--delimiter=%%") if client.kind == "cli" else ()
        try:
            rc = client.run(proxy.port, password, log, sql_input(client, queries),
                            user=user, database=database, flags=flags)
        except subprocess.TimeoutExpired:
            rc = "超时"
        events = proxy.drain()
    with log.open("a") as output:
        print(f"进程退出码: {rc}", file=output)
    if client.kind == "cli" and rc in (126, 127) and not events:
        for line in log.read_text(errors="replace").splitlines():
            if ("error while loading shared libraries:" in line
                    or (line.startswith(str(HERE / "probes/cli.sh")) and ": exec:" in line)):
                raise ClientLaunchError(line)
    exchange = Exchange(events)
    exchange.returncode = rc
    return exchange


def handshakes(record, run, wrong, unknown, empty, empty_wrong, missing):
    greetings = [e for exchange in (run, wrong, unknown, empty, empty_wrong, missing)
                 for e in exchange.select("greeting")]
    for index, predicate in {
        1: lambda g: g["plugin"] == PLUGIN,
        7: lambda g: not g["capability"] & (1 << 11),
        8: lambda g: g["server_version"] == "8.0.33-ferrolap",
        11: lambda g: g["collation"] == 45,
        12: lambda g: g["protocol"] == 10 and g["capability"] & REQUIRED == REQUIRED,
    }.items():
        record("HS", index, lambda: check(len(greetings) >= 6 and all(map(predicate, greetings)),
                                          f"问候不符合断言，见各连接抓包: {greetings}"))
    record("HS", 13, lambda: check(len(greetings) >= 2 and
                                   greetings[0]["scramble"] != greetings[1]["scramble"],
                                   "前两次连接未捕获不同的 scramble"))

    def switch():
        for exchange in (run, unknown, wrong):
            login = exchange.select("login")
            switches = exchange.select("auth_switch")
            check(len(login) == 1 and [e["plugin"] for e in switches]
                  == ([] if login[0]["plugin"] == PLUGIN else [PLUGIN]),
                  f"AuthSwitch 与客户端首个登录包插件不符: {login}, {switches}")
        check(run.auth().get("event") == "ok", f"正确密码未认证: {run.auth()}")
        check(unknown.auth().get("event") == "err", "未知用户未拒绝")

    def denied(exchange):
        error = exchange.auth()
        check((error.get("errno"), error.get("sqlstate")) == (1045, "28000"), f"认证终包: {error}")
        return re.sub(r"for user '[^']+'", "for user '<user>'", error["message"])

    def same_error():
        check(denied(wrong) == denied(unknown) == "Access denied for user '<user>' (using password: YES)",
              "错误密码与未知用户的归一化文案不一致或不符合清单")

    def empty_password():
        check(empty.returncode == 0 and empty.auth().get("event") == "ok",
              f"空密码认证未成功: {empty.auth()}")
        denied(empty_wrong)

    record("HS", 2, switch)
    record("HS", 3, same_error)
    record("HS", 4, same_error)
    record("HS", 5, empty_password)
    record("HS", 10, lambda: check((missing.auth().get("errno"), missing.auth().get("sqlstate"))
                                   == (1049, "42000"), f"初始库认证终包: {missing.auth()}"))


def client_queries(record, client, run, db, results):
    if client.kind == "cli":
        def version():
            result = run.query(VERSION)
            result.success()
            check(len(result.values()) == 1 and bool(result.values()[0][0]), "缺少版本说明")

        record("CLI", 1, version)

        def current_db():
            init = run.commands(2)
            check(len(init) == 1, f"预期一次 COM_INIT_DB，实得 {init}")
            selection = init[0]
            run.response(selection).success()
            queries = [cmd for cmd in run.commands(3)
                       if cmd["sql"] == DATABASE and cmd["connection"] == selection["connection"]]
            before = [cmd for cmd in queries if cmd["command_id"] < selection["command_id"]]
            after = [cmd for cmd in queries if cmd["command_id"] > selection["command_id"]]
            check(before and after, "未抓到 COM_INIT_DB 前后各一次 SELECT DATABASE()")
            run.response(before[-1]).expect([[None]])
            run.response(after[0]).expect([[db]])

        record("CLI", 2, current_db)

        def catalog():
            databases, tables = run.query("SHOW DATABASES", 1), run.query("SHOW TABLES")
            for result, row in ((databases, [db]), (tables, ["smoke"])):
                result.success()
                check(row in result.values(), f"catalog 缺少 {row}")

        record("CLI", 3, catalog)
    if client.kind == "jdbc":
        def variables():
            commands = run.commands(3)
            check(commands, f"未抓到 JDBC 的 COM_QUERY；认证终包 {run.auth()}，"
                  f"退出码 {run.returncode}，见 smoke.log")
            first = commands[0]["sql"]
            check(re.sub(r"^/\*.*?\*/\s*", "", first) == JDBC_VARIABLES,
                  f"首条 SQL 与清单不符: {first}")
            run.query(first).expect([DEFAULT_VARS])

        def jdbc_setting(sql, readback, expected):
            run.query(sql).success()
            run.query(readback).expect([[expected]])

        record("JDBC", 1, variables)
        record("JDBC", 2, lambda: assert_names(run, optional=True))
        record("JDBC", 3, lambda: jdbc_setting(RESULTS, "SELECT @@character_set_results", None))
        record("JDBC", 4, lambda: jdbc_setting(AUTOCOMMIT, "SELECT @@autocommit", "1"))
    if client.kind == "pymysql":
        record("PY", 1, lambda: assert_names(run))
        record("PY", 2, lambda: py_autocommit(run))
    if client.kind == "mysqlclient":
        record("MC", 1, lambda: check(run.auth().get("event") == "ok" and
                                      bool(run.queries(MAX_PACKET)), "默认连接未完成"))
        init = []
        for command in run.commands():
            if command["sql"] == MAX_PACKET:
                break
            if command["name"] != "COM_QUIT":
                init.append(command["sql"] or command["name"])
        results.rows.append(("PQ-MC-02", client.name, "RECORD", json.dumps(init, ensure_ascii=False)))


def assert_names(run, optional=False):
    matches = run.queries(NAMES)
    check(bool(matches), "未抓到逐字 SET NAMES")
    matches[-1].success()
    run.query(CHARSETS).expect([["utf8mb4", "utf8mb4", "utf8mb4", "utf8mb4_general_ci"]])
    if optional:
        before = run.query("SELECT @@character_set_results").events[0]["command_id"]
        sent = any(match.events[0]["command_id"] < before for match in matches)
        return f"默认连接逐字发出 SET NAMES = {sent}；显式回放已通过"
    check(run.commands(3)[0]["sql"] == NAMES, "默认初始化首条 SQL 不是 SET NAMES")


def py_autocommit(run):
    auth = run.auth()
    check(auth.get("event") == "ok" and "status" in auth, f"缺少认证 OK 包状态: {auth}")
    greetings = run.select("greeting", connection=auth["connection"])
    greeting_status = greetings[0].get("status") if greetings else None
    auth_status = auth["status"]
    greeting_detail = f"{greeting_status:#06x}" if greeting_status is not None else "未记录"
    detail = f"问候包 status={greeting_detail}，认证 OK 包 status={auth_status:#06x}"
    settings = run.queries("SET AUTOCOMMIT = 0")
    readback = run.query("SELECT @@autocommit")
    if not settings and not auth_status & SERVER_STATUS_AUTOCOMMIT:
        readback.success()
        check_response(readback.values() == [["0"]],
                       f"{detail}；认证 OK 未置 SERVER_STATUS_AUTOCOMMIT (0x0002)，"
                       "PyMySQL 据此认为服务器已关闭 autocommit，抓包未见 SET AUTOCOMMIT = 0；"
                       f"SELECT @@autocommit 实得 {readback.values()}，期望 [['0']]")
    else:
        run.query("SET AUTOCOMMIT = 0").success()
        readback.expect([["0"]])


def common(record, client, run, db, results, directory, port, password):
    def basics():
        assert_replay(client, run, directory / "smoke.log", smoke_script(client, db))
        run.query(f"CREATE DATABASE {db}").success()
        use = run.queries("USE " + db) + run.queries("USE `" + db + "`")
        check(run.commands(2) or use or run.queries("USE " + db.lower()), "没有选库命令")
        if client.kind == "jdbc":
            run.query(f"USE `{db}`").success()
        if client.kind == "cli":
            run.query("SELECT 1").expect([["1"]])
        else:
            pings = {e["command_id"] for e in run.commands(14)}
            check(any(e["command_id"] in pings for e in run.select("ok")), "没有成功的 COM_PING")
        cleanup = assert_session_cleanup(run, port, password)
        run.query(MAX_PACKET).expect([["67108864"]])
        schema = run.queries(DATABASE)[-1]
        schema.expect([[db]])
        run.query(CREATE).success()
        run.query(INSERT).success()
        run.query(MISSING_TABLE).error(1146, "42S02")
        run.query(MISSING_COLUMN).error(1054, "42S22")
        return cleanup

    def transaction():
        require_database_setup()
        for sql in ("BEGIN", "ROLLBACK", "COMMIT"):
            for outcome in run.queries(sql):
                outcome.success()
            run.query(sql).success()
        run.query(ROLLBACK_ROWS).expect([["3"], ["4"]])

    def settings():
        result = run.query(UNKNOWN_SET)
        ok = result.select("ok")
        result.success()
        check_response(len(ok) == 1 and ok[0]["warnings"] >= 1,
                       f"未知 SET 应返回至少带一条 warning 的 OK 包，实得 {result.events}")
        for sql in DATAFUSION:
            run.query(sql).error(1235, "42000")
        return f"未知 SET 的 OK 包 warning 数为 {ok[0]['warnings']}；datafusion.* 返回 1235 / 42000"

    # SHOW WARNINGS 属于 M7，保留原始响应供辅助判断。
    matches = run.queries(SHOW_WARNINGS)
    detail = "未抓到语句"
    if matches:
        warnings = matches[0]
        matched = (not warnings.select("err") and (warnings.select("ok") or warnings.select("eof"))
                   and len(warnings.values()) == 1)
        detail = f"恰好返回一条 warning = {bool(matched)}；{json.dumps(warnings.events, ensure_ascii=False)}"
    results.rows.append(("PQ-M7-01", client.name, "RECORD",
                         f"M7 辅助断言（PQ-CM-05）：SHOW WARNINGS {detail}"))

    def require_database_setup():
        if client.kind == "jdbc":
            creation = run.query(f"CREATE DATABASE {db}")
            selection = run.query(f"USE `{db}`")
            check(all(result.select("ok") and not result.select("err")
                      for result in (creation, selection)), "JDBC 建库或选库未成功，见 PQ-CM-01")

    def types():
        require_database_setup()
        result = run.query(TYPES)
        result.success()
        values = result.values()
        check_response(len(values) == 2 and values[0][:5] == ["1", "1", "-8", "-16", "-64"]
                       and values[1][:5] == ["2", "0", None, None, None], f"整数、布尔或 NULL 不符: {values}")
        check_response(values[0][7:9] == ["1.20", "2024-02-29"] and values[1][7:9] == [None, None],
                       f"DECIMAL / DATE 不符: {values}")
        check_response(json.loads(values[0][10]) == {"x": 1}
                       and values[0][11:] == ["字", "词", "串", "AB"]
                       and values[1][10:] == [None] * 5, f"字符、JSON 或二进制值不符: {values}")
        expected = {"j": (245, 45, 0), "c": (253, 45, 0), "v": (253, 45, 0),
                    "bin": (252, 63, 0), "f": (4, 63, 31), "d": (5, 63, 31),
                    "n": (246, 63, 2), "stamp": (12, 63, 6)}
        columns = {e["name"]: (e["type"], e["charset"], e["decimals"])
                   for e in result.select("column")}
        check_response(all(columns.get(name) == spec for name, spec in expected.items()),
                       f"列定义不符: {columns}")

    def datetime():
        require_database_setup()
        result = run.query(TYPES)
        result.success()
        check_response([row[9:10] for row in result.values()]
                       == [["2024-02-29 01:02:03"], ["2024-02-29 01:02:03.123456"]], "DATETIME 文本不符")

    def float_text():
        require_database_setup()
        result = run.query(TYPES)
        result.success()
        check_response([row[5:7] for row in result.values()] == [["2", "2"], ["2", "2"]],
                       "FLOAT / DOUBLE 未使用最短十进制")

    def multiple():
        if client.kind == "pymysql":
            check(not run.select("login")[0]["capability"] & (1 << 16), "默认连接宣告了多语句")
            assert_result_sets(run.query(MULTI_REJECT), [dict(error=(1235, "42000"))])
        else:
            check(run.select("login")[0]["capability"] & (1 << 16), "默认连接未宣告多语句")
            assert_result_sets(run.query(MULTI_OK), [
                dict(rows=[["41"]], more=True),
                dict(rows=[["42"]], more=False),
            ])
            assert_result_sets(run.query(MULTI_ERR), [
                dict(rows=[["43"]], more=True),
                dict(error=(1146, "42S02")),
            ])
            assert_result_sets(run.query("BEGIN; INSERT INTO smoke (id) VALUES (5); COMMIT"), [
                dict(rows=[], more=True),
                dict(rows=[], more=True),
                dict(rows=[], more=False),
            ])
            run.query("SELECT id FROM smoke WHERE id = 5").expect([["5"]])
        run.query(MULTI_ROWS).expect([["0"]])

    def invalid_date():
        run.query(INVALID_DATE).error(1235, "42000")

    for index, action in {1: basics, 4: transaction, 5: settings, 8: datetime,
                          9: float_text, 10: invalid_date, 11: types}.items():
        record("CM", index, action)
    if client.kind != "jdbc":
        record("CM", 3, multiple)


def run_client(client, port, password, out, index, results):
    from lifecycle import cli_field_list, lifecycle, unsupported

    directory = out / client.name
    directory.mkdir(exist_ok=True)
    db = f"probe_{index}"

    def record(group, number, action):
        results.verdict(client.name, pq(group, number), action)

    try:
        run = attempt(client, directory, port, "smoke", password, smoke_script(client, db))
    except ClientLaunchError as exc:
        def launch_failed():
            raise exc

        for id_ in sorted(applicable(client.kind)):
            results.verdict(client.name, id_, launch_failed)
        return
    wrong = attempt(client, directory, port, "wrong", "wrong-probe-password")
    unknown = attempt(client, directory, port, "unknown", password, user="probe_unknown")
    empty = attempt(client, directory, port, "empty", "", user="probe_empty")
    empty_wrong = attempt(client, directory, port, "empty-wrong", password, user="probe_empty")
    missing = attempt(client, directory, port, "missing-db", password, database="probe_absent_db")
    handshakes(record, run, wrong, unknown, empty, empty_wrong, missing)
    client_queries(record, client, run, db, results)
    common(record, client, run, db, results, directory, port, password)
    if client.kind == "cli":
        record("CLI", 4, lambda: cli_field_list(client, port, password, directory, db))
    if client.kind == "pymysql":
        record("CM", 6, lambda: unsupported(port, password, directory))
    if client.kind in ("cli", "pymysql"):
        for number in (2, 7):
            record("CM", number, lambda: lifecycle(client, port, password, directory, number))


def main():
    out = Path(sys.argv[1]).resolve()
    java = require_path("JAVA_HOME", "bin/java")
    cli = Client("cli-8.4.13.1", "cli", require_path("MYSQL84_HOME", "bin/mysql"))
    py = require_path("PY84")
    mc = Client("mysqlclient-8.4.13.1", "mysqlclient", py)
    matrix = [cli, *(Client(f"jdbc-{v}", "jdbc", java,
                           require_path("CONNECTOR_J_DIR", f"mysql-connector-j-{v}.jar", executable=False))
                     for v in ("8.4.0", "9.7.0", "26.10.0")),
              Client("pymysql-1.2.4", "pymysql", py), mc]
    trial = clients_9x()
    # 进程级项单列，资源项由独立入口测量。
    results = Results()
    results.rows.append(("PQ-HS-06", "process", "RECORD", "进程级启动约束，不纳入客户端探测"))
    try:
        with server(out) as (port, _, credential):
            password = credential.read_text().strip()
            (out / "versions.log").write_text(fingerprint(cli) + fingerprint(mc)
                                             + subprocess.check_output([java, "-version"], text=True,
                                                                       stderr=subprocess.STDOUT)
                                             + subprocess.check_output([py, "-c",
                                                 "from importlib.metadata import version;"
                                                 "print('PyMySQL', version('PyMySQL'))"], text=True))
            for index, client in enumerate(matrix, start=1):
                run_client(client, port, password, out, index, results)
            results.rows.extend(run_authswitch(out, port, password, trial))
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"探测运行中止: {exc}", file=sys.stderr)
        results.report(out, matrix)
        return 1
    return results.report(out, matrix)


if __name__ == "__main__":
    # 支持在 PY84 下重入，以便原始协议检查使用同一份冻结驱动。
    import os
    py84 = require_path("PY84")
    if os.path.abspath(sys.executable) != py84:
        os.execv(py84, [py84, __file__, *sys.argv[1:]])
    sys.exit(main())
