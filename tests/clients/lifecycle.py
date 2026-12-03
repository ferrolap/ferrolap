"""用真实 CLI 和 PyMySQL 观测断线、终止与原始命令。"""

import errno
import os
import pty
import select
import struct
import subprocess
import time
from contextlib import closing, contextmanager

from pymysql import MySQLError

from capture_proxy import Proxy
from probes.pymysql_probe import connect

SLOW = "SELECT /* " + ("慢" * 110) + " */ sum(n) FROM generate_series(1, 1000000000000) AS t(n)"
FULL = "SHOW FULL PROCESSLIST"
SHORT = "SHOW PROCESSLIST"
COM_PROCESS_INFO = 0x0A
COM_PROCESS_KILL = 0x0C
HEADERS = ["Id", "User", "Host", "db", "Command", "Time", "State", "Info"]


def assert_that(condition, message):
    if not condition:
        raise AssertionError(message)


def poll(predicate, message, timeout=7):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        found = predicate()
        if found:
            return found
        time.sleep(0.05)
    raise AssertionError(message)


def capture(directory, name, port):
    path = directory / (name + ".jsonl")
    path.unlink(missing_ok=True)
    return Proxy(port, path)


def exchanges(events, command):
    return [item for item in events if item.get("connection") == command["connection"]
            and item.get("command_id") == command["command_id"] and item["event"] != "command"]


def check_response(proxy, connection, code, expected):
    events = proxy.events()
    greeting = next(e for e in events if e["event"] == "greeting"
                    and e["connection_id"] == connection)
    cmd = next(e for e in reversed(events) if e["event"] == "command"
               and e["connection"] == greeting["connection"] and e["code"] == code)
    response = exchanges(events, cmd)
    if expected:
        assert_that([(r["errno"], r["sqlstate"]) for r in response if r["event"] == "err"]
                    == [expected], f"命令 {code} 的应答不符: {response}")
    else:
        assert_that(not response, f"命令 {code} 应无响应: {response}")


def raw_command(conn, code, payload=b""):
    conn._execute_command(code, payload)
    return conn._read_packet()


def driver_error(action, errno=None, expected_message=None):
    try:
        action()
    except MySQLError as exc:
        assert_that(errno is None or exc.args[0] == errno, f"期望驱动错误 {errno}，实得 {exc!r}")
        if expected_message:
            assert_that(exc.args[1] == expected_message, f"驱动错误文案不符: {exc!r}")
        return
    raise AssertionError(f"未收到驱动错误 {errno}")


def unsupported(port, password, directory):
    with capture(directory, "unsupported", port) as proxy, closing(connect(proxy.port, "root", password)) as conn:
        commands = {
            0x11: b"app\0\0\0\x2d\0mysql_native_password\0",
            0x1F: b"",
            0x16: b"SELECT 1",
            0x17: b"\x01\0\0\0\0\x01\0\0\0",
            0x18: b"\x01\0\0\0\0\0data",
            0x1A: b"\x01\0\0\0",
            0xFF: b"",
        }
        for code, data in commands.items():
            driver_error(lambda: raw_command(conn, code, data), 1047, "Unknown command")
            check_response(proxy, conn.thread_id(), code, (1047, "08S01"))
            conn.ping(reconnect=False)
        conn._execute_command(0x19, struct.pack("<I", 1))
        # 若 CLOSE 错发响应，PING 会读到陈旧包或返回错误。
        conn.ping(reconnect=False)
        check_response(proxy, conn.thread_id(), 0x19, None)
        with conn.cursor() as cur:
            driver_error(lambda: cur.execute("LOAD DATA LOCAL INFILE 'probe' INTO TABLE smoke"))
        events = proxy.events()
        request = next(e for e in events if e["event"] == "command"
                       and (e["sql"] or "").startswith("LOAD DATA LOCAL INFILE"))
        assert_that(any(e["event"] == "err" for e in exchanges(events, request)),
                    "LOCAL INFILE 未收到服务端错误")
        conn.ping(reconnect=False)


def cli_field_list(client, port, password, directory, db):
    with capture(directory, "field-list", port) as proxy:
        args, env = client.command(proxy.port, password, flags=("--auto-rehash",))
        master, slave = pty.openpty()
        try:
            with subprocess.Popen(args, stdin=slave, stdout=slave, stderr=slave, env=env) as proc:
                os.close(slave)
                slave = None
                try:
                    os.write(master, f"use {db};\nrehash\nquit\n".encode())
                    deadline = time.monotonic() + 15
                    with (directory / "field-list.log").open("wb") as log:
                        while time.monotonic() < deadline:
                            if select.select([master], [], [], 0.1)[0]:
                                try:
                                    data = os.read(master, 4096)
                                except OSError as exc:
                                    if exc.errno != errno.EIO:  # Linux PTY 从端关闭
                                        raise
                                    break
                                if not data:
                                    break
                                log.write(data)
                    assert_that(proc.wait(timeout=2) == 0, "CLI 交互会话失败")
                finally:
                    if proc.poll() is None:
                        proc.kill()
        finally:
            if slave is not None:
                os.close(slave)
            os.close(master)
        events = proxy.events()
        field_list = [event for event in events if event["event"] == "command" and event["code"] == 4]
        def has_fields(reply):
            names = {event["name"] for event in reply if event["event"] == "column"}
            return {"id", "j", "c", "v"} <= names and reply[-1]["event"] in ("ok", "eof")

        assert_that(any(has_fields(exchanges(events, cmd)) for cmd in field_list),
                    "CLI 未触发返回实际列定义和结束包的 COM_FIELD_LIST")


@contextmanager
def victim(client, proxy, password, log, sql):
    cli = client.kind == "cli"
    args, env = client.command(proxy.port, password, flags=("--batch", "--raw", "--force", "--delimiter=%%") if cli else ())
    with log.open("w") as output, subprocess.Popen(
            args, env=env, stdin=subprocess.PIPE, stdout=output,
            stderr=subprocess.STDOUT, text=True) as process:
        try:
            # 保持输入管道打开，便于 KILL QUERY 后用同一连接探活。
            process.stdin.write(sql + ("%%\n" if cli else "\n"))
            process.stdin.flush()
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.stdin.close()


def processlist(cur, sql, log):
    cur.execute(sql)
    rows = cur.fetchall()
    print(sql, repr(rows), file=log, flush=True)
    assert_that([description[0] for description in cur.description] == HEADERS, "进程列表列名不符")
    ids = [r[0] for r in rows]
    assert_that(ids == sorted(set(ids)), "进程列表 Id 未严格递增")
    for id_, user, host, db, cmd, duration, state, info in rows:
        assert_that(id_ > 0 and user == "root" and host.startswith("127.0.0.1:")
                    and host.rsplit(":", 1)[1].isdigit() and (db is None or isinstance(db, str))
                    and isinstance(duration, int) and duration >= 0 and state == ""
                    and ((cmd == "Sleep" and info is None) or (cmd == "Query" and isinstance(info, str))),
                    f"进程列表记录不符: {(id_, user, host, db, cmd, duration, state, info)}")
    return {row[0]: row for row in rows}


def wire_error(proxy, errno, state, message=None):
    events = proxy.events()
    return [e for e in events if e["event"] == "err" and (e["errno"], e["sqlstate"]) == (errno, state)
            and (message is None or e["message"] == message)]


def connection_closed(conn):
    try:
        conn._read_packet()
    except MySQLError as error:
        assert_that(error.args[0] in (2006, 2013), f"关闭连接的驱动结果不符: {error!r}")
    else:
        raise AssertionError("连接仍能收到包")


def process_commands(proxy, cur, observer, password, log):
    with closing(connect(proxy.port, "root", password)) as target:
        target_id = target.thread_id()
        with target.cursor() as target_cur:
            target_cur.execute("SELECT CONNECTION_ID()")
            assert_that(target_cur.fetchone() == (target_id,), "目标连接编号不符")
        cur.execute(f"KILL QUERY {target_id}")
        target.ping(reconnect=False)
        cur.execute(f"KILL QUERY {observer.thread_id()}")
        observer.ping(reconnect=False)
        idle = processlist(cur, SHORT, log)
        assert_that(idle[target_id][3:5] == (None, "Sleep"), "空闲连接状态不符")

        # PyMySQL 的结果集读取器能消费 COM_PROCESS_INFO 的文本行。
        observer._execute_command(COM_PROCESS_INFO, b"")
        observer._read_query_result()
        columns = [item[0] for item in observer._result.description]
        raw = {row[0]: row for row in observer._result.rows}
        assert_that(columns == HEADERS and raw.keys() == idle.keys()
                    and all(raw[k][:5] + raw[k][6:] == idle[k][:5] + idle[k][6:] for k in raw),
                    f"COM_PROCESS_INFO 与 SHOW PROCESSLIST 不一致: {raw}")
        response = raw_command(observer, COM_PROCESS_KILL, struct.pack("<I", target_id))
        assert_that(response.is_ok_packet(), "COM_PROCESS_KILL 未返回 OK")
        connection_closed(target)
        driver_error(lambda: raw_command(observer, COM_PROCESS_KILL, struct.pack("<I", target_id)),
                     1094, f"Unknown thread id: {target_id}")
        check_response(proxy, observer.thread_id(), COM_PROCESS_KILL, (1094, "HY000"))
        observer.ping(reconnect=False)

    with closing(connect(proxy.port, "root", password)) as target:
        response = raw_command(target, COM_PROCESS_KILL, struct.pack("<I", target.thread_id()))
        assert_that(response.is_ok_packet(), "COM_PROCESS_KILL 终止自身时未先返回 OK")
        connection_closed(target)

    for sql in ("KILL", "KILL CONNECTION"):
        with closing(connect(proxy.port, "root", password)) as target:
            cur.execute(f"{sql} {target.thread_id()}")
            connection_closed(target)
        with closing(connect(proxy.port, "root", password)) as target, target.cursor() as target_cur:
            target_cur.execute(f"{sql} {target.thread_id()}")
            connection_closed(target)
    driver_error(lambda: cur.execute("KILL QUERY 4294967296"), 1094,
                 "Unknown thread id: 4294967296")
    driver_error(lambda: cur.execute(f"KILL CONNECTION {target_id}"), 1094,
                 f"Unknown thread id: {target_id}")
    driver_error(lambda: cur.execute(f"KILL MUTATION {observer.thread_id()}"), 1235)
    assert_that(wire_error(proxy, 1094, "HY000") and wire_error(proxy, 1235, "42000"),
                "KILL 错误 SQLSTATE 不符")


def lifecycle(client, port, password, directory, number):
    label = f"cm-{number:02d}"
    with (directory / (label + "-observer.log")).open("w") as log, capture(directory, label, port) as proxy:
        with closing(connect(proxy.port, "root", password)) as observer, observer.cursor() as cur:
            cur.execute("SELECT CONNECTION_ID()")
            own = observer.thread_id()
            assert_that(cur.fetchone() == (own,), "观察连接编号不符")

            def running():
                rows = processlist(cur, FULL, log)
                assert_that(rows[own][7] == FULL, "进程列表未记录观察语句自身")
                return next((key for key, row in rows.items() if row[7] == SLOW), None)

            multi = number == 7 and client.kind == "cli"
            sql = SLOW + "; SELECT 4242" if multi else SLOW
            with victim(client, proxy, password, directory / (label + "-victim.log"), sql) as process:
                target = poll(running, "慢查询未进入进程列表")
                time.sleep(2)
                assert_that(running() == target, "慢查询持续时间不足 2 秒")
                events = proxy.events()
                greeting = next(e for e in events if e["event"] == "greeting"
                                and e["connection_id"] == target)
                peer = next(e["peer"] for e in events if e["event"] == "open"
                            and e["connection"] == greeting["connection"])
                row = processlist(cur, FULL, log)[target]
                assert_that(row[2] == peer and row[3:5] == (None, "Query") and row[5] >= 2,
                            f"目标进程行的 Host、db、Command 或 Time 不符: {row}")
                if number == 2:
                    process.kill()
                    process.wait(timeout=5)
                    poll(lambda: target not in processlist(cur, FULL, log),
                         "断线后连接或查询仍出现在进程列表")
                    events = proxy.events()
                    stream = next(e["connection"] for e in events if e["event"] == "greeting"
                                  and e["connection_id"] == target)
                    assert_that(not any(e["event"] == "command" and e["connection"] == stream
                                        and e["code"] == 1 for e in events), "断线走了 COM_QUIT")
                    return "慢查询连续可见至少 2 秒；杀客户端后无 COM_QUIT，进程行已消失"

                assert_that(processlist(cur, SHORT, log)[target][7] == SLOW[:100],
                            "普通进程列表未按字符截断")
                if client.kind == "cli":
                    path = directory / (label + "-cli-controller.log")
                    rc = client.run(proxy.port, password, path,
                                    f"{SHORT};\n{FULL};\nKILL QUERY {target};\n",
                                    flags=("--batch", "--raw"))
                    assert_that(rc == 0 and "\t".join(HEADERS) in path.read_text(),
                                "CLI 进程列表或 KILL QUERY 失败")
                else:
                    cur.execute(f"KILL QUERY {target}")
                poll(lambda: wire_error(proxy, 1317, "70100", "Query execution was interrupted"),
                     "未观察到 1317 / 70100")
                process.stdin.write("SELECT 79%%\n" if client.kind == "cli" else ":ping\n")
                process.stdin.flush()
                def reusable():
                    events = proxy.events()
                    stream = next(g["connection"] for g in events if g["event"] == "greeting"
                                  and g["connection_id"] == target)
                    commands = [e for e in events if e["event"] == "command" and e["connection"] == stream]
                    slow = next(e for e in commands if e["sql"] == sql)
                    if multi:
                        assert_that(not any(e["event"] == "row" for e in exchanges(events, slow)),
                                    "取消后多语句请求继续返回了结果")
                    return any(
                        (event["event"] == "row" and event["values"] == ["79"]) or
                        (command["code"] == 14 and event["event"] == "ok")
                        for command in commands if command["command_id"] > slow["command_id"]
                        for event in exchanges(events, command)
                    )

                poll(reusable, "KILL QUERY 后连接不可复用")
                cur.execute(f"KILL CONNECTION {target}")
                poll(lambda: target not in processlist(cur, FULL, log), "KILL CONNECTION 后连接仍存在")
            process_commands(proxy, cur, observer, password, log)
