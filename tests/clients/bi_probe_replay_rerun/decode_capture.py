#!/usr/bin/env python3
"""把 bi_probe_replay_rerun 的抓包事件日志整理成按连接、按顺序的命令清单。

用法：python3 decode_capture.py <capture-events.jsonl> <输出.txt>
- 服务端 greeting 中的 scramble（认证挑战）不写入输出。
- 认证应答字节本身不在事件日志中。
- 分类：驱动初始化 / 建库建表 / 标记查询 / 回放语句 / DatabaseMetaData 内部语句 / 其他。
"""
import json
import sys

REPLAY = [
    "SHOW VARIABLES LIKE 'autocommit'",
    "SHOW VARIABLES LIKE '%'",
    "SHOW FULL COLUMNS FROM m7_bi_replay.orders",
    "SHOW FULL COLUMNS FROM information_schema.columns",
    "SET unknown_setting = 7",
    "SHOW WARNINGS",
    "SELECT CONNECTION_ID()",
    "SELECT * FROM information_schema.schemata ORDER BY SCHEMA_NAME",
    "SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_bi_replay'",
    "SELECT * FROM information_schema.columns WHERE TABLE_SCHEMA = 'm7_bi_replay' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION",
]


def classify(sql):
    if sql is None:
        return "连接关闭"
    if sql.startswith("/* mysql-connector-j") or sql in (
            "SET character_set_results = NULL", "SET autocommit=1",
            "SELECT @@session.transaction_read_only"):
        return "驱动初始化/驱动内部"
    if sql.startswith(("CREATE DATABASE", "DROP TABLE", "CREATE TABLE", "INSERT INTO")) or sql == "USE m7_bi_replay":
        return "建库建表"
    if "m7_bi_rerun_md_marker" in sql:
        return "标记查询"
    if sql in REPLAY:
        return "回放语句"
    return "DatabaseMetaData 内部语句"


def main():
    src, dst = sys.argv[1], sys.argv[2]
    events = [json.loads(l) for l in open(src, encoding="utf-8")]
    resp = {}
    for e in events:
        if e["event"] in ("ok", "err", "eof"):
            resp.setdefault((e["connection"], e.get("command_id")), []).append(e)
    out = []
    for e in events:
        c = e["connection"]
        ev = e["event"]
        if ev == "open":
            out.append(f"=== 连接 {c} 打开")
        elif ev == "greeting":
            out.append(f"连接 {c} 服务端 greeting: connection_id={e['connection_id']} server_version={e['server_version']} plugin={e['plugin']}（scramble 不记录）")
        elif ev == "login":
            out.append(f"连接 {c} 客户端握手应答: user={e['user']} database={e['database']} plugin={e['plugin']}（认证应答字节不记录）")
        elif ev == "command":
            rs = resp.get((c, e["command_id"]), [])
            r = "; ".join(
                (f"OK warnings={x.get('warnings')}" if x["event"] == "ok"
                 else f"EOF warnings={x.get('warnings')}" if x["event"] == "eof"
                 else f"ERR {x.get('errno')}/{x.get('sqlstate')} {x.get('message')}")
                for x in rs) or "（结果集）"
            sql = e.get("sql")
            out.append(f"连接 {c} #{e['command_id']:>2} {e['name']:<9} [{classify(sql)}] {json.dumps(sql, ensure_ascii=False)} -> {r}")
        elif ev == "closed":
            out.append(f"=== 连接 {c} 关闭")
        elif ev in ("decode_error", "relay_end"):
            out.append(f"连接 {c} {ev}: {e.get('message')}")
    open(dst, "w", encoding="utf-8").write("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
