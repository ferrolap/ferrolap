"""把 capture_raw_frames.py 的原始帧整理成按连接、按顺序的命令清单，并标出服务端 ERR 包。

PREPARE 响应首包是 OK 包，其中 statement id、column_count、param_count 取自该包。
EXECUTE 响应首包是列数包。认证应答字节不在原始帧中，这里也不输出。
"""
import json
import sys

COMMANDS = {1: "COM_QUIT", 2: "COM_INIT_DB", 3: "COM_QUERY", 14: "COM_PING",
            22: "COM_STMT_PREPARE", 23: "COM_STMT_EXECUTE", 24: "COM_STMT_SEND_LONG_DATA",
            25: "COM_STMT_CLOSE", 26: "COM_STMT_RESET", 28: "COM_STMT_FETCH"}


def main(path):
    frames = [json.loads(l) for l in open(path, encoding="utf-8")]
    counts = {}
    errs = 0
    cur = None
    pending = []
    for i, f in enumerate(frames):
        conn = f["connection"]
        if "hex" not in f:
            print(f"[{i:3}] conn={conn} {f['direction']} seq={f['sequence']} <{f.get('redacted', '')}>")
            continue
        b = bytes.fromhex(f["hex"])
        if f["direction"] == "C->S" and f["sequence"] == 0 and b:
            code = b[0]
            name = COMMANDS.get(code, f"COM_UNKNOWN_{code}")
            counts[(conn, name)] = counts.get((conn, name), 0) + 1
            extra = ""
            if code in (3, 22):
                sql = b[1:].decode("utf-8", "replace")
                extra = " sql=" + (sql[:60] + "..." if len(sql) > 60 else sql)
            if code in (23, 25, 26):
                extra = f" stmt_id={int.from_bytes(b[1:5], 'little')}"
                if code == 23 and len(b) >= 10:
                    extra += f" flags={b[5]} payload={b.hex()}"
            cur = (conn, code)
            print(f"[{i:3}] conn={conn} C->S {name}{extra}")
        elif f["direction"] == "S->C" and b:
            if b[0] == 0xFF:
                errs += 1
                errno = int.from_bytes(b[1:3], "little")
                st = b[4:9].decode() if b[3:4] == b"#" else ""
                msg = (b[9:] if b[3:4] == b"#" else b[3:]).decode("utf-8", "replace")
                print(f"[{i:3}] conn={conn} S->C ERR errno={errno} sqlstate={st} message={msg}")
            elif cur and cur[0] == conn and cur[1] == 22 and f["sequence"] == 1:
                if b[0] == 0x00 and len(b) >= 9:
                    print(f"[{i:3}] conn={conn} S->C PREPARE_OK stmt_id={int.from_bytes(b[1:5], 'little')}"
                          f" column_count={int.from_bytes(b[5:7], 'little')}"
                          f" param_count={int.from_bytes(b[7:9], 'little')}")
            elif cur and cur[0] == conn and cur[1] == 23 and f["sequence"] == 1:
                print(f"[{i:3}] conn={conn} S->C EXECUTE 结果集首包（列数）={b[0]}")
    print()
    for (conn, name), n in sorted(counts.items()):
        print(f"conn={conn} {name} x{n}")
    print(f"server ERR packets: {errs}")


if __name__ == "__main__":
    main(sys.argv[1])
