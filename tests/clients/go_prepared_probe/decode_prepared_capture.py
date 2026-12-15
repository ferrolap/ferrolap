"""解码 capture_raw_frames.py 记录的原始帧，按命令归组并解析 COM_STMT_PREPARE 响应。

PREPARE 响应：OK 包（0x00）+ statement id（4 字节）+ column count（2 字节）+ param count（2 字节）
[+ 保留字节 + warning count]，随后是 param count 个参数定义（有参数时再跟一个 EOF），
再是 column count 个结果列定义（column count > 0 时再跟一个 EOF）。
EXECUTE 结果集：首包是列数（不是 OK 包），随后是列定义与二进制行。两者在此分开统计。
"""

import json
import sys

COMMANDS = {1: "COM_QUIT", 2: "COM_INIT_DB", 3: "COM_QUERY", 14: "COM_PING",
            22: "COM_STMT_PREPARE", 23: "COM_STMT_EXECUTE", 24: "COM_STMT_SEND_LONG_DATA",
            25: "COM_STMT_CLOSE", 26: "COM_STMT_RESET", 28: "COM_STMT_FETCH",
            31: "COM_RESET_CONNECTION"}


def lenc_str(b, i):
    n = b[i]
    if n < 251:
        return b[i + 1:i + 1 + n], i + 1 + n
    if n == 0xFC:
        n = int.from_bytes(b[i + 1:i + 3], "little"); return b[i + 3:i + 3 + n], i + 3 + n
    raise ValueError("unexpected length tag")


def coldef(b):
    i = 0
    parts = []
    for _ in range(6):
        s, i = lenc_str(b, i)
        parts.append(s.decode("utf-8", "replace"))
    # parts: catalog, schema, table, org_table, name, org_name
    return dict(name=parts[4], org_name=parts[5], table=parts[2])


def is_eof(b):
    return len(b) >= 1 and b[0] == 0xFE and len(b) < 9


def main(path):
    frames = [json.loads(l) for l in open(path, encoding="utf-8")]
    out = []
    groups = []
    cur = None
    for idx, f in enumerate(frames):
        if "hex" not in f:
            out.append(dict(idx=idx, direction=f["direction"], seq=f["sequence"],
                            note=f.get("redacted", "")))
            continue
        b = bytes.fromhex(f["hex"])
        if f["direction"] == "C->S" and f["sequence"] == 0 and b:
            code = b[0]
            cur = dict(idx=idx, code=code, name=COMMANDS.get(code, f"COM_UNKNOWN_{code}"),
                       responses=[])
            if code in (3, 22):
                cur["sql"] = b[1:].decode("utf-8", "replace")
            if code in (23, 24, 25, 26, 28):
                cur["stmt_id"] = int.from_bytes(b[1:5], "little")
            groups.append(cur)
        elif f["direction"] == "S->C" and cur is not None:
            cur["responses"].append((f["sequence"], b))

    report = []
    for g in groups:
        item = {k: g[k] for k in ("idx", "name", "sql", "stmt_id") if k in g}
        resp = g["responses"]
        if g["code"] == 22 and resp:
            ok = resp[0][1]
            if ok[0] == 0xFF:
                item["prepare_error"] = int.from_bytes(ok[1:3], "little")
            elif ok[0] == 0x00 and len(ok) >= 9:
                sid = int.from_bytes(ok[1:5], "little")
                ncol = int.from_bytes(ok[5:7], "little")
                nparam = int.from_bytes(ok[7:9], "little")
                rest = [b for _, b in resp[1:]]
                i = 0
                params = []
                if nparam:
                    for _ in range(nparam):
                        params.append(coldef(rest[i])); i += 1
                    if i < len(rest) and is_eof(rest[i]):
                        i += 1
                cols = []
                for _ in range(ncol):
                    cols.append(coldef(rest[i])); i += 1
                tail_eof = i < len(rest) and is_eof(rest[i])
                item["prepare_response"] = dict(
                    ok_hex=ok.hex(), statement_id=sid, column_count=ncol, param_count=nparam,
                    param_defs=[p["name"] for p in params],
                    prepare_column_defs=[c["name"] for c in cols],
                    prepare_column_def_count=len(cols), trailing_eof=bool(tail_eof))
            else:
                item["prepare_unexpected_first_byte"] = ok[0]
        elif g["code"] == 23 and resp:
            first = resp[0][1]
            if first[0] == 0xFF:
                item["execute_error"] = int.from_bytes(first[1:3], "little")
            else:
                ncol = first[0]
                rest = [b for _, b in resp[1:]]
                cols = [coldef(rest[k])["name"] for k in range(ncol)]
                rows = [b for b in rest[ncol + 1:] if not is_eof(b) and b[0] == 0x00]
                item["execute_resultset"] = dict(first_packet_hex=first.hex(),
                                                 column_count=ncol, column_defs=cols,
                                                 binary_rows=len(rows))
        elif g["code"] == 3 and resp:
            first = resp[0][1]
            if first[0] == 0xFF:
                item["error"] = int.from_bytes(first[1:3], "little")
        report.append(item)
    json.dump(dict(redacted_frames=[o for o in out], commands=report), sys.stdout,
              ensure_ascii=False, indent=2)
    print()


if __name__ == "__main__":
    main(sys.argv[1])
