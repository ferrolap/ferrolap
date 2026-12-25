"""解码 capture-raw.jsonl：PREPARE 响应 + EXECUTE 参数类型字节。

COM_STMT_EXECUTE 负载（新参数绑定）：
  cmd(1) stmt_id(4) flags(1) iteration(4)
  null_bitmap((n+7)//8) new_params_bound(1)
  若 new_params_bound==1：每个参数 2 字节 (type + flags)
  随后是参数值。
本脚本在已知/推断的 param_count 下解析类型字节；若无法从同连接先前 PREPARE 得知 param_count，
则在 new_params_bound==1 时尝试按常见单参数解析，并原样记录类型十六进制。
"""
import json
import sys

COMMANDS = {1: "COM_QUIT", 2: "COM_INIT_DB", 3: "COM_QUERY", 14: "COM_PING",
            22: "COM_STMT_PREPARE", 23: "COM_STMT_EXECUTE", 24: "COM_STMT_SEND_LONG_DATA",
            25: "COM_STMT_CLOSE", 26: "COM_STMT_RESET", 28: "COM_STMT_FETCH",
            31: "COM_RESET_CONNECTION"}

MYSQL_TYPES = {
    0x00: "DECIMAL", 0x01: "TINY", 0x02: "SHORT", 0x03: "LONG", 0x04: "FLOAT",
    0x05: "DOUBLE", 0x06: "NULL", 0x07: "TIMESTAMP", 0x08: "LONGLONG", 0x09: "INT24",
    0x0a: "DATE", 0x0b: "TIME", 0x0c: "DATETIME", 0x0d: "YEAR", 0x0f: "VARCHAR",
    0xf6: "NEWDECIMAL", 0xf9: "TINY_BLOB", 0xfa: "MEDIUM_BLOB", 0xfb: "LONG_BLOB",
    0xfc: "BLOB", 0xfd: "VAR_STRING", 0xfe: "STRING", 0xff: "GEOMETRY",
}


def lenc_str(b, i):
    n = b[i]
    if n < 251:
        return b[i + 1:i + 1 + n], i + 1 + n
    if n == 0xFC:
        n = int.from_bytes(b[i + 1:i + 3], "little")
        return b[i + 3:i + 3 + n], i + 3 + n
    raise ValueError("unexpected length tag")


def coldef(b):
    i = 0
    parts = []
    for _ in range(6):
        s, i = lenc_str(b, i)
        parts.append(s.decode("utf-8", "replace"))
    return dict(name=parts[4], org_name=parts[5], table=parts[2])


def is_eof(b):
    return len(b) >= 1 and b[0] == 0xFE and len(b) < 9


def parse_execute_params(payload, param_count):
    """payload 含 cmd 字节。返回 dict。"""
    out = {"raw_head_hex": payload[:min(32, len(payload))].hex()}
    if len(payload) < 10:
        out["note"] = "payload too short"
        return out
    stmt_id = int.from_bytes(payload[1:5], "little")
    flags = payload[5]
    iteration = int.from_bytes(payload[6:10], "little")
    out.update(stmt_id=stmt_id, flags=flags, iteration=iteration)
    if param_count is None:
        out["param_count_known"] = False
        # 仍尝试：若长度够且假设 1 参数
        if len(payload) >= 13:
            # null_bitmap 1 byte for 1 param, then new_params_bound
            i = 10
            # 无法可靠知道；记录从 offset 10 起的若干字节
            out["tail_hex"] = payload[10:min(len(payload), 40)].hex()
        return out
    out["param_count_known"] = True
    out["param_count"] = param_count
    i = 10
    if param_count == 0:
        out["params"] = []
        return out
    nb = (param_count + 7) // 8
    null_bitmap = payload[i:i + nb]
    i += nb
    out["null_bitmap_hex"] = null_bitmap.hex()
    if i >= len(payload):
        out["note"] = "missing new_params_bound"
        return out
    new_bound = payload[i]
    i += 1
    out["new_params_bound"] = new_bound
    params = []
    if new_bound == 1:
        for p in range(param_count):
            if i + 2 > len(payload):
                params.append({"index": p + 1, "error": "truncated type"})
                break
            typ = payload[i]
            fl = payload[i + 1]
            i += 2
            params.append({
                "index": p + 1,
                "type_byte": typ,
                "type_name": MYSQL_TYPES.get(typ, f"UNKNOWN_0x{typ:02x}"),
                "flags_byte": fl,
                "unsigned": bool(fl & 0x80),
                "null": bool(null_bitmap[p // 8] & (1 << (p % 8))) if p // 8 < len(null_bitmap) else None,
            })
        out["value_bytes_hex"] = payload[i:].hex()
    else:
        out["note"] = "new_params_bound!=1；未附带类型表"
        out["value_bytes_hex"] = payload[i:].hex()
    out["params"] = params
    return out


def main(path):
    frames = [json.loads(l) for l in open(path, encoding="utf-8")]
    groups = []
    cur = None
    # stmt_id -> param_count from PREPARE on this connection stream (single conn assumed per file sections)
    stmt_params = {}
    for idx, f in enumerate(frames):
        if "hex" not in f:
            continue
        b = bytes.fromhex(f["hex"])
        if f["direction"] == "C->S" and f["sequence"] == 0 and b:
            code = b[0]
            cur = dict(idx=idx, code=code, name=COMMANDS.get(code, f"COM_UNKNOWN_{code}"),
                       responses=[], payload=b)
            if code in (3, 22):
                cur["sql"] = b[1:].decode("utf-8", "replace")
            if code in (23, 24, 25, 26, 28):
                cur["stmt_id"] = int.from_bytes(b[1:5], "little")
            groups.append(cur)
        elif f["direction"] == "S->C" and cur is not None:
            cur["responses"].append((f["sequence"], b))

    report = []
    counts = {"COM_STMT_PREPARE": 0, "COM_STMT_EXECUTE": 0, "COM_STMT_CLOSE": 0,
              "COM_STMT_RESET": 0, "COM_QUERY": 0}
    for g in groups:
        name = g["name"]
        if name in counts:
            counts[name] += 1
        item = {k: g[k] for k in ("idx", "name", "sql", "stmt_id") if k in g}
        resp = g["responses"]
        if g["code"] == 22 and resp:
            ok = resp[0][1]
            if ok[0] == 0xFF:
                item["prepare_error"] = int.from_bytes(ok[1:3], "little")
                item["prepare_error_msg"] = ok[3:].decode("utf-8", "replace")
            elif ok[0] == 0x00 and len(ok) >= 9:
                sid = int.from_bytes(ok[1:5], "little")
                ncol = int.from_bytes(ok[5:7], "little")
                nparam = int.from_bytes(ok[7:9], "little")
                stmt_params[sid] = nparam
                item["prepare_response"] = dict(
                    ok_hex=ok.hex(), statement_id=sid, column_count=ncol, param_count=nparam)
        if g["code"] == 23:
            pc = stmt_params.get(g.get("stmt_id"))
            item["execute_params"] = parse_execute_params(g["payload"], pc)
            if resp:
                first = resp[0][1]
                if first and first[0] == 0xFF:
                    item["execute_error"] = {
                        "errno": int.from_bytes(first[1:3], "little"),
                        "msg": first[3:].decode("utf-8", "replace"),
                    }
                else:
                    item["execute_result_head"] = first[:16].hex() if first else ""
                    # 粗判：首字节小整数且非 0x00/0xFF/0xFE 视为列数包（二进制结果集）
                    if first and first[0] not in (0x00, 0xFF, 0xFE):
                        item["binary_resultset"] = True
                        item["result_column_count"] = first[0]
        if g["code"] == 3 and resp and resp[0][1] and resp[0][1][0] == 0xFF:
            err = resp[0][1]
            item["query_error"] = {
                "errno": int.from_bytes(err[1:3], "little"),
                "msg": err[3:].decode("utf-8", "replace"),
            }
        report.append(item)

    out = {"command_counts": counts, "stmt_param_counts": stmt_params, "commands": report}
    json.dump(out, sys.stdout, ensure_ascii=False, indent=2)
    print()


if __name__ == "__main__":
    main(sys.argv[1])
