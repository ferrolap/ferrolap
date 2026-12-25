"""附加探测：服务端对未知 / 已关闭 statement id 的响应。

这不是四条生命周期用例本身。不经 Connector/J，直接用最小协议客户端连接，
认证应答不写入输出。依次：
  1. COM_STMT_EXECUTE 一个从未 prepare 过的 statement id
  2. COM_STMT_PREPARE + COM_STMT_CLOSE，再对已关闭的 id 发 COM_STMT_EXECUTE
  3. 同一连接上再执行一条 COM_QUERY，看连接是否仍可用
"""
import hashlib
import json
import socket
import struct
import sys

HOST, PORT = "127.0.0.1", int(sys.argv[1])
USER = b"root"


def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise EOFError
        buf += chunk
    return buf


def read_packet(s):
    h = recv_exact(s, 4)
    n = int.from_bytes(h[:3], "little")
    return h[3], recv_exact(s, n)


def send_packet(s, seq, payload):
    s.sendall(len(payload).to_bytes(3, "little") + bytes([seq]) + payload)


def read_until_end(s):
    """读到 OK / ERR / EOF 结束，返回收到的包摘要。"""
    pk = []
    while True:
        seq, p = read_packet(s)
        if p[0] == 0xFF:
            errno = int.from_bytes(p[1:3], "little")
            state = p[4:9].decode() if p[3:4] == b"#" else None
            msg = (p[9:] if p[3:4] == b"#" else p[3:]).decode("utf-8", "replace")
            pk.append(dict(kind="ERR", errno=errno, sqlstate=state, message=msg, hex=p.hex()))
            return pk
        if p[0] == 0x00:
            pk.append(dict(kind="OK", hex=p.hex()))
            return pk
        if p[0] == 0xFE and len(p) < 9:
            pk.append(dict(kind="EOF", hex=p.hex()))
            return pk
        pk.append(dict(kind="packet", first_byte=p[0], length=len(p), hex=p.hex()[:80]))


def main():
    out = {}
    with socket.create_connection((HOST, PORT)) as s:
        _, g = read_packet(s)
        i = g.index(0, 1)
        scramble = g[i + 4:i + 12]
        caps = int.from_bytes(g[i + 13:i + 15], "little") | int.from_bytes(g[i + 18:i + 20], "little") << 16
        scramble += g[i + 31:i + 43]
        plugin_end = g.index(0, i + 44)
        plugin = g[i + 44:plugin_end].decode()
        out["greeting"] = dict(plugin=plugin, capability=caps)
        CLIENT_LONG_PASSWORD = 1
        CLIENT_PROTOCOL_41 = 1 << 9
        CLIENT_SECURE_CONNECTION = 1 << 15
        CLIENT_PLUGIN_AUTH = 1 << 19
        flags = CLIENT_LONG_PASSWORD | CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH
        # 空密码：认证应答为空
        auth = b""
        payload = (struct.pack("<IIB", flags, 1 << 24, 45) + b"\0" * 23 + USER + b"\0"
                   + bytes([len(auth)]) + auth + b"mysql_native_password\0")
        send_packet(s, 1, payload)
        _, r = read_packet(s)
        out["auth_result"] = "OK" if r[0] == 0 else ("ERR" if r[0] == 0xFF else f"other {r[0]:#x}")
        if r[0] != 0:
            print(json.dumps(out, ensure_ascii=False, indent=2)); return

        steps = []
        send_packet(s, 0, b"" + b"m7_jdbc_probe")
        steps.append(dict(step="COM_INIT_DB m7_jdbc_probe", responses=read_until_end(s)))
        # 1. 未知 id
        send_packet(s, 0, b"\x17" + struct.pack("<IBI", 9999, 0, 1))
        steps.append(dict(step="COM_STMT_EXECUTE 未知 statement id 9999", responses=read_until_end(s)))

        # 2. prepare, close, execute closed id
        send_packet(s, 0, b"\x16" + b"SELECT id FROM t WHERE id = ?")
        prep = []
        sid = None
        while True:
            seq, p = read_packet(s)
            prep.append(p.hex())
            if p[0] == 0xFF:
                break
            if sid is None and p[0] == 0x00 and len(p) >= 12:
                sid = int.from_bytes(p[1:5], "little")
                ncol = int.from_bytes(p[5:7], "little")
                nparam = int.from_bytes(p[7:9], "little")
                expect = nparam + (1 if nparam else 0) + ncol + (1 if ncol else 0)
                got = 0
                continue
            got += 1
            if got >= expect:
                break
        steps.append(dict(step="COM_STMT_PREPARE SELECT id FROM t WHERE id = ?", statement_id=sid, responses_hex=prep))
        send_packet(s, 0, b"\x19" + struct.pack("<I", sid))  # CLOSE 无响应
        steps.append(dict(step=f"COM_STMT_CLOSE statement id {sid}（协议规定无响应）"))
        send_packet(s, 0, b"\x17" + struct.pack("<IBI", sid, 0, 1) + b"\x01" + b"\x01\x03" + struct.pack("<i", 1))
        steps.append(dict(step=f"COM_STMT_EXECUTE 已关闭的 statement id {sid}", responses=read_until_end(s)))

        # 3. 连接是否仍可用
        send_packet(s, 0, b"\x03" + b"SELECT 1")
        steps.append(dict(step="COM_QUERY SELECT 1（检查连接是否仍可用）", responses=read_until_end(s)))
        send_packet(s, 0, b"\x01")
    out["steps"] = steps
    print(json.dumps(out, ensure_ascii=False, indent=2))


main()
