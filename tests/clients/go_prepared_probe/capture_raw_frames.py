"""在 tests/clients/capture_proxy.py 之上记录原始 MySQL 帧，用于区分 PREPARE 响应与 EXECUTE 结果集。

- 复用 capture_proxy 的 Proxy/Relay 转发与事件解析，不改原代理。
- 额外把每个完整 MySQL 帧的方向、序号、负载十六进制写入 raw JSONL。
- 认证阶段客户端发出的应答包（握手应答、认证切换应答）不写入任何字节，只记长度。
"""

import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import capture_proxy as cp  # noqa: E402
import json  # noqa: E402
import socket  # noqa: E402
import socketserver  # noqa: E402
from contextlib import suppress  # noqa: E402


class RawProxy(cp.Proxy):
    def __init__(self, upstream_port, path, raw_path):
        self.raw_path = Path(raw_path)
        self.raw_path.write_text("")
        self.raw_lock = threading.Lock()
        super().__init__(upstream_port, path)
        self.RequestHandlerClass = RawRelay


class RawRelay(cp.Relay):
    def handle(self):
        connection = next(self.server.ids)
        server = self.server

        def emit(event, **values):
            with server.lock, server.path.open("a", encoding="utf-8") as log:
                log.write(json.dumps(dict(connection=connection, event=event, **values),
                                     ensure_ascii=False) + "\n")

        def raw(outgoing, seq, payload, redact):
            rec = dict(connection=connection, direction="C->S" if outgoing else "S->C",
                       sequence=seq, length=len(payload))
            if redact:
                rec["redacted"] = "认证应答字节，不记录"
            else:
                rec["hex"] = bytes(payload).hex()
            with server.raw_lock, server.raw_path.open("a", encoding="utf-8") as log:
                log.write(json.dumps(rec, ensure_ascii=False) + "\n")

        transcript = cp.Transcript(emit)
        observe_lock = threading.Lock()
        # 认证阶段跟踪：服务端 greeting 之后、进入命令阶段之前，客户端发出的包都是认证应答。
        auth = {"server_greeted": False, "done": False}
        auth_lock = threading.Lock()

        def relay(source, destination, outgoing):
            message = bytearray()
            first_seq = 0
            try:
                with source.makefile("rb") as stream:
                    while header := stream.read(4):
                        if len(header) != 4:
                            raise EOFError("不完整包头")
                        size = cp.number(header[:3])
                        payload = stream.read(size)
                        if len(payload) != size:
                            raise EOFError("不完整负载")
                        if not message:
                            first_seq = header[3]
                        message.extend(payload)
                        if size != cp.MAX_FRAME:
                            with auth_lock:
                                if not outgoing and not auth["server_greeted"]:
                                    auth["server_greeted"] = True
                                    redact = False
                                elif outgoing and auth["server_greeted"] and not auth["done"]:
                                    redact = True
                                else:
                                    redact = False
                                if not outgoing and auth["server_greeted"] and not auth["done"]:
                                    # 服务端认证结果：OK 进入命令阶段；ERR 结束；认证切换继续等待客户端应答。
                                    if message and message[0] in (0x00, 0xFF):
                                        auth["done"] = True
                            raw(outgoing, first_seq, message, redact)
                            with observe_lock:
                                try:
                                    transcript.observe(outgoing, first_seq, message)
                                except (IndexError, ValueError, KeyError, TypeError) as exc:
                                    emit("decode_error", direction="client" if outgoing else "server",
                                         message=str(exc))
                            message.clear()
                        destination.sendall(header)
                        destination.sendall(payload)
            except (OSError, EOFError) as exc:
                emit("relay_end", direction="client" if outgoing else "server", message=str(exc))
            finally:
                with suppress(OSError):
                    destination.shutdown(socket.SHUT_WR)

        with socket.create_connection(("127.0.0.1", server.upstream_port)) as upstream:
            host, port = upstream.getsockname()
            emit("open", peer=f"{host}:{port}")
            worker = threading.Thread(target=relay, args=(self.request, upstream, True), daemon=True)
            worker.start()
            relay(upstream, self.request, False)
            worker.join()
        emit("closed")


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("upstream_port", type=int)
    p.add_argument("jsonl")
    p.add_argument("raw_jsonl")
    o = p.parse_args()
    with RawProxy(o.upstream_port, o.jsonl, o.raw_jsonl) as proxy:
        print(f"listening 127.0.0.1:{proxy.port}", flush=True)
        proxy.worker.join()
