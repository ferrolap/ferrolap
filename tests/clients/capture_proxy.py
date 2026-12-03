"""仅监听回环地址的 MySQL 明文抓包代理。认证应答字节不写入日志。"""

import argparse
import itertools
import json
import socket
import socketserver
import threading
import time
from contextlib import suppress
from pathlib import Path

MAX_FRAME = 0xFFFFFF
# 保留 PROCESS_INFO（0x0A）、PROCESS_KILL（0x0C）等历史命令名。
COMMANDS = dict(enumerate("""
SLEEP QUIT INIT_DB QUERY FIELD_LIST CREATE_DB DROP_DB REFRESH SHUTDOWN
STATISTICS PROCESS_INFO CONNECT PROCESS_KILL DEBUG PING TIME DELAYED_INSERT
CHANGE_USER BINLOG_DUMP TABLE_DUMP CONNECT_OUT REGISTER_SLAVE STMT_PREPARE
STMT_EXECUTE STMT_SEND_LONG_DATA STMT_CLOSE STMT_RESET SET_OPTION STMT_FETCH
DAEMON BINLOG_DUMP_GTID RESET_CONNECTION
""".split()))


def number(data):
    return int.from_bytes(data, "little")


def string(data):
    return data.decode("utf-8", errors="replace")


def cstring(data, offset):
    end = data.index(0, offset)
    return string(data[offset:end]), end + 1


def length(data, offset):
    tag = data[offset]
    if tag < 251:
        return tag, offset + 1
    if tag == 251:
        return None, offset + 1
    width = {252: 2, 253: 3, 254: 8}[tag]
    return number(data[offset + 1:offset + 1 + width]), offset + 1 + width


def fields(data, count):
    offset = 0
    values = []
    for _ in range(count):
        size, offset = length(data, offset)
        values.append(None if size is None else string(data[offset:offset + size]))
        offset += size or 0
    if offset != len(data):
        raise ValueError("长度编码字段与包长不符")
    return values


def greeting(data):
    version, i = cstring(data, 1)
    capabilities = number(data[i + 13:i + 15]) | number(data[i + 18:i + 20]) << 16
    return dict(protocol=data[0], server_version=version, connection_id=number(data[i:i + 4]),
                capability=capabilities, collation=data[i + 15], status=number(data[i + 16:i + 18]),
                scramble=(data[i + 4:i + 12] + data[i + 31:i + 43]).hex(),
                plugin=cstring(data, i + 44)[0])


def login(data):
    caps = number(data[:4])
    user, i = cstring(data, 32)
    if caps & (1 << 21):
        size, i = length(data, i)
        i += size or 0
    elif caps & (1 << 15):
        i += 1 + data[i]
    else:
        i = data.index(0, i) + 1
    db, i = cstring(data, i) if caps & 8 else (None, i)
    plugin = cstring(data, i)[0] if caps & (1 << 19) else None
    return dict(user=user, database=db, capability=caps, plugin=plugin)


class Transcript:
    def __init__(self, emit):
        self.emit = emit
        self.phase = "greeting"
        self.caps = 0
        self.command = None
        self.index = 0
        self.remaining = 0
        self.columns = 0
        self.state = "start"
        self.row_count = 0
        self.expect_switch_response = False

    def observe(self, outgoing, seq, data):
        if not data:
            if outgoing and self.phase == "auth" and self.expect_switch_response:
                self.emit("auth_switch_response", sequence=seq)
                self.expect_switch_response = False
            return
        tag = data[0]
        if self.phase == "greeting" and not outgoing and tag != 255:
            self.emit("greeting", sequence=seq, **greeting(data))
            self.phase = "auth"
        elif outgoing:
            if self.phase == "auth" and seq == 1:
                info = login(data)
                self.caps = info["capability"]
                self.emit("login", sequence=seq, **info)
            elif self.phase == "auth" and self.expect_switch_response:
                self.emit("auth_switch_response", sequence=seq)
                self.expect_switch_response = False
            elif self.phase == "commands" and seq == 0:
                self.index += 1
                self.command = tag
                self.state = "start"
                self.row_count = 0
                self.emit("command", sequence=seq, command_id=self.index,
                          code=tag, name="COM_" + COMMANDS.get(tag, f"UNKNOWN_{tag}"),
                          sql=string(data[1:]) if tag == 3 else None)
        elif tag == 255:
            self.emit("err", sequence=seq, command_id=self.index, errno=number(data[1:3]),
                      sqlstate=string(data[4:9]) if data[3:4] == b"#" else None,
                      message=string(data[9:] if data[3:4] == b"#" else data[3:]))
            if self.phase != "commands":
                self.phase = "rejected"
        elif self.phase == "auth":
            if tag == 254:
                self.expect_switch_response = True
                self.emit("auth_switch", sequence=seq, plugin=cstring(data, 1)[0])
            elif tag == 0:
                self.ok(seq, data)
                self.phase = "commands"
            else:
                self.emit("auth_other", sequence=seq, code=tag)
        elif self.phase == "commands":
            self.result(seq, data)

    def ok(self, seq, data):
        _, i = length(data, 1)
        _, i = length(data, i)
        status = number(data[i:i + 2])
        self.emit("ok", sequence=seq, command_id=self.index, status=status,
                  warnings=number(data[i + 2:i + 4]))
        return status

    def result(self, seq, data):
        tag = data[0]
        deprecate = self.caps & (1 << 24)
        if tag == 254 and len(data) < 9:
            if self.state == "column_end":
                self.state = "rows"
                return
            if deprecate:
                self.ok(seq, data)
            else:
                self.emit("eof", sequence=seq, command_id=self.index,
                          status=number(data[3:5]), warnings=number(data[1:3]))
            self.state = "start"
        elif self.command == 4 or self.state == "columns":
            offset = 0
            for _ in range(6):
                size, offset = length(data, offset)
                offset += size
            names = fields(data[:offset], 6)
            self.emit("column", command_id=self.index, name=names[4],
                      charset=number(data[offset + 1:offset + 3]), type=data[offset + 7],
                      flags=number(data[offset + 8:offset + 10]), decimals=data[offset + 10])
            if self.command == 4:
                return
            self.remaining -= 1
            if self.remaining == 0:
                self.state = "rows" if deprecate else "column_end"
        elif self.state == "start":
            if tag == 0:
                self.ok(seq, data)
            elif self.command in (3, 10):
                self.columns, _ = length(data, 0)
                self.remaining = self.columns
                self.state = "columns"
                self.row_count = 0
        elif self.state == "rows" and self.row_count < 128:
            self.emit("row", command_id=self.index, values=fields(data, self.columns))
            self.row_count += 1


class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, upstream_port, path):
        self.upstream_port = upstream_port
        self.path = Path(path)
        self.path.touch(exist_ok=True)
        self.lock = threading.Lock()
        self.ids = itertools.count(1)
        super().__init__(("127.0.0.1", 0), Relay)

    @property
    def port(self):
        return self.server_address[1]

    def __enter__(self):
        self.worker = threading.Thread(target=self.serve_forever, daemon=True)
        self.worker.start()
        return self

    def __exit__(self, *exc):
        self.shutdown()
        self.server_close()
        self.worker.join()

    def drain(self, timeout=1):
        """客户端退出后，等它的 QUIT 或 TCP EOF 被记录。"""
        deadline = time.monotonic() + timeout
        while True:
            events = self.events()
            active = {e["connection"] for e in events if e["event"] == "open"}
            active -= {e["connection"] for e in events if e["event"] == "closed"}
            if not active or time.monotonic() >= deadline:
                return events
            time.sleep(0.01)

    def events(self):
        with self.lock:
            if not self.path.exists():
                return []
            return [json.loads(line) for line in self.path.read_text().splitlines()]


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        connection = next(self.server.ids)

        def emit(event, **values):
            with self.server.lock, self.server.path.open("a", encoding="utf-8") as log:
                log.write(json.dumps(dict(connection=connection, event=event, **values),
                                     ensure_ascii=False) + "\n")

        transcript = Transcript(emit)
        observe_lock = threading.Lock()

        def relay(source, destination, outgoing):
            message = bytearray()
            first_seq = 0
            try:
                with source.makefile("rb") as stream:
                    while header := stream.read(4):
                        if len(header) != 4:
                            raise EOFError("不完整包头")
                        size = number(header[:3])
                        payload = stream.read(size)
                        if len(payload) != size:
                            raise EOFError("不完整负载")
                        if not message:
                            first_seq = header[3]
                        message.extend(payload)
                        if size != MAX_FRAME:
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

        with socket.create_connection(("127.0.0.1", self.server.upstream_port)) as upstream:
            host, port = upstream.getsockname()
            emit("open", peer=f"{host}:{port}")
            worker = threading.Thread(target=relay, args=(self.request, upstream, True), daemon=True)
            worker.start()
            relay(upstream, self.request, False)
            worker.join()
        emit("closed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("upstream_port", type=int)
    parser.add_argument("jsonl")
    options = parser.parse_args()
    with Proxy(options.upstream_port, options.jsonl) as proxy:
        print(f"listening 127.0.0.1:{proxy.port}", flush=True)
        proxy.worker.join()
