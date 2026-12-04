"""执行逐行输入的 SQL，并保留驱动返回的值、元数据和完整错误。"""
from contextlib import closing
import sys
import traceback


def _driver_error(exc):
    # 服务端错误码通常小于 2000；2000 以上多为客户端/协议层错误，不能当作已消费结果。
    args = getattr(exc, "args", ())
    if not args or not isinstance(args[0], int):
        return None
    code = args[0]
    if code <= 0 or code >= 2000:
        return None
    state = getattr(exc, "sqlstate", None) or "—"
    return code, state


def replay(connect):
    statements = ok = err = failed = 0
    with closing(connect()) as conn:
        with conn.cursor() as cursor:
            for line in sys.stdin:
                sql = line.rstrip("\n")
                print(f"> {sql}", flush=True)
                statements += 1
                try:
                    if sql == ":ping":
                        conn.ping()  # 两个版本的默认参数关闭自动重连。
                    elif sql.startswith(":db "):
                        conn.select_db(sql[4:])
                    else:
                        cursor.execute(sql)
                        while True:
                            if cursor.description:
                                print(repr(cursor.description))
                                print(repr(cursor.fetchall()))
                            if not cursor.nextset():
                                break
                    print("PROBE_STMT\tok", flush=True)
                    ok += 1
                except Exception as exc:
                    traceback.print_exc()
                    parsed = _driver_error(exc)
                    if parsed:
                        print(f"PROBE_STMT\terr\t{parsed[0]}\t{parsed[1]}", flush=True)
                        err += 1
                    else:
                        print(f"PROBE_STMT\tfailed\t{type(exc).__name__}", flush=True)
                        failed += 1
    print(f"PROBE_REPLAY\tdone\tstatements={statements}\tok={ok}\terr={err}\tfailed={failed}",
          flush=True)
    if failed:
        sys.exit(1)
