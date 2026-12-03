"""执行逐行输入的 SQL，并保留驱动返回的值、元数据和完整错误。"""
from contextlib import closing
import sys
import traceback


def replay(connect):
    with closing(connect()) as conn:
        with conn.cursor() as cursor:
            for line in sys.stdin:
                sql = line.rstrip("\n")
                print(f"> {sql}", flush=True)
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
                except Exception:
                    traceback.print_exc()
