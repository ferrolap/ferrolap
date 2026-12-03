"""以 PyMySQL 默认连接参数重放。"""
import os

import pymysql



def connect(port, user, password, database=None):
    return pymysql.connect(host="127.0.0.1", port=int(port), user=user,
                           password=password, database=database, ssl_disabled=True,
                           connect_timeout=5, read_timeout=15, write_timeout=15)


if __name__ == "__main__":
    from python_driver import replay

    replay(lambda: connect(os.environ["PROBE_PORT"], os.environ["PROBE_USER"],
                           os.environ["MYSQL_PWD"], os.environ.get("PROBE_DB")))
