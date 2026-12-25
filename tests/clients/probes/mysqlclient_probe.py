"""以指定 libmysqlclient 的 mysqlclient 默认连接参数重放。"""
import os

import MySQLdb

from python_driver import replay


if __name__ == "__main__":
    db = {"db": os.environ["PROBE_DB"]} if "PROBE_DB" in os.environ else {}
    plugin = os.environ.get("PROBE_AUTH_PLUGIN")
    if plugin:
        db["auth_plugin"] = plugin
    replay(lambda: MySQLdb.connect(
        host="127.0.0.1", port=int(os.environ["PROBE_PORT"]), user=os.environ["PROBE_USER"],
        passwd=os.environ["MYSQL_PWD"], ssl_mode="DISABLED", connect_timeout=5,
        read_timeout=15, write_timeout=15, **db))
