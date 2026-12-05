# 连接 Ferrolap

本机实测使用 TCP 回环地址 `127.0.0.1`，关闭 TLS。连接时使用服务端配置的端口、用户名和口令。Ferrolap 在握手中声明的默认认证插件为 `mysql_native_password`。

## 命令行与 mysqlclient

CLI 8.4.13.1 在实测中使用 `--protocol=TCP` 和 `--ssl-mode=DISABLED`，可执行 `SELECT 1` 验证连接。

```bash
mysql --protocol=TCP --host=127.0.0.1 --port="$FERROLAP_PORT" \
  --user="$FERROLAP_USER" --password --ssl-mode=DISABLED -e 'SELECT 1'
```

CLI 9.7.4.1 和链接 9.7.4.1 的 mysqlclient 2.3.2 在默认配置下收到 `AuthSwitch(mysql_native_password)` 后，客户端报 2059，服务端没有发出认证终包（未把插件装到编译期目录）。在提供 `mysql_native_password` 插件后，本机已测通以下配法。

| 客户端 | 实测可用配置 |
| --- | --- |
| CLI 9.7.4.1 | 在上面的命令中加 `--plugin-dir=/路径/lib/plugin`，指向包含 `mysql_native_password.so` 的目录。同时指定该目录与 `--default-auth=mysql_native_password` 的组合也已测通；此时客户端首个登录包即为 `mysql_native_password`。若同时指定该目录与 `--default-auth=caching_sha2_password`，则客户端首个登录包为 `caching_sha2_password`，同一连接内按序完成 `AuthSwitchRequest(mysql_native_password)` 与认证 OK。 |
| mysqlclient 2.3.2，链接 9.7.4.1 | 在启动 Python 前设置 `LIBMYSQL_PLUGIN_DIR=/路径/lib/plugin`，连接参数用 `ssl_mode="DISABLED"`；此时客户端首个登录包即为 `mysql_native_password`。若再设连接参数 `auth_plugin="caching_sha2_password"`，则走与上相同的 AuthSwitch 路径并已测通。 |
| Connector/J 9.7.0 | 驱动内置 `mysql_native_password`。在连接 URL 中加 `defaultAuthenticationPlugin=caching_sha2_password`，走 AuthSwitch 路径并已测通。 |
| PyMySQL 1.2.4 | 驱动内置 `mysql_native_password`。本机探测通过库内 `_DEFAULT_AUTH_PLUGIN` 测试钩子强制客户端首个登录包为 `caching_sha2_password`（钩子不存在则无法走此路径），连接参数用 `ssl_disabled=True`。 |

只指定插件目录、不强制 `caching_sha2_password` 时，客户端首个登录包即声明 `mysql_native_password`，正确口令可连接。`authswitch` 组在提供插件目录或内置插件的前提下强制客户端首个登录包为 `caching_sha2_password`，4 个客户端仅靠 AuthSwitch 连通：CLI 9.7.4.1、mysqlclient 2.3.2（链 9.7.4.1）、Connector/J 9.7.0、PyMySQL 1.2.4。错误口令和未知用户均收到服务端 1045 / 28000。其他 9.x 版本和安装包未测。链接 8.4.13.1 的 mysqlclient 2.3.2 也以 `ssl_mode="DISABLED"` 通过了本机连接探测。分组证据见 [M5 验收记录](../test/m5-acceptance.md#3-s8-p5-认证分组)。[#122](https://github.com/ferrolap/ferrolap/issues/122)、[#140](https://github.com/ferrolap/ferrolap/pull/140)

## Connector/J

8.4.0、9.7.0 和 26.10.0 使用下列连接参数完成本机探测。把 `PORT` 和 `DATABASE` 换成实际端口和库名。

```text
jdbc:mysql://127.0.0.1:PORT/DATABASE?sslMode=DISABLED&readOnlyPropagatesToServer=false
```

实测保留了 `readOnlyPropagatesToServer=false`，因为读取 `@@session.transaction_read_only` 在早一轮抓包中返回 1105（该抓包未随仓库提交，最终轮已绕开该查询，未再复现）。默认连接抓包中未出现逐字 `SET NAMES`，显式回放已通过。26.10.0 为对照版本，本轮实测范围为文本协议。[issue #120](https://github.com/ferrolap/ferrolap/issues/120)

## PyMySQL 与 autocommit

PyMySQL 1.2.4 使用 `ssl_disabled=True` 可连接，字符集初始化探测已通过。问候包与认证 OK 包均携带 `SERVER_STATUS_AUTOCOMMIT`。#125 之前的测量中，这两包状态位为 `0x0000`，驱动据此判断服务端已关闭 autocommit，未发送初始化用的 `SET AUTOCOMMIT = 0`，而 `SELECT @@autocommit` 读到 1；该结论依赖当时的 `0x0000`，状态位修复后不再成立。确认会话变量时可执行 `SELECT @@autocommit`。事务语句的行为见下表。[issue #120](https://github.com/ferrolap/ferrolap/issues/120)

其他 PyMySQL 版本、启用 TLS 的连接和服务端预处理的正常执行，本轮未测。测试版本与结果见 [M5 验收记录](../test/m5-acceptance.md)。

## 已知差异

| 项目 | 当前行为 | 记录 |
| --- | --- | --- |
| `SELECT @@max_allowed_packet` | 精确匹配的查询由协议层拦截，固定返回 67108864。实测 Connector/J 批量变量查询也得到 67108864，批量查询走会话变量读取路径。 | [兼容性差异清单](../reference/compatibility-differences.md) |
| FLOAT / DOUBLE 文本显示 | 使用最短十进制表示，例如 `2.0` 输出为 `2`。 | [#50](https://github.com/ferrolap/ferrolap/pull/50) |
| 事务语句 | 接受 `BEGIN`、`COMMIT` 和 `ROLLBACK`，每条语句独立提交，回滚后已执行的写入仍可见。 | [#53](https://github.com/ferrolap/ferrolap/pull/53) |
| `SHOW WARNINGS` | 尚未实现。未知 `SET` 的 OK 包可报告 1 条 warning，随后执行 `SHOW WARNINGS` 返回 1235 / 42000。 | [M7 记录项 PQ-M7-01](../../tests/clients/probe_queries.md) |
| `@@session.transaction_read_only`、`@@transaction_read_only` | 查询返回整数 0 或 1，默认 0。`SET SESSION` 只改变当前会话的值，不会启用只读事务。 | [#120](https://github.com/ferrolap/ferrolap/issues/120) |
