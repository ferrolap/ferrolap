---
title: 连接 Ferrolap
lang: zh
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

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

其他 PyMySQL 版本和启用 TLS 的连接，本轮未测。服务端预处理见下文「服务端预处理语句」。测试版本与结果见 [M5 验收记录](../test/m5-acceptance.md)。

## 已知差异

| 项目 | 当前行为 | 记录 |
| --- | --- | --- |
| `SELECT @@max_allowed_packet` | 精确匹配的查询由协议层拦截，固定返回 67108864。实测 Connector/J 批量变量查询也得到 67108864，批量查询走会话变量读取路径。 | [兼容性差异清单](../reference/compatibility-differences.md) |
| FLOAT / DOUBLE 文本显示 | 使用最短十进制表示，例如 `2.0` 输出为 `2`。 | [#50](https://github.com/ferrolap/ferrolap/pull/50) |
| 事务语句 | 接受 `BEGIN`、`COMMIT` 和 `ROLLBACK`，每条语句独立提交，回滚后已执行的写入仍可见。 | [#53](https://github.com/ferrolap/ferrolap/pull/53) |
| `SHOW WARNINGS` | M7 已实现，相关实现已随 #161 合入 `main`。MySQL 形态的未知系统变量 `SET` 仍执行成功，OK 包的 warning 数为 1；随后 `SHOW WARNINGS` 返回 `Level`、`Code`、`Message` 三列，例如一行 `Warning`、`1193`、`Unknown system variable 'unknown_setting'`。`SHOW WARNINGS` 本身不清空诊断区，可以重复执行并得到同样的结果；之后另一条成功解析并交给会话执行的语句（无论成功还是失败）会先清空诊断区，再记录该语句自己的警告；协议测试覆盖的是随后一条没有警告的成功语句。解析失败或一次请求含多条语句而被拒绝时，诊断区不会被清空。M5 验收时该语句仍返回 1235 / 42000。 | [M7 记录项 PQ-M7-01](../../tests/clients/probe_queries.md)；本地协议测试 `bi_protocol.rs` |
| `@@session.transaction_read_only`、`@@transaction_read_only` | 查询返回整数 0 或 1，默认 0。`SET SESSION` 只改变当前会话的值，不会启用只读事务。 | [#120](https://github.com/ferrolap/ferrolap/issues/120) |

## 服务端预处理语句

> 本节描述 M7 实现，相关实现已随 #161 合入 `main`。这不等于 M7 签收。

本地实现已接线 MySQL 协议的 `COM_STMT_PREPARE`、`COM_STMT_EXECUTE` 和 `COM_STMT_CLOSE`：

- `COM_STMT_PREPARE` 目前只接受 `SELECT`。成功时返回语句 ID、参数个数和结果列描述；仓库内的协议测试核对了 PREPARE 返回的结果列与 EXECUTE 结果集的列定义一致。参数列描述仍统一写成 `VAR_STRING`。其他语句类型返回 1235 / 42000。
- `COM_STMT_EXECUTE` 绑定参数后执行，查询结果以二进制结果行返回。
- `COM_STMT_CLOSE` 从当前会话移除该语句，按协议不返回响应。关闭之后再用同一语句 ID 执行，按未知语句 ID 处理。
- 预处理语句只保存在当前会话中，其他会话看不到。

仍不支持的部分：

- `COM_STMT_RESET` 和 `COM_STMT_SEND_LONG_DATA` 返回 1047 / 08S01（`Unknown command`），之后连接仍可继续使用。
- 语句 ID 未在本连接上成功 PREPARE，或已经 CLOSE 时，`COM_STMT_EXECUTE` 返回 1047 / 08S01，连接仍可继续使用。
- 参数类型：协议层接受 NULL、整数、UTF-8 字符串、DOUBLE / FLOAT、DATE、DATETIME / TIMESTAMP 参数；不是合法 UTF-8 的字节按二进制参数保留，期望类型为二进制列时可以使用。原生 TIME 参数、超出有符号 64 位整数范围的无符号整数，以及期望类型为字符类型时不是合法 UTF-8 的二进制参数，仍返回 1235 / 42000。参数个数与语句不一致时返回 1210 / HY000。

以上由仓库内的协议测试和会话层测试覆盖（测试驱动和原始协议包），另有客户端矩阵探测记录：

- Go `go-sql-driver/mysql` v1.9.2 默认配置（未设 `interpolateParams=true`）：`tests/clients/go_prepared_probe/RESULTS.zh.md` 记为 7 通过 / 0 失败。
- Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）：`tests/clients/jdbc_prepared_probe/RESULTS.zh.md` 及重跑 `tests/clients/jdbc_prepared_probe_rerun/RESULTS.zh.md` 中每个版本均为 4 通过 / 0 失败。
- DBeaver Community 26.3.0（驱动 Connector/J 8.2.0）：图形界面手工冒烟 `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md` 中连接、浏览库表、查看列、执行查询四步均成功。

[M7 验收记录](../test/m7-acceptance.md) 把 M7-01、M7-02 记为通过。这不等于 M7 签收，本文也不把 M7 或 M8 写成已通过。

## `information_schema`

> 本节描述 M7 实现，相关实现已随 #161 合入 `main`。这不等于 M7 签收。

本地实现提供 `information_schema.schemata`、`information_schema.tables`、`information_schema.columns`、`information_schema.views`，以及键与约束目录 `information_schema.statistics`、`information_schema.key_column_usage`、`information_schema.table_constraints`、`information_schema.referential_constraints` 共八张虚拟表，内容在查询时由 catalog 动态生成，DDL 之后的下一条语句即可看到变化。`information_schema.views` 在 main 上已合入，尚未发布（#241）。

- `SHOW DATABASES` 的结果包含 `information_schema`，可以 `USE information_schema`。当前库为 `information_schema` 时，`SHOW TABLES` 列出 `columns`、`key_column_usage`、`referential_constraints`、`schemata`、`statistics`、`table_constraints`、`tables`、`views`，未限定库名的查询也可以访问这些虚拟表。
- `information_schema.tables` 中，这些虚拟表自身的 `TABLE_TYPE` 为 `VIEW`。
- 库名 `information_schema` 和上述八张虚拟视图名按 ASCII 大小写不敏感匹配，反引号引用相同。`USE Information_Schema`、`INFORMATION_SCHEMA.TABLES`、`information_schema.COLUMNS`、`INFORMATION_SCHEMA.STATISTICS` 都可以访问对应虚拟对象。结果和 `SHOW DATABASES` / `SHOW TABLES` 仍输出小写规范名。用户库名和用户表名仍区分大小写。
- `SHOW [FULL] COLUMNS`、`DESC` 和 `DESCRIBE` 可以描述这些虚拟表，写法可以是 `information_schema.<视图>`，当前库为 `information_schema` 时也可以只写视图名。输出的列名、类型和可空性与 `information_schema.columns` 中对应虚拟表的记录一致；虚拟表的列没有键和注释。
- 其他 `information_schema` 视图（例如 `ROUTINES`、`PARAMETERS`）不可用，查询或描述时返回 1146 / 42S02。

本地实现已支持 `ALTER TABLE ADD [COLUMN]`、`ADD [COLUMN] IF NOT EXISTS`、`DROP [COLUMN]` 和 `DROP [COLUMN] IF EXISTS`，以及 `FIRST` / `AFTER`，只改元数据。`DEFAULT`、`NOT NULL` 新列、改名、改类型仍返回不支持（1235 / 42000）。分区和索引写法目前不会按不支持语句返回 1235，而是按其它规则失败：`ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` 被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'PARTITION' has unsupported or invalid type p1`；`ALTER TABLE t ADD INDEX idx (a)` 同样被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'INDEX' has unsupported or invalid type idx(a)`；`ALTER TABLE t DROP PARTITION p1` 返回 1064 / 42000（语法错误）。
