---
title: 兼容性与已知限制
lang: zh
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 兼容性与已知限制

> 本文描述的能力状态为「main 上已合入，尚未发布」，另有说明的除外。本文是草稿，不表示任何里程碑已经签收。

本文汇总 main 上的兼容范围：已有测试记录支持的客户端与版本、端口与客户端配置、不支持的功能及替代做法。更细的语义差异见[兼容性差异清单](./compatibility-differences.md)。

## 1. 协议与端口

| 项 | 当前行为 |
| --- | --- |
| 线协议 | 只提供 MySQL 协议。其它线协议不提供；启用预留的其它协议配置时，`ferrolapd` 拒绝启动 |
| MySQL 协议端口 | `mysql.port`，默认 **9030** |
| HTTP 端口 | `http.port`，默认 **8030**（健康检查、指标、Stream Load 等） |
| 监听地址 | `server.listen_host`，默认 `127.0.0.1`，两个端口共用 |
| 服务端版本字符串 | `mysql.server_version`，默认 `8.0.33-ferrolap` |
| 认证插件 | 握手中声明 `mysql_native_password`，客户端使用其它插件时由服务端发起 AuthSwitch |
| TLS | **不提供**。客户端必须关闭 TLS |
| 用户 | 来自配置文件中的 `[[auth.users]]`，没有 `CREATE USER` / `GRANT` 等用户与权限语句 |

## 2. 客户端矩阵

下表只列出仓库内已有测试或探测记录的客户端和版本。**没有记录的客户端或版本不表示已验证**，也不表示不能使用。各条记录都是本机探测记录；记录本身写明「不是验收结论」的，本文保留这一边界。

| 客户端 | 记录中的版本 | 记录结论 | 连接要求 | 记录 |
| --- | --- | --- | --- | --- |
| `mysql` 命令行客户端 | 8.4.13.1 | 可连接，可执行 `SELECT 1` | `--protocol=TCP`、`--ssl-mode=DISABLED` | [连接 Ferrolap](../user-guide/connect.md)；[M5 验收记录](../test/m5-acceptance.md) §2 |
| `mysql` 命令行客户端 | 9.7.4.1 | 默认配置下收到 AuthSwitch 后客户端报 2059，不能连接。提供 `mysql_native_password` 插件目录后可连接；在此基础上强制首个登录包为 `caching_sha2_password` 时，仅靠 AuthSwitch 也能连接 | 加 `--plugin-dir=<含 mysql_native_password.so 的目录>`，并关闭 TLS | [M5 验收记录](../test/m5-acceptance.md) §1（M5-03）、§3；[连接 Ferrolap](../user-guide/connect.md) |
| Connector/J | 8.4.0、9.7.0 | 文本协议探测通过；BI 探测语句回放两个版本各 9 条执行成功；`useServerPrepStmts=true` 下预处理生命周期用例各 4 通过 / 0 失败；预处理类型矩阵重测与补测均未抛错 | `sslMode=DISABLED`；实测连接串另带 `readOnlyPropagatesToServer=false` | [连接 Ferrolap](../user-guide/connect.md)；`tests/clients/bi_probe_replay_rerun/RESULTS.zh.md`；`tests/clients/jdbc_prepared_probe_rerun/RESULTS.zh.md`；`tests/clients/prepared_type_probe_impl_retest/`、`tests/clients/prepared_type_probe_gaps/` |
| Connector/J | 26.10.0 | 非门禁对照版本，记录范围是文本协议探测，不替代 9.7.0 | `sslMode=DISABLED` | [连接 Ferrolap](../user-guide/connect.md)；[M5 验收记录](../test/m5-acceptance.md) §2 |
| Connector/J | 8.2.0 | 只作为 DBeaver 图形界面冒烟所用的驱动出现在记录中，没有单独的探测记录 | — | `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md` |
| PyMySQL | 1.2.4 | 可连接，字符集初始化探测通过；AuthSwitch 路径有连通记录 | `ssl_disabled=True` | [连接 Ferrolap](../user-guide/connect.md)；[M5 验收记录](../test/m5-acceptance.md) §2、§3 |
| mysqlclient | 2.3.2，链接 8.4.13.1 的客户端库 | 连接探测通过 | `ssl_mode="DISABLED"` | [连接 Ferrolap](../user-guide/connect.md)；[M5 验收记录](../test/m5-acceptance.md) §2 |
| mysqlclient | 2.3.2，链接 9.7.4.1 的客户端库 | 与 9.7.4.1 命令行客户端相同：默认配置下报 2059；设置 `LIBMYSQL_PLUGIN_DIR` 指向插件目录后可连接 | `LIBMYSQL_PLUGIN_DIR=<插件目录>`，`ssl_mode="DISABLED"` | [M5 验收记录](../test/m5-acceptance.md) §3；[连接 Ferrolap](../user-guide/connect.md) |
| Go `go-sql-driver/mysql` | v1.9.2，默认配置（未设 `interpolateParams=true`） | 服务端预处理相关用例 7 通过 / 0 失败；类型矩阵重测与补测中参数绑定与结果解码未抛错 | — | `tests/clients/go_prepared_probe/RESULTS.zh.md`；`tests/clients/prepared_type_probe_impl_retest/`；[M7 验收记录](../test/m7-acceptance.md) §3 |
| DBeaver Community | 26.3.0，驱动 Connector/J 8.2.0 | 最近一轮图形界面手工冒烟中，连接、浏览库表、查看列、执行查询四项成功。连接初始化日志仍有读取 `information_schema.KEYWORDS` 和插件信息失败的记录，没有阻止这四项 | — | `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md`；[M7 验收记录](../test/m7-acceptance.md) §3 |

BI 探测语句回放是经 Connector/J 的 `Statement` 执行的，不是由 DBeaver 本身发出。

### 尚未记录为已验证的客户端与用法

- 上表以外的客户端和版本，包括 `mysql` 命令行客户端 9.7.4.1 以外的 9.x 版本，以及 PyMySQL 1.2.4 以外的版本。
- 启用 TLS 的连接。
- Go 驱动 `interpolateParams=true` 的文本插值路径。
- 非 `SELECT` 语句的服务端预处理、`COM_STMT_SEND_LONG_DATA`、游标。
- Connector/J 26.10.0 的服务端预处理。

## 3. 客户端配置要点

- **关闭 TLS。** MySQL 协议连接不提供 TLS。`mysql` 命令行客户端使用 `--ssl-mode=DISABLED`，Connector/J 使用 `sslMode=DISABLED`，PyMySQL 使用 `ssl_disabled=True`，mysqlclient 使用 `ssl_mode="DISABLED"`。
- **使用 TCP。** `mysql` 命令行客户端建议加 `--protocol=TCP`，避免走本地套接字。
- **9.x 命令行客户端和链接 9.x 客户端库的 mysqlclient** 需要能加载 `mysql_native_password` 插件，见上表。
- **端口。** 默认连接 `127.0.0.1:9030`。服务端修改了 `mysql.port` 时，客户端使用相同端口。
- **口令。** 示例配置中的 `root` 为空密码。空密码账户只允许回环监听，见[单机部署](../ops/deployment.md)。

## 4. 服务端预处理语句

- 已实现 `COM_STMT_PREPARE`、`COM_STMT_EXECUTE`、`COM_STMT_CLOSE`。`COM_STMT_PREPARE` 目前只接受 `SELECT`，其它语句类型返回 1235 / 42000。`EXECUTE` 的结果以二进制结果行返回。
- `COM_STMT_RESET`、`COM_STMT_SEND_LONG_DATA` 返回 1047 / 08S01，之后连接仍可继续使用。语句 ID 未知或已关闭时，`COM_STMT_EXECUTE` 也返回 1047 / 08S01。
- `COM_CHANGE_USER`、`COM_RESET_CONNECTION` 返回 1047 / 08S01。
- 参数类型的限制见[连接 Ferrolap](../user-guide/connect.md#服务端预处理语句)。

## 5. 已合入的能力

下列能力的状态为「main 上已合入，尚未发布」：

| 能力 | 当前行为 | 详见 |
| --- | --- | --- |
| 主键 / 唯一键的行存表（#198、#200） | 可以建表、写入和查询；`INSERT` 重复键返回 1062 / 23000 | [DDL 参考](./sql/ddl.md)第 3.3 节、[DML 参考](./sql/dml.md)第 5 节 |
| 按主键的 `UPDATE`、`DELETE`（#198、#280） | 在主键 / 唯一键的行存表上，按完整的主键等值谓词修改或删除；`DELETE` 在单列主键上还可以用 `IN`，`UPDATE` 目前只支持单个等值主键。支持表的全部列类型字面量（#280） | [DML 参考](./sql/dml.md)第 7 节 |
| `REPLACE INTO`（#248、#280） | 按主键的真 UPSERT，只支持 `VALUES`，支持表的全部列类型字面量（#280） | [DML 参考](./sql/dml.md)第 6 节 |
| `FILES()` 的 JSON / NDJSON（#233） | `format='json'` 或 `format='ndjson'` | [DML 参考](./sql/dml.md)第 4 节 |
| `FILES()` CSV 的 `skip_header`、`enclose`、`escape`（#246） | 可用于 `format='csv'` | [DML 参考](./sql/dml.md)第 4 节 |
| 外部 Catalog（#279、#293） | `CREATE EXTERNAL CATALOG` / `DROP EXTERNAL CATALOG`、`SHOW EXTERNAL CATALOGS`、外部表只读查询、时间旅行、元数据表（含 `$partitions` 与元数据表 `DESC`）、REST `/v1/config` 前缀发现、`decimal` / `fixed` 映射及 `decimal` 分区值十进制显示 | [DDL 参考](./sql/ddl.md)第 9 节 |
| `information_schema.views`（#241） | 每个用户视图一行，按（`TABLE_SCHEMA`、`TABLE_NAME`）排序；`information_schema.tables` 以 `TABLE_TYPE = 'VIEW'` 列出用户视图 | [DDL 参考](./sql/ddl.md)第 6 节 |
| `INSERT INTO ... WITH LABEL` 与 `SHOW LOAD`（#290） | 支持按数据库作用域去重的幂等写入与导入事务查询 | [DML 参考](./sql/dml.md)第 8.4 节 |
| Secret 管理与 `FILES()` 读 S3（#289） | 支持 `CREATE / DROP / SHOW SECRETS`（AES-GCM 信封加密）及 `FILES()` 通过 `s3://` 与 `credential` 读取 S3 对象；Routine Load 的 Kafka 凭据尚未接入 Secret | [DDL 参考](./sql/ddl.md)第 11 节、[用 FILES() 读取文件](../user-guide/files-table-function.md) |
| Kafka Routine Load（#288） | 默认构建不含 Kafka 后端，`CREATE ROUTINE LOAD` 返回 1235 / 42000；启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 `librdkafka`（仅支持 plaintext） | [DDL 参考](./sql/ddl.md)第 12 节、[导入数据](../user-guide/data-loading.md) |

## 6. 不支持的功能与替代做法

不支持的语句通常返回 1235 / 42000，错误消息中注明计划阶段或「不计划」。

| 不支持的功能 | 当前行为 | 替代做法 |
| --- | --- | --- |
| TLS | 不提供 | 客户端关闭 TLS，只在可信网络中使用，见[单机部署](../ops/deployment.md) |
| 用户与权限语句（`CREATE USER`、`GRANT` 等）、基于角色的权限控制 | 返回 1235 | 在配置文件的 `[[auth.users]]` 中配置账户 |
| 明细表上的 `UPDATE`、`DELETE`，以及不按完整主键谓词定位的 `UPDATE`、`DELETE` | 返回 1235 | 在主键 / 唯一键的行存表上按主键 `UPDATE` 或 `DELETE`，见 [DML 参考](./sql/dml.md)第 7 节 |
| `INSERT OVERWRITE` | 返回 1235 | 先 `TRUNCATE TABLE`，再 `INSERT` 或导入 |
| `LOAD DATA LOCAL INFILE` | 解析失败 | 使用 [Stream Load](../user-guide/stream-load.md)，或 [`INSERT ... SELECT ... FROM FILES()`](../user-guide/files-table-function.md) |
| `FILES()` 的通配与非 `s3://` URL 路径 | 失败 | 每次读取一个本地文件或单个 `s3://` 对象（CSV、Parquet、JSON 或 NDJSON，#289） |
| Stream Load 两阶段提交（状态：「暂缓」，#110） | 请求头 `two_phase_commit: true` 返回不支持 | 使用普通的一次提交 |
| `PARTITION BY`、`TRUNCATE ... PARTITION` | 返回 1235 | 不分区建表 |
| `AGGREGATE KEY` | 返回 1235 | 使用明细表，在查询时用 `GROUP BY` 聚合 |
| 显式写 `PROPERTIES ("orientation"="column")` 的 `PRIMARY KEY` / `UNIQUE KEY` 表 | 可以建表，写入和查询返回 1235 | 使用默认的 `row`，见 [DDL 参考](./sql/ddl.md)第 3.3 节 |
| 部分列 `UPDATE`（状态：「待决定」，W-5） | `SET` 未列全非主键列时返回 1235 | 在 `SET` 中列出全部非主键列 |
| 明细表的 `PROPERTIES ("orientation"="row")`，以及 `PROPERTIES ("orientation"="hybrid")` | 可以建表，读写返回 1235 | 明细表使用默认的 `column` |
| 二级 `UNIQUE` 约束、一张表多个键子句 | 返回 1235 | — |
| `CREATE INDEX`、`CREATE UNIQUE INDEX` | 返回 1235 | 用 `DUPLICATE KEY` 指定排序键，便于裁剪 |
| `ALTER TABLE` 中 `ADD` / `DROP COLUMN` 以外的操作（如改名、改类型） | 返回 1235 | 新建表后重新导入 |
| 物化视图、Dynamic Table | 返回 1235 | 用普通视图或查询时聚合 |
| `LARGEINT`、无符号整数列、`ARRAY` / `MAP` / `STRUCT` | 建表时报类型不支持（1210） | 大整数可用 `BIGINT` 或 `DECIMAL(38, s)`（**建议**，**待确认**） |
| 多语句事务 | 接受 `BEGIN` / `COMMIT` / `ROLLBACK`，但每条语句独立提交，`ROLLBACK` 不撤销已执行的写入 | 不要依赖回滚 |
| MySQL 协议以外的线协议、Arrow Flight SQL | 不提供 | 使用 MySQL 协议客户端 |

## 7. 已知语义差异

以下是用户较常遇到的差异，完整清单见[兼容性差异清单](./compatibility-differences.md)。

| 项 | 当前行为 |
| --- | --- |
| 事务语句 | 每条语句独立提交，回滚后已执行的写入仍然可见 |
| FLOAT / DOUBLE 文本显示 | 使用最短十进制表示 |
| `SELECT @@max_allowed_packet` | 固定返回 67108864 |
| `SHOW WARNINGS` | 返回 `Level`、`Code`、`Message` 三列。例如未知系统变量的 `SET` 成功后，`SHOW WARNINGS` 返回一行 `Warning`、`1193`、`Unknown system variable '...'` |
| `STRING` 等类型作为排序键 | 不能用作 `DUPLICATE KEY`，见[建表与表模型](../user-guide/tables.md) |

## 相关参考

- [兼容性差异清单](./compatibility-differences.md)
- [连接 Ferrolap](../user-guide/connect.md)
- [建表与表模型](../user-guide/tables.md)
- [单机部署](../ops/deployment.md)
- [术语表](../glossary.md)
