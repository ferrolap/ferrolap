---
title: 错误码汇总
lang: zh
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 错误码汇总

English: [Error Code Summary](error-codes.en.md)

本文汇总[参考文档](README.md)和[用户指南](../user-guide/README.md)各篇中出现的 MySQL 协议错误码、SQLSTATE 和典型消息，按错误码分组，并注明出处。错误码与 SQLSTATE 的对应关系以 `crates/ferrolap-protocol-mysql/src/errors.rs` 中的 `map_error_kind` 为准。HTTP 接口的状态码不在本文范围内，见 [HTTP API 参考](api/http.md)。

消息中的 `...` 表示随语句变化的部分。客户端显示的完整消息以实际返回为准。

## 1. 错误码与 SQLSTATE 对照

| 错误码 | SQLSTATE | 内部错误类别 | 含义 |
| --- | --- | --- | --- |
| 1007 | HY000 | `AlreadyExists(Database)` | 库已存在 |
| 1040 | 08004 | 协议层 | 连接数超过 `[mysql] max_connections` |
| 1045 | 28000 | `AccessDenied` | 认证失败 |
| 1046 | 3D000 | `NoDatabaseSelected` | 没有选择库（`COM_FIELD_LIST`） |
| 1047 | 08S01 | 协议层 | 不支持的命令 |
| 1049 | 42000 | `DatabaseNotFound` | 库不存在，或没有选择库 |
| 1050 | 42S01 | `AlreadyExists(Table)` | 表已存在 |
| 1052 | 23000 | `AmbiguousColumn` | 列名有歧义 |
| 1054 | 42S22 | `ColumnNotFound` | 列不存在 |
| 1062 | 23000 | `AlreadyExists(UniqueKey)` | 主键或唯一键重复 |
| 1064 | 42000 | `Parse` | 语法错误 |
| 1094 | HY000 | `UnknownThread` | 连接不存在 |
| 1105 | HY000 | `Internal`、`Conflict`、`ResourceExhausted`、`AlreadyExists(Label)` | 内部错误、冲突、资源耗尽、label 已被占用 |
| 1146 | 42S02 | `TableNotFound` | 表或视图不存在 |
| 1193 | — | 警告 | 未知系统变量（只出现在 `SHOW WARNINGS` 中） |
| 1210 | HY000 | `InvalidArgument` | 参数不合法 |
| 1235 | 42000 | `Unsupported` | 不支持 |
| 1317 | 70100 | `Cancelled` | 查询被中断 |
| 3024 | HY000 | `Timeout` | 语句执行超时 |

1040 和 1047 由协议层直接返回，不经过 `map_error_kind`。

## 2. 按错误码分组

### 1007 / HY000：库已存在

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `CREATE DATABASE` 时库已存在且没有 `IF NOT EXISTS` | — | [DDL 参考](sql/ddl.md)第 1 节、第 2 节 |
| `CREATE EXTERNAL CATALOG` 时同名外部 Catalog 已存在且没有 `IF NOT EXISTS` | `external catalog '...' already exists` | [DDL 参考](sql/ddl.md)第 1 节、第 9.1 节 |

### 1040 / 08004：连接数超限

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 连接数达到 `[mysql] max_connections`（默认 1024），在握手前拒绝新连接 | `Too many connections` | [兼容性差异清单](compatibility-differences.md) |

### 1045 / 28000：认证失败

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 口令错误或用户未知，不区分用户是否存在 | `Access denied for user '<user>' (using password: YES/NO)` | [兼容性差异清单](compatibility-differences.md)、[连接 Ferrolap](../user-guide/connect.md) |

### 1046 / 3D000：没有选择库

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 没有选择库时执行 `COM_FIELD_LIST` | `no database selected` | [兼容性差异清单](compatibility-differences.md) |

需要当前库的 SQL 语句在没有选择库时返回 1049 / 42000，见下一节。

### 1047 / 08S01：不支持的命令

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `COM_STMT_RESET`、`COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION`；语句 ID 未知或已关闭时的 `COM_STMT_EXECUTE`。之后连接仍可继续使用 | `Unknown command` | [兼容性与已知限制](compatibility.md)第 4 节、[连接 Ferrolap](../user-guide/connect.md#服务端预处理语句)、[兼容性差异清单](compatibility-differences.md) |

### 1049 / 42000：库不存在，或没有选择库

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 没有选择库时，向未写库名的表写入 | `no database selected` | [DML 参考](sql/dml.md)第 1 节 |
| 没有选择库且表名没有写库名时建表 | `no database selected` | [DDL 参考](sql/ddl.md)第 1 节、第 3 节 |
| `USE` 或 `DROP DATABASE` 的库不存在 | `database 'missing' not found` | [DDL 参考](sql/ddl.md)第 2 节、[DML 参考](sql/dml.md)第 2.1 节 |
| `DROP EXTERNAL CATALOG` 的目标不存在且没有 `IF EXISTS` | `external catalog '...' not found` | [DDL 参考](sql/ddl.md)第 9.1 节 |

### 1050 / 42S01：表已存在

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `CREATE TABLE` 时同名表或视图已存在且没有 `IF NOT EXISTS` | — | [DDL 参考](sql/ddl.md)第 1 节、第 3 节 |

### 1052 / 23000：列名有歧义

`map_error_kind` 把列名有歧义映射为 1052 / 23000。参考文档和用户指南目前没有列出这个错误码的具体情形。

### 1054 / 42S22：列不存在

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `INSERT` 列清单中的列不存在 | `INSERT column 'nope' not found` | [DML 参考](sql/dml.md)第 2.1 节 |
| `REPLACE INTO` 列清单中的列不存在 | `REPLACE INTO column 'nope' not found` | [DML 参考](sql/dml.md)第 6 节 |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | `Schema error: No field named "DEFAULT".` | [DML 参考](sql/dml.md)第 8.3 节 |
| `DROP COLUMN` 的列不存在且没有 `IF EXISTS`；`AFTER` 指定的列不存在 | — | [DDL 参考](sql/ddl.md)第 1 节、第 4 节 |

### 1062 / 23000：主键或唯一键重复

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 向主键 / 唯一键的行存表 `INSERT` 已存在的键 | `Duplicate entry for key`；同一条语句内重复时为 `Duplicate entry for key within the same statement` | [DML 参考](sql/dml.md)第 5 节、[兼容性与已知限制](compatibility.md)第 5 节 |

label 已被占用不返回 1062，而是 1105 / HY000，见 1105 一节。

### 1064 / 42000：语法错误

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 语句无法解析，例如表级 `COMMENT`、一条 `DROP TABLE` 列出多张表、`PROPERTIES ()` | `sql parser error: ...` | [DDL 参考](sql/ddl.md)第 1 节、第 3 节、第 3.5 节、第 5 节 |
| `ALTER TABLE t DROP PARTITION p1` | `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30` | [DDL 参考](sql/ddl.md)第 4.3 节 |
| `SHOW COMPUTE NODES` 后面带 `LIKE` / `WHERE` 等其它内容 | `sql parser error: Expected: end of statement, found: LIKE at Line: 1, Column: 20` | [DDL 参考](sql/ddl.md)第 7 节 |
| `INSERT IGNORE`、`INSERT INTO t SET ...`、`LOAD DATA LOCAL INFILE`、`INSERT INTO orders VALUES ()`、不写 `INTO` 的 `REPLACE` | 语法错误 | [DML 参考](sql/dml.md)第 1 节、第 6 节、第 8.3 节 |
| 类型写法无法解析，例如 `MAP<...>`、`STRUCT<...>`、`INT ARRAY` | 解析错误 | [类型参考](sql/types.md)第 1 节、第 10 节 |
| `SET CHARACTER SET utf8mb4` | `sql parser error: Expected: equals sign or TO, found: SET ...` | [会话变量与 SET 参考](sql/variables.md)第 4.3 节 |

### 1094 / HY000：连接不存在

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `KILL` 指定的连接不存在 | `Unknown thread id: 99999` | [DML 参考](sql/dml.md)第 1 节、第 10 节、[兼容性差异清单](compatibility-differences.md) |

### 1105 / HY000：内部错误、冲突与资源耗尽

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 写入或 `CAST` 时值无法转换到目标类型 | 消息中常含 `Cast error`，例如 `Cast error: Can't cast value 128 to type Int8`、`Cannot cast string 'abc' to value of Int64 type` | [类型参考](sql/types.md)第 1 节、第 3 节、第 12 节、[DML 参考](sql/dml.md)第 1 节、第 2.2 节、第 3 节 |
| 整数超出范围、`DECIMAL` 超出精度、非法日历日期 | 同上 | [类型参考](sql/types.md)第 3 节、第 5 节、第 8 节 |
| 不带 `FORCE` 删除非空库 | `database '<库名>' is not empty; drop the tables first or use FORCE` | [DDL 参考](sql/ddl.md)第 1 节、第 2 节、[兼容性差异清单](compatibility-differences.md) |
| 查询内存超限 | `resource exhausted: query memory limit exceeded` | [兼容性差异清单](compatibility-differences.md) |
| label 已被占用，经查询协议暴露时（Stream Load，或 `INSERT INTO ... WITH LABEL` 的 `label` 被状态为 `PREPARE`、`PREPARED`、`VISIBLE` 的事务占用） | `label '<label>' already used by txn <id> (<state>)` | [Stream Load](../user-guide/stream-load.md)、[DML 参考](sql/dml.md)第 8.4 节 |
| `SELECT @@invalid.autocommit` | `Execution error: variable ["@@invalid", "autocommit"] has no type information` | [会话变量与 SET 参考](sql/variables.md)第 3.1 节 |

### 1146 / 42S02：表或视图不存在

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `INSERT` 的目标表不存在 | `table 'demo.nope' not found` | [DML 参考](sql/dml.md)第 1 节、第 2.1 节 |
| `INSERT` 的目标是视图 | `table 'demo.v1' not found` | [DML 参考](sql/dml.md)第 2.1 节 |
| `DROP TABLE`、`TRUNCATE TABLE`、`ALTER TABLE` 的目标不存在且没有 `IF EXISTS`；对视图执行 `DROP TABLE` | — | [DDL 参考](sql/ddl.md)第 1 节、第 5 节 |
| `DROP VIEW` 的目标不存在且没有 `IF EXISTS`；`DESC` 和 `SHOW CREATE TABLE` 用于视图 | — | [DDL 参考](sql/ddl.md)第 6 节 |
| `COM_FIELD_LIST` 用于视图 | — | [兼容性差异清单](compatibility-differences.md) |
| 其它 `information_schema` 视图（例如 `ROUTINES`、`PARAMETERS`） | — | [连接 Ferrolap](../user-guide/connect.md#information_schema) |

### 1193：未知系统变量（警告）

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 未知系统变量的 `SET` 执行成功，OK 包的 warning 数为 1；随后 `SHOW WARNINGS` 返回一行 | `Warning`、`1193`、`Unknown system variable 'unknown_setting'` | [连接 Ferrolap](../user-guide/connect.md#已知差异)、[兼容性与已知限制](compatibility.md)第 7 节、[会话变量与 SET 参考](sql/variables.md)第 4.3 节 |

### 1210 / HY000：参数不合法

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| `INSERT` 值的个数与列数不一致 | `Error during planning: Inconsistent data length across values list: got 2 values in row 0 but expected 3` | [DML 参考](sql/dml.md)第 2.1 节 |
| `INSERT` 列清单中同一列出现多次；列清单使用限定列名 | `duplicate INSERT column 'id'`；`expected an unqualified INSERT column name` | [DML 参考](sql/dml.md)第 2.1 节 |
| `NOT NULL` 列没有值 | `INSERT requires a value for NOT NULL column 'id'` | [DML 参考](sql/dml.md)第 2.1 节、[类型参考](sql/types.md)第 12 节 |
| `INSERT ... ON DUPLICATE KEY UPDATE`、`ON CONFLICT`、`RETURNING`、`INSERT ... PARTITION (...)` | `Error during planning: Insert-on clause not supported` 等 | [DML 参考](sql/dml.md)第 8.3 节 |
| `FILES()` 路径在白名单之外、文件不存在、无法读取、缺少 `path` 或 `format`、参数取值不合法 | `FILES() path is outside storage.files_allowed_dirs`、`FILES() path not found`、`FILES() cannot read the file`、`FILES() requires path and format`、`FILES() column_separator must be exactly one byte` 等 | [DML 参考](sql/dml.md)第 4 节 |
| `REPLACE INTO` 的值不是字面量 | `REPLACE INTO VALUES supports literals only` | [DML 参考](sql/dml.md)第 6 节 |
| `REPLACE INTO` 值的个数不一致、列重复、没有列出主键列、`NOT NULL` 列没有值 | `REPLACE INTO expected 3 value(s) per row, got 2`、`duplicate REPLACE INTO column 'id'`、`REPLACE INTO requires primary-key column 'id'`、`REPLACE INTO requires a value for NOT NULL column '...'` | [DML 参考](sql/dml.md)第 6 节 |
| `REPLACE INTO` / `UPDATE` / `DELETE` 字面量超出列类型范围、无法转换，或非数值字面量前加一元负号（如 `-'1'`、`-TRUE`）；`UPDATE` 的 `SET` 字面量校验在查找主键前执行，主键不存在时也返回 1210 | `cannot convert literal to column type ...`、`integer literal ... does not fit INT`、`Unary operator '-' only supports signed numeric, interval and timestamp types` | [DML 参考](sql/dml.md)第 6 节、第 7 节 |
| 未配置主密钥时执行 `CREATE SECRET` | 包含 `FERROLAP_MASTER_KEY` 的提示 | [DDL 参考](sql/ddl.md)第 11 节 |
| 不支持或非法的列类型，`DECIMAL` 精度 / 标度不合法，`VARCHAR` 未写长度，`CHAR(0)` | `column 'a' has unsupported or invalid type LARGEINT`、`column 'x' has unsupported or invalid type DECIMAL(39,0)` | [类型参考](sql/types.md)第 1 节、第 5 节、第 7 节、第 10 节、[DDL 参考](sql/ddl.md)第 3.1 节、[兼容性与已知限制](compatibility.md)第 6 节 |
| 排序键类型不允许；`DUPLICATE KEY` 不是定义顺序的前 K 列 | `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`；`DUPLICATE KEY must match the first K columns in definition order` | [类型参考](sql/types.md)第 11 节、[DDL 参考](sql/ddl.md)第 3.2 节、[建表与表模型](../user-guide/tables.md)第 3 节、[兼容性差异清单](compatibility-differences.md) |
| 同一张表中列名重复；`ADD COLUMN` 的列已存在且没有 `IF NOT EXISTS`；删除后表没有任何列 | `duplicate column 'c1'` | [DDL 参考](sql/ddl.md)第 3 节、第 4.1 节、第 4.2 节 |
| `PRIMARY KEY` 列没有写 `NOT NULL` | `PRIMARY KEY column 'id' of type INT must be NOT NULL` | [DDL 参考](sql/ddl.md)第 3.3 节 |
| `BUCKETS` 不合法；`HASH` 指定的列不存在或重复；未知属性名或非法取值 | — | [DDL 参考](sql/ddl.md)第 1 节、第 3.4 节、第 3.5 节 |
| `ALTER TABLE t ADD PARTITION ...`、`ALTER TABLE t ADD INDEX ...` 被当作 `ADD COLUMN` | `column 'PARTITION' has unsupported or invalid type p1`、`column 'INDEX' has unsupported or invalid type idx(a)` | [DDL 参考](sql/ddl.md)第 4.3 节 |
| `DROP VIEW` 的目标是表；`OR REPLACE` 与 `IF NOT EXISTS` 同时使用 | — | [DDL 参考](sql/ddl.md)第 6 节 |
| 外部 Catalog 缺少 `type` 或取值不支持；`token` 与 `credential` 同时设置；使用内置目录名 | `external catalog name '...' conflicts with a built-in catalog` | [DDL 参考](sql/ddl.md)第 9.1 节 |
| `SET` 只读变量、取值非法、值是表达式、一条 `SET` 赋多个值 | `system variable 'lower_case_table_names' is read-only`、`invalid value for system variable '变量名'`、`expected a system variable literal`、`expected one system variable value` | [会话变量与 SET 参考](sql/variables.md)第 4.3 节 |
| `SELECT @@missing`、`SELECT @a` | `Error during planning: variable ["@@missing"] has no type information` | [会话变量与 SET 参考](sql/variables.md)第 3.1 节 |

### 1235 / 42000：不支持

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 尚未实现的 DDL，例如 `AGGREGATE KEY`、`PARTITION BY`、`CREATE INDEX`、物化视图、用户与权限语句、`ALTER TABLE` 中 `ADD` / `DROP COLUMN` 以外的操作 | — | [DDL 参考](sql/ddl.md)第 1 节、第 3.6 节、第 4.3 节、第 8 节、[兼容性与已知限制](compatibility.md)第 6 节、[建表与表模型](../user-guide/tables.md)第 1 节 |
| 明细表且 `orientation=row`，写入时 | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` | [DML 参考](sql/dml.md)第 5 节、[导入数据](../user-guide/data-loading.md) |
| 主键 / 唯一键表且 `orientation=column` | `column orientation with primary key / unique key table writes is not implemented` | [DML 参考](sql/dml.md)第 5 节、[DDL 参考](sql/ddl.md)第 3.3 节 |
| `orientation=hybrid` | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` | [DML 参考](sql/dml.md)第 5 节、[用 FILES() 从表函数导入](../user-guide/files-table-function.md) |
| `INSERT OVERWRITE` | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | [DML 参考](sql/dml.md)第 8.1 节 |
| `FILES()` 被禁用、URL 路径、通配符、不支持的格式或参数 | `FILES() is disabled because storage.files_allowed_dirs is empty`、`FILES() does not support URL schemes`、`FILES() does not support glob patterns`、`FILES() format 'jsonl' is not supported` | [DML 参考](sql/dml.md)第 4 节 |
| `REPLACE INTO`、`UPDATE`、`DELETE` 的目标不是主键 / 唯一键的行存表 | `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table`、`UPDATE/DELETE/REPLACE by primary key requires orientation=row` | [DML 参考](sql/dml.md)第 6 节、第 7 节 |
| `REPLACE INTO ... SELECT` | `REPLACE INTO ... SELECT is unsupported in this slice` | [DML 参考](sql/dml.md)第 6 节 |
| `UPDATE` / `DELETE` 的 `WHERE` 不是完整主键谓词，或没有 `WHERE` | `UPDATE/DELETE requires a complete primary-key equality or IN predicate`、`UPDATE requires a WHERE primary-key predicate` | [DML 参考](sql/dml.md)第 7 节 |
| `UPDATE` 的 `SET` 写非字面量表达式（如列引用或算术表达式）；小数字面量已支持（#280） | `UPDATE SET currently supports literals only` | [DML 参考](sql/dml.md)第 7 节、第 7.1 节 |
| `UPDATE` 修改主键列；部分列 `UPDATE`（状态「待决定」，W-5）；`UPDATE ... IN` 多于一个键 | `UPDATE SET on primary-key column 'id' is unsupported`、`UPDATE must assign column 'amount'; ...`、`UPDATE by primary key currently supports a single equality key` | [DML 参考](sql/dml.md)第 7.1 节 |
| `EXPLAIN INSERT` 及 `EXPLAIN` / `DESC` / `DESCRIBE` 后接 DDL（不执行，#291） | `EXPLAIN supports SELECT in M2`、`nested Ferrolap DDL is unsupported in M2` | [DML 参考](sql/dml.md)第 8.3 节、[EXPLAIN 参考](sql/explain.md)第 4 节 |
| `CREATE ROUTINE LOAD` 设置非明文 `property.security.protocol`，或任意 `property.sasl.*` / `property.ssl.*`（默认构建与 `kafka` 构建都会先做这项校验，#288） | `Kafka TLS / SASL is not enabled in this build: property.security.protocol = '...' is unsupported (only 'plaintext' is supported)`、`Kafka TLS / SASL is not enabled in this build: property '...' is unsupported` | [DDL 参考](sql/ddl.md)第 12 节 |
| `CREATE ROUTINE LOAD` 使用 `secret` 属性（Routine Load 的 Kafka 凭据尚未接入 Secret） | `Routine Load 'secret' property is not available yet: Secret management (S1-L6) is not enabled in this build` | [DDL 参考](sql/ddl.md)第 12 节 |
| 默认构建（未启用 `ferrolap-load/kafka`）执行通过上述校验的 `CREATE ROUTINE LOAD` | ``Kafka Routine Load consumer is not enabled in the default build; rebuild with `--features ferrolap-load/kafka` `` | [DDL 参考](sql/ddl.md)第 12 节 |
| `SET TRANSACTION READ ONLY` | — | [DML 参考](sql/dml.md)第 9 节 |
| 向外部表 `INSERT`；对外部表执行 `SHOW CREATE TABLE`；对元数据表使用时间旅行 | `INSERT INTO an external catalog table is unsupported in M9`、`SHOW CREATE TABLE for an external table is unsupported` | [DDL 参考](sql/ddl.md)第 9 节 |
| 结果集中 `DATE` 年份超出 `1000`–`9999`；`CAST(... AS DATETIME)` | `DATE year 999 is outside the MySQL DATE range 1000-01-01 through 9999-12-31`、`This feature is not implemented: Unsupported SQL type DATETIME` | [类型参考](sql/types.md)第 1 节、第 8 节 |
| 经 MySQL 文本协议，`now()` 或纯时间的 `str_to_date` 作为结果列 | `result column type Time64(µs) has no MySQL text encoding in phase 0` | [MySQL 兼容函数](sql/functions.md) |
| `COM_STMT_PREPARE` 用于 `SELECT` 以外的语句 | — | [兼容性与已知限制](compatibility.md)第 4 节、[连接 Ferrolap](../user-guide/connect.md#服务端预处理语句) |
| `KILL MUTATION` | — | [兼容性差异清单](compatibility-differences.md) |
| `SET GLOBAL`、`SET LOCAL`、不支持的 `SET NAMES` 形式、`SET datafusion.*` | `SET GLOBAL is unsupported in M2`、`SET supports session variable assignments and SET NAMES utf8mb4 in M2`、`SET of DataFusion configuration variables (datafusion.*) is unsupported` | [会话变量与 SET 参考](sql/variables.md)第 4.3 节 |
| `SHOW VARIABLES WHERE ...` | `SHOW VARIABLES supports only a LIKE filter in M2` | [会话变量与 SET 参考](sql/variables.md)第 3.2 节 |

### 1317 / 70100：查询被中断

| 情形 | 典型消息 | 出处 |
| --- | --- | --- |
| 正在执行的语句被 `KILL QUERY` 或 `KILL` 中断，之后该连接可以继续执行语句 | `Query execution was interrupted` | [DML 参考](sql/dml.md)第 1 节、第 10 节、[兼容性差异清单](compatibility-differences.md) |

### 3024 / HY000：语句执行超时

`map_error_kind` 把语句执行超时映射为 3024 / HY000。参考文档和用户指南目前没有列出这个错误码；排障说明见[故障排查](../ops/troubleshooting.md)。

## 相关参考

- [参考索引](README.md)
- [DDL 参考](sql/ddl.md)
- [DML 参考](sql/dml.md)
- [类型参考](sql/types.md)
- [会话变量与 SET 参考](sql/variables.md)
- [HTTP API 参考](api/http.md)
