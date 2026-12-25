---
title: 会话变量与 SET 参考
lang: zh
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 会话变量与 SET 参考

English: [Session Variables and SET Reference](variables.en.md)

本文说明 Ferrolap 登记的系统变量，以及 `SET`、`SELECT @@...` 和 `SHOW VARIABLES` 的行为。内容以 `crates/ferrolap-query/src/variables.rs` 和 `crates/ferrolap-session/src/variables.rs` 为准。系统变量与 `SET` 的状态为「main 上已合入，尚未发布」。

## 1. 概览

- 系统变量按会话保存。`SET` 只修改当前会话的值，不影响其它会话，也不改变默认值。
- 没有「可修改的全局值」：`SET GLOBAL` 不支持，`@@global.变量名` 和 `SHOW GLOBAL VARIABLES` 始终返回默认值。
- 变量名大小写不敏感。
- 多数变量只保存和返回值，不改变语句的执行行为。例如 `SET transaction_read_only = ON` 不会启用只读事务，`SET sql_mode = ''` 不会改变 SQL 语义。

## 2. 系统变量一览

下表共 26 个变量。「可 SET」表示可以用 `SET` 修改当前会话的值；「只读」表示 `SET` 会报错。

| 变量 | 类型 | 默认值 | 可 SET | 说明 |
| --- | --- | --- | --- | --- |
| `auto_increment_increment` | 整数 | `1` | 是 | 只保存和返回 |
| `autocommit` | 开关 | `ON`（`SELECT @@autocommit` 返回 1） | 是 | 只保存和返回；每条语句仍独立提交，见 [DML 参考](dml.md)第 9 节 |
| `character_set_client` | 字符串 | `utf8mb4` | 是 | 不接受 NULL；`SET NAMES utf8mb4` 会把它设为 `utf8mb4` |
| `character_set_connection` | 字符串 | `utf8mb4` | 是 | 不接受 NULL；`SET NAMES utf8mb4` 会把它设为 `utf8mb4` |
| `character_set_database` | 字符串 | `utf8mb4` | 是 | 只保存和返回 |
| `character_set_filesystem` | 字符串 | `binary` | 是 | 只保存和返回 |
| `character_set_results` | 字符串 | `utf8mb4` | 是 | 唯一接受 `NULL` 的字符串变量，`SET character_set_results = NULL` 后读到 NULL；`SET NAMES utf8mb4` 会把它设为 `utf8mb4` |
| `character_set_server` | 字符串 | `utf8mb4` | 是 | 只保存和返回 |
| `character_set_system` | 字符串 | `utf8mb3` | 只读 | |
| `collation_connection` | 字符串 | `utf8mb4_general_ci` | 是 | `SET NAMES utf8mb4` 会把它设为 `utf8mb4_general_ci` |
| `collation_database` | 字符串 | `utf8mb4_general_ci` | 是 | 只保存和返回 |
| `collation_server` | 字符串 | `utf8mb4_general_ci` | 是 | 只保存和返回 |
| `init_connect` | 字符串 | 空字符串 | 是 | 只保存和返回，不会在连接时执行 |
| `interactive_timeout` | 整数 | `28800` | 是 | 只保存和返回 |
| `license` | 字符串 | `Apache-2.0` | 只读 | |
| `lower_case_table_names` | 整数 | `0` | 只读 | |
| `max_allowed_packet` | 整数 | `67108864` | 是 | 只保存和返回。经 MySQL 协议，精确匹配的 `SELECT @@max_allowed_packet` 由协议层直接返回 67108864，不受会话中 `SET` 的影响；`SELECT @@session.max_allowed_packet` 和 `SHOW VARIABLES` 返回会话中的值。见[连接 Ferrolap](../../user-guide/connect.md#已知差异) |
| `net_write_timeout` | 整数 | `60` | 是 | 只保存和返回 |
| `performance_schema` | 开关 | `ON` | 只读 | |
| `sql_mode` | 字符串 | `ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION` | 是 | 只保存和返回，不校验取值 |
| `system_time_zone` | 字符串 | `UTC` | 只读 | |
| `time_zone` | 字符串 | `SYSTEM` | 是 | 只保存和返回，不校验取值 |
| `transaction_isolation` | 字符串 | `REPEATABLE-READ` | 是 | 只保存和返回，不校验取值 |
| `transaction_read_only` | 开关 | `OFF`（`SELECT` 返回 0） | 是 | 只保存和返回，不会启用只读事务 |
| `version_comment` | 字符串 | `Ferrolap` | 只读 | |
| `wait_timeout` | 整数 | `28800` | 是 | 只保存和返回 |

`SHOW VARIABLES` 把开关变量显示为 `ON` 或 `OFF`；`SELECT @@变量名` 对开关变量和整数变量返回整数 0 或 1 等整数值。

## 3. 读取变量

### 3.1 SELECT @@

```sql
SELECT @@autocommit;
SELECT @@session.autocommit;
SELECT @@global.autocommit;
SELECT @@SESSION.wait_timeout, @@GLOBAL.wait_timeout;
```

- `@@变量名` 和 `@@session.变量名` 返回当前会话的值；`@@global.变量名` 返回默认值。作用域前缀大小写不敏感。
- 变量不存在时，`SELECT @@missing` 返回 1210 / HY000，消息为 `Error during planning: variable ["@@missing"] has no type information`。
- 作用域前缀无法识别时，`SELECT @@invalid.autocommit` 返回 1105 / HY000，消息为 `Execution error: variable ["@@invalid", "autocommit"] has no type information`。
- 用户变量（如 `SELECT @a`）不支持，返回 1210 / HY000，消息为 `Error during planning: variable ["@a"] has no type information`。

### 3.2 SHOW VARIABLES

```sql
SHOW VARIABLES;
SHOW SESSION VARIABLES;
SHOW GLOBAL VARIABLES;
SHOW VARIABLES LIKE 'character_set_s%';
```

- 返回 `Variable_name`、`Value` 两列，按变量名排序，共 26 行。
- `SHOW VARIABLES` 和 `SHOW SESSION VARIABLES` 返回当前会话的值；`SHOW GLOBAL VARIABLES` 返回默认值。
- 只支持 `LIKE` 过滤，`LIKE` 按不区分大小写的方式匹配。`SHOW VARIABLES WHERE ...` 返回 1235 / 42000，消息为 `SHOW VARIABLES supports only a LIKE filter in M2`。

## 4. SET

### 4.1 语法

```text
SET [SESSION] [@@session.]变量名 = 值;
SET NAMES utf8mb4;
```

- 不写作用域、写 `SESSION`、写 `@@变量名` 或 `@@session.变量名`，都是修改当前会话。也可以用 `TO` 代替 `=`。
- 一条 `SET` 只能给一个变量赋值。`SET autocommit = 1, sql_mode = ''` 返回 1210 / HY000，消息为 `expected one system variable value`。
- `SET NAMES utf8mb4` 把 `character_set_client`、`character_set_connection`、`character_set_results` 设为 `utf8mb4`，把 `collation_connection` 设为 `utf8mb4_general_ci`。字符集名大小写不敏感。

### 4.2 取值

| 变量类型 | 接受的值 | 不接受时 |
| --- | --- | --- |
| 字符串 | 带引号的字符串、数字、标识符（如 `DEFAULT`） | 写 `NULL` 时返回 1210 / HY000，消息为 `invalid value for system variable '变量名'`；`character_set_results` 例外，可以写 `NULL` |
| 整数 | 能解析为 64 位整数的数字或字符串 | 返回 1210 / HY000，消息为 `invalid value for system variable '变量名'`；`NULL` 同样报这个错 |
| 开关 | `1`、`ON`、`TRUE`、`0`、`OFF`、`FALSE`（不区分大小写） | 其它值（如 `2`、`'yes'`）返回 1210 / HY000，消息为 `invalid value for system variable '变量名'` |

值必须是字面量。`SET autocommit = 1 + 1` 这类表达式返回 1210 / HY000，消息为 `expected a system variable literal`。字符串变量不校验取值，例如 `SET sql_mode = ''`、`SET time_zone = '+08:00'` 都会成功。

### 4.3 错误与警告

| 语句 | 结果 | 错误码 / SQLSTATE | 消息 |
| --- | --- | --- | --- |
| `SET 未知变量 = 值`、`SET @@未知变量 = 值`、`SET @@session.未知变量 = 值` | 成功，OK 包的 warning 数为 1 | 警告 1193 | `SHOW WARNINGS` 返回一行 `Warning`、`1193`、`Unknown system variable '未知变量'` |
| `SET @a = 1`（用户变量） | 成功，warning 数为 1 | 警告 1193 | `Unknown system variable '@a'` |
| `SET 只读变量 = 值` | 失败 | 1210 / HY000 | `system variable 'lower_case_table_names' is read-only` |
| 取值类型不符或取值非法 | 失败 | 1210 / HY000 | `invalid value for system variable '变量名'` |
| 值是表达式 | 失败 | 1210 / HY000 | `expected a system variable literal` |
| 一条 `SET` 赋多个值 | 失败 | 1210 / HY000 | `expected one system variable value` |
| `SET @@global.变量名 = 值` | 失败 | 1235 / 42000 | `SET GLOBAL is unsupported in M2` |
| `SET GLOBAL 变量名 = 值`、`SET LOCAL 变量名 = 值` | 失败 | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET NAMES` 其它字符集、`SET NAMES DEFAULT`、`SET NAMES utf8mb4 COLLATE ...` | 失败 | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET TRANSACTION ...` | 失败 | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET datafusion.* = 值` | 失败 | 1235 / 42000 | `SET of DataFusion configuration variables (datafusion.*) is unsupported` |
| `SET CHARACTER SET ...` | 失败 | 1064 / 42000 | `sql parser error: Expected: equals sign or TO, found: SET ...` |

未知变量的 `SET` 不检查右侧的值，例如 `SET SESSION unknown_setting = 1 + 2` 也成功并给出警告。`SET datafusion = 1` 按未知变量处理，成功并给出警告。

### 4.4 SHOW WARNINGS

- 未知变量的 `SET` 产生的警告写入会话诊断区，可以用 `SHOW WARNINGS` 读取，返回 `Level`、`Code`、`Message` 三列。
- `SHOW WARNINGS` 本身不清空诊断区。之后另一条成功解析并交给会话执行的语句（无论成功还是失败，`SHOW WARNINGS` 除外）会先清空诊断区，再记录该语句自己的警告。解析失败（1064）或一次请求含多条语句而被拒绝（1235）时，诊断区不会被清空。
- 失败的 `SET`（如 `SET datafusion.execution.batch_size = 1`）不写入 `SHOW WARNINGS`。
- 详见[连接 Ferrolap](../../user-guide/connect.md#已知差异)。

## 相关参考

- [DDL 参考](ddl.md)
- [DML 参考](dml.md)
- [错误码汇总](../error-codes.md)
- [兼容性与已知限制](../compatibility.md)
- [连接 Ferrolap](../../user-guide/connect.md)
