---
title: 类型参考
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 类型参考

> 本文描述的能力状态为「main 上已合入，尚未发布」。只描述 main 上的代码中确实存在的行为。

本文列出 main 上列类型的支持项与不支持项、取值范围与别名、排序键限制、写入时的转换行为，以及出错时经 MySQL 协议返回的错误码。错误码写成「错误码 / SQLSTATE」。

建表语法见 [DDL 参考](./ddl.md)。写入与类型转换见 [DML 参考](./dml.md)。排序键与明细模型见[建表与表模型](../../user-guide/tables.md)。

## 1. 错误码

| 错误码 / SQLSTATE | 含义 | 常见情形 |
| --- | --- | --- |
| 1064 / 42000 | 语法错误 | 类型写法无法解析，例如 `MAP<...>`、`STRUCT<...>`、`INT ARRAY` |
| 1210 / HY000 | 参数不合法 | 不支持或非法的列类型、排序键类型不允许、`DECIMAL` 精度/标度不合法、`VARCHAR` 未写长度 |
| 1105 / HY000 | 内部错误 | 写入或 `CAST` 时值无法转换到目标类型（消息中常含 `Cast error`） |
| 1235 / 42000 | 不支持 | 结果集编码时 `DATE` 年份超出 `1000`–`9999`；`CAST(... AS DATETIME)` 等尚未实现的类型转换 |

## 2. 支持的类型一览

| 类型 | 别名 | 说明 | MySQL 协议上报（文本结果集） |
| --- | --- | --- | --- |
| `BOOLEAN` | `BOOL` | 文本结果为 `1` / `0` | `TINY`（len=1） |
| `TINYINT` | — | 有符号 8 位整数 | `TINY` |
| `SMALLINT` | — | 有符号 16 位整数 | `SHORT` |
| `INT` | `INTEGER` | 有符号 32 位整数 | `LONG` |
| `BIGINT` | — | 有符号 64 位整数 | `LONGLONG` |
| `FLOAT` | `REAL` | 单精度浮点 | `FLOAT` |
| `DOUBLE` | `DOUBLE PRECISION` | 双精度浮点 | `DOUBLE` |
| `DECIMAL(p, s)` | `NUMERIC` | `p` 为 1 到 38；见第 5 节 | `NEWDECIMAL` |
| `DATE` | — | 合法编码年份 `1000`–`9999`；见第 8 节 | `DATE` |
| `DATETIME` | — | 微秒精度；`DATETIME(0)`…`DATETIME(6)` 均可建表，元数据都显示为 `DATETIME` | `DATETIME` |
| `CHAR(n)` | `CHARACTER` | `n` ≥ 1；省略 `n` 时为 `CHAR(1)` | `VAR_STRING`（charset 45） |
| `VARCHAR(n)` | `CHARACTER VARYING`、`CHAR VARYING` | 必须写出 `n`，且 `n` ≥ 1 | `VAR_STRING`（charset 45） |
| `STRING` | `TEXT` | 变长文本，无长度上限参数 | `VAR_STRING`（charset 45） |
| `VARBINARY` | — | 可写 `VARBINARY` 或 `VARBINARY(n)`；长度参数被忽略，`DESC` 均显示 `VARBINARY` | `BLOB`（charset 63） |
| `JSON` | — | 按字符串存储，不校验 JSON 语法 | `JSON` |

`DESC` / `SHOW CREATE TABLE` 还原为上表中的规范类型名（例如 `BOOL` 显示为 `BOOLEAN`，`TEXT` 显示为 `STRING`，`NUMERIC(12,4)` 显示为 `DECIMAL(12,4)`）。

显示宽度（如 `TINYINT(1)`、`INT(11)`）可以写在建表语句中，但不影响存储类型：`DESC` 仍显示 `TINYINT`、`INT`。

## 3. 整数

| 类型 | 范围（实测可写入） |
| --- | --- |
| `TINYINT` | `-128` … `127` |
| `SMALLINT` | `-32768` … `32767` |
| `INT` | `-2147483648` … `2147483647` |
| `BIGINT` | `-9223372036854775808` … `9223372036854775807` |

超出范围时 `INSERT` 失败，返回 1105 / HY000，消息中含 `Cast error`，例如向 `TINYINT` 写入 `128`：

```text
ERROR 1105 (HY000): ... Cast error: Can't cast value 128 to type Int8
```

无符号整数列不支持，见第 10 节。

## 4. 浮点

`FLOAT` / `DOUBLE`（及别名 `REAL` / `DOUBLE PRECISION`）可以建表并读写。

- 文本结果使用最短十进制表示。
- 字符串 `'NaN'`、`'Infinity'` 可以写入；读出时分别为 `NaN`、`inf`。
- 不能用作排序键，见第 11 节。

## 5. DECIMAL

```text
DECIMAL
DECIMAL(p)
DECIMAL(p, s)
NUMERIC ...   -- 与 DECIMAL 相同
```

- 省略参数时等价于 `DECIMAL(10, 0)`。
- 只写 `p` 时标度为 0。
- `p` 必须在 1 到 38；`s` 必须在 0 到 `p`。否则建表返回 1210 / HY000，消息形如 `column 'x' has unsupported or invalid type DECIMAL(39,0)`。

写入时按列的标度四舍五入。向 `DECIMAL(18, 2)` 写入 `1.239` 得到 `1.24`，写入 `1.005` 得到 `1.00`。读出时按标度补零，例如 `0` 读出为 `0.00`。

超出精度时 `INSERT` 失败，返回 1105 / HY000。例如向 `DECIMAL(18, 2)` 写入 `9999999999999999.999` 时，四舍五入后超出上限。

只有 `DECIMAL(38, s)` 可以用作明细表的排序键；`p < 38` 时不能。`PRIMARY KEY` 中即使 `p = 38` 也不允许 `DECIMAL`，见第 11 节。

## 6. BOOLEAN

`BOOLEAN` / `BOOL` 可以建表并读写。

- 文本协议结果为 `1` 或 `0`（不是 `true` / `false` 字符串）。
- 写入 `true` / `false`、`1` / `0`，以及非零整数、`'true'`、`'yes'` 等可转换值时，读出为 `1` 或 `0`。
- 可以用作排序键。

```sql
CREATE TABLE flags (ok BOOLEAN, note VARCHAR(32)) DUPLICATE KEY (ok);
INSERT INTO flags VALUES (true, 'a'), (0, 'b'), ('yes', 'c');
SELECT ok FROM flags;   -- 0 / 1 / 1
```

## 7. 字符串

| 类型 | 长度规则 | 超长写入 | 其它 |
| --- | --- | --- | --- |
| `CHAR(n)` | `n` ≥ 1；省略 `n` 时为 1；`CHAR(0)` 返回 1210 | 不截断，按原样写入并读出 | 不补尾随空格 |
| `VARCHAR(n)` | 必须写 `n` 且 `n` ≥ 1；`VARCHAR` 或 `VARCHAR(0)` 返回 1210 | 不截断，按原样写入并读出 | — |
| `STRING` / `TEXT` | 无长度参数 | — | `SHOW CREATE TABLE` 显示为 `STRING`；`TEXT` 作为排序键时报错类型名仍为 `TEXT` |

`CHAR` / `VARCHAR` / `STRING` 在协议上均按 `VAR_STRING`（charset 45）上报。`STRING` 可以存中文等 UTF-8 文本。

`STRING`（含 `TEXT`）不能用作排序键；`CHAR` / `VARCHAR` 可以。

## 8. DATE 与 DATETIME

### DATE

- 合法结果编码的年份范围是 `1000-01-01` 到 `9999-12-31`（含）。
- 非法日历日期（如 `2023-02-29`、`2024-13-01`）在 `INSERT` 时失败，返回 1105 / HY000。
- 年份小于 1000 的日期（如 `'0999-12-31'`）**可以写入**，但在结果集编码时失败，返回 1235 / 42000，消息为 `DATE year 999 is outside the MySQL DATE range 1000-01-01 through 9999-12-31`。同一结果集中只要有一行超出该范围，整条查询失败。
- 可以用作排序键。

```sql
CREATE TABLE days (id BIGINT, d DATE) DUPLICATE KEY (id);
INSERT INTO days VALUES (1, '1000-01-01'), (2, '9999-12-31');
SELECT d FROM days ORDER BY id;   -- 成功
INSERT INTO days VALUES (3, '0999-01-01');
SELECT d FROM days WHERE id = 3;  -- 1235
```

### DATETIME

- 建表可写 `DATETIME`、`DATETIME(0)` … `DATETIME(6)`；`DATETIME(7)` 返回 1210 / HY000。元数据均显示为 `DATETIME`。
- 存储微秒。文本协议中，微秒为 0 时不追加小数部分；非 0 时追加 6 位，例如 `2024-01-02 03:04:05.123456`。
- `CAST(... AS DATETIME)` 返回 1235 / 42000，消息为 `This feature is not implemented: Unsupported SQL type DATETIME`。向 `DATETIME` 列写入通常使用字符串字面量。
- 可以用作排序键。

## 9. JSON 与 VARBINARY

### JSON

按 UTF-8 字符串存储，**不校验**是否为合法 JSON。任意字符串均可写入并原样读出。不能用作排序键。

### VARBINARY

变长二进制。`VARBINARY` 与 `VARBINARY(n)`（含 `n = 0`）均可建表，`DESC` 都显示 `VARBINARY`。可用十六进制字面量（如 `X'68656c6c6f'`）或字符串写入。不能用作排序键。

## 10. 不支持的类型

下列类型在建表时失败。多数返回 1210 / HY000，消息形如 `column 'a' has unsupported or invalid type ...`；部分写法在解析阶段失败，返回 1064 / 42000。

| 类型或写法 | 实测错误码 | 消息要点 |
| --- | --- | --- |
| `LARGEINT` | 1210 / HY000 | `unsupported or invalid type LARGEINT` |
| `TINYINT UNSIGNED`、`SMALLINT UNSIGNED`、`INT UNSIGNED`、`INTEGER UNSIGNED`、`BIGINT UNSIGNED` | 1210 / HY000 | `unsupported or invalid type ... UNSIGNED` |
| `DECIMAL256` | 1210 / HY000 | `unsupported or invalid type DECIMAL256` |
| `ARRAY<INT>` | 1210 / HY000 | `unsupported or invalid type ARRAY<INT>` |
| `INT ARRAY`、`ARRAY`、`MAP<...>`、`STRUCT<...>` | 1064 / 42000 | 解析错误 |
| `MEDIUMINT`、`TIMESTAMP`、`TIME`、`YEAR`、`BIT`、`BINARY(n)`、`BLOB`、`UUID`、`HLL`、`BITMAP` | 1210 / HY000 | `unsupported or invalid type ...` |

大整数列的替代写法：**建议**使用 `BIGINT` 或 `DECIMAL(38, s)`，**待确认**。

```sql
CREATE TABLE t (a LARGEINT);                 -- 1210
CREATE TABLE t (a INT UNSIGNED);            -- 1210
CREATE TABLE t (a ARRAY<INT>);              -- 1210
CREATE TABLE t (a MAP<INT, INT>);           -- 1064
```

## 11. 排序键与类型

明细表的排序键由 `DUPLICATE KEY` 指定，或按默认规则取前 `min(3, 列数)` 列。默认规则**不会跳过**非法类型。规则详见[建表与表模型](../../user-guide/tables.md)和 [DDL 参考](./ddl.md)。

| 类型 | 能否用作 `DUPLICATE KEY` |
| --- | --- |
| `BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`DATE`、`DATETIME`、`CHAR`、`VARCHAR` | 可以 |
| `DECIMAL(p, s)` | 仅当 `p = 38` |
| `FLOAT`、`DOUBLE`、`JSON`、`STRING`（含 `TEXT`）、`VARBINARY` | 不可以 |

不允许时返回 1210 / HY000，消息形如 `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`。

`PRIMARY KEY` 中 `DECIMAL` 即使 `p = 38` 也不允许；主键列还必须 `NOT NULL`。主键 / 唯一键的行存表可以写入和查询，状态为「main 上已合入，尚未发布」（#198、#200），见 [DDL 参考](./ddl.md)第 3.3 节。

```sql
-- 默认排序键含 amount，DECIMAL(18,2) 不允许 → 1210
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- 显式指定排序键后可以建表
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);

-- 非法类型在第 4 列及之后时，默认规则只看前 3 列，可以建表
CREATE TABLE t (a INT, b INT, c INT, d FLOAT);
```

## 12. NULL、转换与 CAST

- 列默认可空。`NOT NULL` 列在 `INSERT` 时必须有值，否则返回 1210 / HY000。
- `INSERT` 时值类型与列类型不一致会尝试转换；失败返回 1105 / HY000（见 [DML 参考](./dml.md)）。
- 常用 `CAST` 示例（本地实测）：

| 表达式 | 结果 |
| --- | --- |
| `CAST(1 AS BOOLEAN)` | `1` |
| `CAST(0 AS BOOLEAN)` | `0` |
| `CAST(1.9 AS INT)` | `1` |
| `CAST(1.239 AS DECIMAL(18,2))` | `1.24` |
| `CAST('2024-01-02' AS DATE)` | `2024-01-02` |
| `CAST(1 AS VARCHAR)` / `CAST(1 AS STRING)` | `1` |
| `CAST('1.5' AS DOUBLE)` | `1.5` |
| `CAST('abc' AS INT)` | 1105 / HY000 |
| `CAST('...' AS DATETIME)` | 1235 / 42000 |

## 相关参考

- [DDL 参考](./ddl.md)
- [DML 参考](./dml.md)
- [建表与表模型](../../user-guide/tables.md)
- [兼容性与已知限制](../compatibility.md)
- [兼容性差异清单](../compatibility-differences.md)
- [术语表](../../glossary.md)
