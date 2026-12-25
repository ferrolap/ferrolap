---
title: DML 参考
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# DML 参考

> 本文描述的能力状态为「main 上已合入，尚未发布」，另有说明的除外。只描述 main 上的代码中确实存在的行为。

本文列出 main 上支持和不支持的数据操作语句（DML），以及事务语句和 `KILL`，并给出出错时经 MySQL 协议返回的错误码。错误码写成「错误码 / SQLSTATE」。

可以写入**明细模型（Duplicate）且列存（`orientation=column`）**的表，以及**主键 / 唯一键的行存表**（`PRIMARY KEY` 或 `UNIQUE KEY`，`orientation=row`）。主键 / 唯一键的行存表还支持按主键的 `UPDATE`、`DELETE` 和 `REPLACE INTO`，见第 6、7 节。`INSERT OVERWRITE` 不支持。

本文示例使用下面的库和表：

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

建表和 `DUPLICATE KEY` 的规则见 [DDL 参考](./ddl.md)和[建表与表模型](../../user-guide/tables.md)。

## 1. 错误码

| 错误码 / SQLSTATE | 含义 | 常见情形 |
| --- | --- | --- |
| 1064 / 42000 | 语法错误 | 语句无法解析，例如 `INSERT IGNORE`、`INSERT INTO t SET ...`、`LOAD DATA LOCAL INFILE` |
| 1210 / HY000 | 参数不合法 | 值的个数与列数不一致、重复指定同一列、`NOT NULL` 列没有值、部分不支持的 `INSERT` 子句、`FILES()` 路径或参数问题 |
| 1049 / 42000 | 库不存在，或没有选择库 | 没有选择库时向未写库名的表写入；写入时指定的库不存在 |
| 1146 / 42S02 | 表不存在 | 目标表不存在；目标是视图 |
| 1054 / 42S22 | 列不存在 | 列清单中的列不存在 |
| 1105 / HY000 | 内部错误 | 值无法转换为列的类型 |
| 1235 / 42000 | 不支持 | `INSERT OVERWRITE`、不满足条件的 `UPDATE` / `DELETE` / `REPLACE INTO`、写入不支持的表模型等 |
| 1062 / 23000 | 主键或唯一键重复 | 向主键 / 唯一键的行存表 `INSERT` 已存在的键 |
| 1094 / HY000 | 连接不存在 | `KILL` 指定的连接不存在 |
| 1317 / 70100 | 查询被中断 | 正在执行的语句被 `KILL QUERY` 或 `KILL` 中断 |

没有选择库时，向未写库名的表执行 `INSERT` 返回 1049 / 42000，消息为 `no database selected`。

## 2. INSERT ... VALUES

```text
INSERT [INTO] [库名.]表名 [(列名 [, ...])] VALUES (值 [, ...]) [, (值 [, ...]) ...]
```

- 一条 `INSERT` 语句作为一个整体提交。语句成功后，写入的行对之后的查询可见；语句失败时不写入任何行。
- 成功时返回写入的行数。
- 省略列清单时，每一行的值必须按列定义顺序给出全部列。
- 写了列清单时，列名不区分大小写，顺序可以与列定义不同。没有列出的可空列写入 NULL。
- 明细表的 `DUPLICATE KEY` 是排序键，不是唯一约束，可以写入重复的键值。
- 表名区分大小写。

```sql
INSERT INTO orders VALUES (1001, 'widget', 12.50), (1002, 'gadget', 3.00), (1003, 'widget', 7.25);
INSERT INTO orders (name, id) VALUES ('gizmo', 1004);
INSERT INTO demo.orders VALUES (2001, 'q', 1);
INSERT INTO orders (ID, NAME) VALUES (4006, 'case');
```

第二条语句没有列出 `amount`，该行的 `amount` 为 NULL。

### 2.1 列与值

| 情形 | 错误码 | 消息 |
| --- | --- | --- |
| 值的个数与列数（或列清单的列数）不一致 | 1210 / HY000 | `Error during planning: Inconsistent data length across values list: got 2 values in row 0 but expected 3` |
| 列清单中的列不存在 | 1054 / 42S22 | `INSERT column 'nope' not found` |
| 列清单中同一列出现多次（大小写不敏感） | 1210 / HY000 | `duplicate INSERT column 'id'` |
| 列清单使用限定列名，如 `(t3.id)` | 1210 / HY000 | `expected an unqualified INSERT column name` |
| `NOT NULL` 列没有列出，或写入 NULL | 1210 / HY000 | `INSERT requires a value for NOT NULL column 'id'` |
| 目标表不存在 | 1146 / 42S02 | `table 'demo.nope' not found` |
| 目标是视图 | 1146 / 42S02 | `table 'demo.v1' not found` |
| 指定的库不存在 | 1049 / 42000 | `database 'missing' not found` |

```sql
INSERT INTO orders VALUES (1005, 'x');                  -- 1210
INSERT INTO orders (id, nope) VALUES (1, 2);            -- 1054
INSERT INTO orders (id, id) VALUES (1, 2);              -- 1210
INSERT INTO nope VALUES (1);                           -- 1146
```

多行 `VALUES` 中只要有一行出错（例如某一行的 `NOT NULL` 列为 NULL，或某一行的值无法转换），整条语句失败，之前各行也不写入。

### 2.2 类型转换

值的类型与列类型不一致时，会尝试转换。可以转换时写入转换后的值；不能转换时语句失败，返回 1105 / HY000。

```sql
INSERT INTO orders VALUES ('abc', 'x', 1.0);   -- 1105
INSERT INTO orders VALUES (1006, 'y', 'zzz');  -- 1105
```

消息中包含 `Cast error`，例如 `Cannot cast string 'abc' to value of Int64 type`。整数超出范围、日期不合法时同样返回 1105 / HY000。

实测到的转换行为：

- 小数位数超过列定义的 `DECIMAL` 按四舍五入写入，例如向 `DECIMAL(18, 2)` 写入 `1.239` 得到 `1.24`，写入 `1.005` 得到 `1.00`。
- 字符串长度超过 `VARCHAR(n)` 的 `n` 时不报错，按原样写入并原样读出。

## 3. INSERT ... SELECT

```text
INSERT [INTO] [库名.]表名 [(列名 [, ...])] 查询
```

查询可以是 `SELECT`、`UNION` 或带 `WITH` 的查询。查询结果的列按顺序对应目标列或列清单。查询结果为空时语句成功，写入 0 行。源表可以是目标表本身。

```sql
INSERT INTO orders SELECT * FROM orders WHERE name = 'widget';
INSERT INTO orders (id, name, amount) SELECT 7002, name, amount FROM orders WHERE id = 1001;
INSERT INTO orders (id) SELECT id + 100 FROM orders;
INSERT INTO orders WITH cte AS (SELECT 4007 AS id) SELECT id, 'cte', 1 FROM cte;
INSERT INTO orders SELECT * FROM orders;
```

- 查询结果的列数与目标列数不一致时返回 1210 / HY000，消息为 `Error during planning: Column count doesn't match insert query!`。
- 查询结果无法转换为目标列类型时返回 1105 / HY000。
- 查询结果中 `NOT NULL` 列为 NULL 时返回 1210 / HY000，整条语句不写入。

## 4. 从文件导入：INSERT ... SELECT ... FROM FILES()

```sql
INSERT INTO orders SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.csv', 'format'='csv');
```

- `FILES()` 只读取本地文件，格式为 `csv`、`parquet`、`json` 或 `ndjson`（不区分大小写）。`jsonl` 不支持。文件所在目录必须写入配置项 `storage.files_allowed_dirs`。该列表默认为空，为空时 `FILES()` 被拒绝。
- `format='csv'` 时默认分隔符是制表符，第一行是数据。
- CSV 的结果列名为 `column_1`、`column_2` 等。
- `format='json'` 读取一个 JSON 对象或 JSON 对象数组；`format='ndjson'` 每行读取一个 JSON 对象。结果列名是 JSON 对象的键，按首次出现的顺序排列；某一行缺少的键读出为 NULL。JSON / NDJSON 的状态为「main 上已合入，尚未发布」（#233）。
- CSV 可以另写 `skip_header`、`enclose` 和 `escape`（状态为「main 上已合入，尚未发布」，#246）：
  - `skip_header` 跳过文件开头的若干行，必须是非负整数，默认为 0。
  - `enclose` 指定字段包围符，`escape` 指定转义符。两者都必须恰好是一个字节，支持 `\t`、`\n`、`\r`、`\\`、`\xNN` 转义。
  - 这三个参数一个都不写时，按原有的默认 CSV 读取方式处理，默认以双引号作为引号字符。写了其中任意一个（包括 `skip_header='0'`）时，改按 CSV 方言解析；此时未指定 `enclose` 时，双引号是普通字符。
  - `enclose` 与字段分隔符相同时返回 1210 / HY000，消息为 `FILES() enclose must differ from column_separator`。
  - `skip_header`、`enclose`、`escape` 和 `column_separator` 只能用于 `format='csv'`，用于其它格式时返回 1235 / 42000。

```sql
INSERT INTO orders SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.csv', 'format'='csv', 'skip_header'='1', 'enclose'='"');
SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.ndjson', 'format'='ndjson');
```

把 `/tmp/ferrolap-dml` 写入 `storage.files_allowed_dirs` 后，上面的 `INSERT` 成功，写入 2 行；第二条 `SELECT` 只读取文件，不写入。

| 情形 | 错误码 | 消息 |
| --- | --- | --- |
| `storage.files_allowed_dirs` 为空 | 1235 / 42000 | `FILES() is disabled because storage.files_allowed_dirs is empty` |
| 路径在白名单之外 | 1210 / HY000 | `FILES() path is outside storage.files_allowed_dirs` |
| 文件不存在 | 1210 / HY000 | `FILES() path not found` |
| 文件无法读取 | 1210 / HY000 | `FILES() cannot read the file` |
| 缺少 `path` 或 `format` | 1210 / HY000 | `FILES() requires path and format` |
| `column_separator` 不是一个字节 | 1210 / HY000 | `FILES() column_separator must be exactly one byte` |
| URL 或对象存储路径 | 1235 / 42000 | `FILES() does not support URL schemes` |
| 通配符 | 1235 / 42000 | `FILES() does not support glob patterns` |
| 不支持的格式，如 `format='jsonl'` | 1235 / 42000 | `FILES() format 'jsonl' is not supported` |
| 不支持的参数，如 `skip_lines` | 1235 / 42000 | `FILES() argument 'skip_lines' is not supported` |
| `skip_header` 不是非负整数 | 1210 / HY000 | `FILES() skip_header must be a non-negative integer` |
| `enclose` 或 `escape` 不是一个字节 | 1210 / HY000 | `FILES() enclose must be exactly one byte` |

其它导入方式见[导入数据](../../user-guide/data-loading.md)。

## 5. 主键表、唯一键表与不能写入的表

`PRIMARY KEY` 和 `UNIQUE KEY` 的行存表（省略 `orientation` 或写 `orientation=row`）可以写入，状态为「main 上已合入，尚未发布」（#198、#200）。向这类表 `INSERT` 已存在的主键或唯一键时，语句失败，返回 1062 / 23000，消息为 `Duplicate entry for key`；同一条语句内出现重复键时，消息为 `Duplicate entry for key within the same statement`。需要覆盖已有键时，使用 `REPLACE INTO`，见第 6 节。

下列表可以建表，但不能写入：

| 目标表 | 错误码 | 消息 |
| --- | --- | --- |
| 显式写 `PROPERTIES ("orientation"="column")` 的 `PRIMARY KEY` 或 `UNIQUE KEY` 表 | 1235 / 42000 | `column orientation with primary key / unique key table writes is not implemented` |
| 明细模型且 `PROPERTIES ("orientation"="row")` 的表 | 1235 / 42000 | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` |
| `PROPERTIES ("orientation"="hybrid")` 的表 | 1235 / 42000 | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` |

`INSERT ... VALUES`、`INSERT ... SELECT` 和经 `FILES()` 的写入都受此限制。外部 Catalog 中的表只读，向外部表 `INSERT` 返回 1235 / 42000，见 [DDL 参考](./ddl.md)第 9 节。

## 6. REPLACE INTO

状态：「main 上已合入，尚未发布」（#248）。

```sql
REPLACE INTO [库名.]表名 [(列名 [, ...])] VALUES (值 [, ...]) [, (值 [, ...]) ...];
```

`REPLACE INTO` 是按主键的真 UPSERT：主键已存在时整行覆盖，不存在时插入。

- 只支持主键 / 唯一键的行存表（`PRIMARY KEY` 或 `UNIQUE KEY`，`orientation=row`）。对其它表执行时返回 1235 / 42000，消息为 `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table`，或 `UPDATE/DELETE/REPLACE by primary key requires orientation=row`。
- 必须写 `INTO`，并且只支持 `VALUES`。`REPLACE INTO ... SELECT` 返回 1235 / 42000，消息为 `REPLACE INTO ... SELECT is unsupported in this slice`。不写 `INTO` 的 `REPLACE 表名 ...` 无法解析，返回 1064 / 42000。
- `VALUES` 中只支持字面量（包括整数、小数、字符串、十六进制 `X'...'`、布尔值和 NULL），支持表的全部列类型（#280，修复 #268），类型转换与范围校验规则与 `INSERT` 一致。超出范围或类型不兼容的字面量返回 1210 / HY000。错误码与 `INSERT` 不同：同样的非法字面量用于 `INSERT` 时返回 1105 / HY000，消息中常含 `Cast error`（例如 `Cannot cast string 'abc' to value of Int64 type`）；用于 `REPLACE INTO`、`UPDATE`、`DELETE` 时返回 1210 / HY000，消息形如 `cannot convert literal to column type Int32: Cast error: Cannot cast string 'abc' to value of Int32 type`，整数超出 `INT` 范围时为 `integer literal 2147483648 does not fit INT`。
- 非数值字面量前加一元负号（如 `-'1'`、`-TRUE`）返回 1210 / HY000，消息为 `Unary operator '-' only supports signed numeric, interval and timestamp types`（#292，修复 #286）。
- 省略列清单时，每一行按列定义顺序给出全部列。写了列清单时，必须列出全部主键列；没有列出的其它可空列写入 NULL。
- 同一条语句中出现重复主键时，保留最后一行。
- 成功时返回写入的行数。同一条语句中重复的主键只计一次。

```sql
CREATE TABLE pk_orders (id INT NOT NULL, label VARCHAR(20), amount BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row');
REPLACE INTO pk_orders VALUES (1, 'a', 10), (2, 'b', 20);
REPLACE INTO pk_orders VALUES (1, 'a2', 11);   -- 覆盖 id = 1 的整行
```

| 情形 | 错误码 | 消息 |
| --- | --- | --- |
| 每一行的值的个数与列数不一致 | 1210 / HY000 | `REPLACE INTO expected 3 value(s) per row, got 2` |
| 列清单中的列不存在 | 1054 / 42S22 | `REPLACE INTO column 'nope' not found` |
| 列清单中同一列出现多次 | 1210 / HY000 | `duplicate REPLACE INTO column 'id'` |
| 列清单没有列出主键列 | 1210 / HY000 | `REPLACE INTO requires primary-key column 'id'` |
| `NOT NULL` 列没有值 | 1210 / HY000 | `REPLACE INTO requires a value for NOT NULL column '...'` |
| 值不是字面量 | 1210 / HY000 | `REPLACE INTO VALUES supports literals only` |
| 非数值字面量前加一元负号（如 `-'1'`、`-TRUE`） | 1210 / HY000 | `Unary operator '-' only supports signed numeric, interval and timestamp types` |
| 字面量超出列类型范围或无法转换 | 1210 / HY000 | `cannot convert literal to column type ...` 或 `integer literal ... does not fit INT` |

## 7. UPDATE 与 DELETE

状态：「main 上已合入，尚未发布」（#198）。

```sql
UPDATE [库名.]表名 SET 列名 = 字面量 [, ...] WHERE 主键谓词;
DELETE FROM [库名.]表名 WHERE 主键谓词;
```

`UPDATE` 和 `DELETE` 只支持主键 / 唯一键的行存表，并且只能按主键定位行。

- 目标表不是 `orientation=row` 的 `PRIMARY KEY` 或 `UNIQUE KEY` 表时返回 1235 / 42000，消息为 `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table`，或 `UPDATE/DELETE/REPLACE by primary key requires orientation=row`。明细表上的 `UPDATE` 和 `DELETE` 因此返回 1235 / 42000。
- `WHERE` 必须是完整的主键谓词：每个主键列都有一个与字面量的等值比较，各条件用 `AND` 连接；单列主键还可以写 `主键列 IN (字面量 [, ...])`，但 `IN` 只适用于 `DELETE`；`UPDATE` 只支持单个完整主键的等值条件，见第 7.1 节。其它谓词返回 1235 / 42000，消息为 `UPDATE/DELETE requires a complete primary-key equality or IN predicate`。
- 没有 `WHERE` 时返回 1235 / 42000，消息为 `UPDATE requires a WHERE primary-key predicate` 或 `DELETE requires a WHERE primary-key predicate`。
- 带 `JOIN`、子查询、`LIMIT`、`ORDER BY` 或 `RETURNING` 的形式返回 1235 / 42000。
- 主键谓词中出现 NULL（如 `id = NULL`、`id IN (NULL)`）时不匹配任何行，语句成功，影响 0 行。
- `UPDATE` 和 `DELETE` 支持全部列类型的字面量（包括整数、小数、字符串、十六进制 `X'...'`、布尔值和 NULL，#280，修复 #268），类型转换与范围校验规则与 `INSERT` 一致。超出范围或类型不兼容的字面量返回 1210 / HY000，与 `INSERT` 的 1105 / HY000 不同（见第 6 节）；非数值字面量前加一元负号（如 `-'1'`、`-TRUE`）同样返回 1210 / HY000，消息为 `Unary operator '-' only supports signed numeric, interval and timestamp types`（#292，修复 #286）。
- 主键不存在或已被删除时，语句成功，影响 0 行。由于 `SET` 字面量的校验发生在按主键查找之前，`SET` 中存在无法转换或超出范围的字面量时，即使主键不存在也返回 1210 / HY000。主键谓词不匹配任何键（如 `id = NULL`）时直接返回，影响 0 行。
- 成功时返回影响的行数。

### 7.1 UPDATE

- `SET` 必须列出全部非主键列，每个值必须是字面量。
- `SET` 的值不是字面量（例如列引用或算术表达式）时，返回 1235 / 42000，消息为 `UPDATE SET currently supports literals only`。小数字面量（如 `1.5`）已支持（#280）。
- `SET` 不能修改主键列，否则返回 1235 / 42000，消息形如 `UPDATE SET on primary-key column 'id' is unsupported`。
- `UPDATE` 只修改当前可见的行，不会插入新行。
- `UPDATE` 目前只支持单个等值主键，单列主键写成 `WHERE 主键列 IN (...)` 时，`IN` 列表去重并去掉 NULL 后如果多于一个键，返回 1235 / 42000，消息为 `UPDATE by primary key currently supports a single equality key`。去重并去掉 NULL 后只剩一个键时（如 `IN (1, 1)`、`IN (1, NULL)`）按这一个键执行；一个键也不剩时（如 `IN (NULL)`）语句成功，影响 0 行。
- **部分列 `UPDATE`：状态「待决定」（W-5，部分列 `UPDATE` 是否纳入阶段 1）。** 列全非主键列的 `SET` 已合入；`SET` 未列全非主键列时返回 1235 / 42000，消息形如 `UPDATE must assign column 'amount'; phase 1 literal SET only covers assigned columns and primary key`。

```sql
UPDATE pk_orders SET label = 'ax', amount = 325 WHERE id = 1;
DELETE FROM pk_orders WHERE id = 2;
DELETE FROM pk_orders WHERE id IN (3, 4);
```

## 8. 不支持的写入语句

### 8.1 INSERT OVERWRITE

| 语句 | 错误码 | 消息 | 替代做法 |
| --- | --- | --- | --- |
| `INSERT OVERWRITE orders SELECT ...` | 1235 / 42000 | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | 先 `TRUNCATE TABLE`，再 `INSERT` 或导入 |

`INSERT OVERWRITE TABLE t3 SELECT ...` 同样返回 1235 / 42000。

### 8.2 不支持的 UPDATE 与 DELETE 形式

见第 7 节。`DELETE t2 FROM t2` 返回 1235 / 42000。

### 8.3 其它 INSERT 形式

| 语句 | 错误码 | 消息 |
| --- | --- | --- |
| `INSERT INTO orders VALUES (...) ON DUPLICATE KEY UPDATE amount = 1` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) ON CONFLICT DO NOTHING` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) RETURNING id` | 1210 / HY000 | `Error during planning: Insert-returning clause not supported` |
| `INSERT INTO orders PARTITION (p1) VALUES (...)` | 1210 / HY000 | `Error during planning: Partitioned inserts not yet supported` |
| `REPLACE orders VALUES (...)`（不写 `INTO`） | 1064 / 42000 | 语法错误 |
| `INSERT IGNORE INTO orders VALUES (...)` | 1064 / 42000 | 语法错误 |
| `INSERT INTO orders SET id = 1, name = 's'` | 1064 / 42000 | 语法错误 |
| `INSERT LOW_PRIORITY INTO`、`INSERT DELAYED INTO` | 1064 / 42000 | 语法错误 |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | 1054 / 42S22 | `Schema error: No field named "DEFAULT".` |
| `INSERT INTO orders VALUES ()` | 1064 / 42000 | 语法错误 |
| `LOAD DATA LOCAL INFILE '/tmp/x.csv' INTO TABLE orders` | 1064 / 42000 | 语法错误 |
| `EXPLAIN INSERT INTO ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |

需要 label 幂等时，可以使用 `INSERT INTO ... WITH LABEL`（见第 8.4 节）或 Stream Load 的 `label` 请求头。需要从文件导入时，使用 Stream Load 或 `INSERT ... SELECT ... FROM FILES()`。

### 8.4 INSERT INTO ... WITH LABEL 与 SHOW LOAD

状态：「main 上已合入，尚未发布」（#290）。

```sql
INSERT INTO [库名.]表名 WITH LABEL 标签名 [(列名 [, ...])] VALUES (...);
INSERT INTO [库名.]表名 WITH LABEL 标签名 [(列名 [, ...])] SELECT ...;
SHOW LOAD [FROM 库名] [WHERE LABEL = '标签名'];
```

- `WITH LABEL` 提供按数据库作用域去重的幂等写入：`label` 的作用域是数据库，同一 `label` 可以在不同数据库中分别使用。同一数据库内，已有事务占用该 `label` 且其状态为 `PREPARE`、`PREPARED` 或 `VISIBLE` 时，再次使用会返回 1105 / HY000，消息形如 `label 'batch_001' already used by txn 12 (VISIBLE)`，不重复写入；占用该 `label` 的事务已中止（`ABORTED`）时，该 `label` 可以再次使用。标签名可以是标识符或单引号字符串（如 `'batch-002.v1'`）。
- `label` 规则：不能为空，最长 128 字节，只能包含 ASCII 字母、数字、`_`、`-` 和 `.`。不满足时返回 1210 / HY000，消息分别为 `INSERT label must not be empty`、`INSERT label exceeds maximum length of 128 bytes`、`INSERT label may contain only ASCII letters, digits, '_', '-', and '.'`。
- `SHOW LOAD` 返回当前库（或指定库）最近的导入事务记录（最多 200 行，涵盖 `INSERT`、`StreamLoad` 与 `FILES()`），固定 7 列：`TxnId`、`Label`、`State`、`Kind`、`TableId`、`Message`、`CreatedAtMs`。

`INSERT INTO TABLE orders VALUES (...)` 与 `INSERT INTO orders VALUES (...)` 相同，实测成功。

## 9. 事务语句

`BEGIN`、`START TRANSACTION`、`COMMIT` 和 `ROLLBACK` 会被接受并成功返回，但**每条语句独立提交**。`ROLLBACK` 不撤销之前已执行的写入。

```sql
BEGIN;
INSERT INTO orders VALUES (3001, 'txn', 1);
ROLLBACK;
SELECT COUNT(*) FROM orders WHERE id = 3001;   -- 返回 1
```

下列写法与上面的语句含义相同，同样被接受：`BEGIN WORK`、`START TRANSACTION`、`COMMIT WORK`、`ROLLBACK WORK`、`BEGIN TRANSACTION`、`COMMIT TRANSACTION`、`COMMIT AND NO CHAIN`、`ROLLBACK AND NO CHAIN`。

下列形式返回 1235 / 42000，消息为 `only plain BEGIN / START TRANSACTION / COMMIT / ROLLBACK are accepted in phase 0, and each statement commits independently`：

- `START TRANSACTION READ ONLY`、`START TRANSACTION READ WRITE`
- `COMMIT AND CHAIN`、`ROLLBACK AND CHAIN`
- `SAVEPOINT s1`、`ROLLBACK TO SAVEPOINT s1`、`RELEASE SAVEPOINT s1`

`SET TRANSACTION READ ONLY` 返回 1235 / 42000。

## 10. KILL

```text
KILL [CONNECTION | QUERY] 连接号
```

连接号可以用 `SELECT CONNECTION_ID()` 查看本连接的连接号，或用 `SHOW PROCESSLIST` 查看各连接。

- `KILL QUERY 连接号` 中断该连接正在执行的语句，不关闭连接。被中断的语句返回 1317 / 70100，消息为 `Query execution was interrupted`，之后该连接可以继续执行语句。
- `KILL 连接号` 和 `KILL CONNECTION 连接号` 中断正在执行的语句，并关闭该连接。
- 连接号不存在时返回 1094 / HY000，消息形如 `Unknown thread id: 99999`。
- `KILL MUTATION 连接号` 返回 1235 / 42000，消息为 `KILL MUTATION is not supported`。
- 连接号不是数字时返回 1064 / 42000，消息为 `expected a decimal connection id`。

## 相关参考

- [DDL 参考](./ddl.md)
- [建表与表模型](../../user-guide/tables.md)
- [导入数据](../../user-guide/data-loading.md)
- [兼容性与已知限制](../compatibility.md)
- [兼容性差异清单](../compatibility-differences.md)
- [术语表](../../glossary.md)
