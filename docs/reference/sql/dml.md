---
title: DML 参考
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# DML 参考

> 本文面向阶段 0，软件尚未发布。适用于里程碑 M8，只描述当前代码中确实存在的行为。

本文列出阶段 0 支持和不支持的数据操作语句（DML），以及事务语句和 `KILL`，并给出出错时经 MySQL 协议返回的错误码。错误码写成「错误码 / SQLSTATE」。

阶段 0 只能向**明细（Duplicate）且列存（`orientation=column`）**的表追加写入。`UPDATE`、`DELETE` 和覆盖写入都不支持。需要修正数据时，重新建表并重新导入；需要替换整张表的数据时，先 `TRUNCATE TABLE`，再 `INSERT` 或导入。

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
| 1064 / 42000 | 语法错误 | 语句无法解析，例如 `REPLACE INTO`、`INSERT IGNORE`、`INSERT INTO t SET ...`、`LOAD DATA LOCAL INFILE` |
| 1210 / HY000 | 参数不合法 | 值的个数与列数不一致、重复指定同一列、`NOT NULL` 列没有值、部分不支持的 `INSERT` 子句、`FILES()` 路径或参数问题 |
| 1049 / 42000 | 库不存在，或没有选择库 | 没有选择库时向未写库名的表写入；写入时指定的库不存在 |
| 1146 / 42S02 | 表不存在 | 目标表不存在；目标是视图 |
| 1054 / 42S22 | 列不存在 | 列清单中的列不存在 |
| 1105 / HY000 | 内部错误 | 值无法转换为列的类型 |
| 1235 / 42000 | 不支持 | `UPDATE`、`DELETE`、`INSERT OVERWRITE`、写入主键表等 |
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

- `FILES()` 只读取本地文件，格式为 `csv` 或 `parquet`。文件所在目录必须写入配置项 `storage.files_allowed_dirs`。该列表默认为空，为空时 `FILES()` 被拒绝。
- `format='csv'` 时默认分隔符是制表符，第一行是数据。
- `FILES()` 的结果列名为 `column_1`、`column_2` 等。

上面的语句在把 `/tmp/ferrolap-dml` 写入 `storage.files_allowed_dirs` 后成功，写入 2 行。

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
| `format='json'` | 1235 / 42000 | `FILES() format 'json' is not supported` |
| `skip_header` 等参数 | 1235 / 42000 | `FILES() argument 'skip_header' is not supported` |

其它导入方式见[导入数据](../../user-guide/data-loading.md)。

## 5. 不能写入的表

| 目标表 | 错误码 | 消息 |
| --- | --- | --- |
| `PRIMARY KEY` 表 | 1235 / 42000 | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` |
| `UNIQUE KEY` 表 | 1235 / 42000 | 同上 |
| `PROPERTIES ("orientation"="row")` 的表 | 1235 / 42000 | 同上 |
| `PROPERTIES ("orientation"="hybrid")` 的表 | 1235 / 42000 | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` |

`INSERT ... VALUES`、`INSERT ... SELECT` 和经 `FILES()` 的写入都受此限制。这类表可以建表，但不能写入。

## 6. 不支持的写入语句

### 6.1 UPDATE、DELETE 与 INSERT OVERWRITE

| 语句 | 错误码 | 消息 | 替代做法 |
| --- | --- | --- | --- |
| `UPDATE orders SET amount = 0` | 1235 / 42000 | `UPDATE is unsupported in M2 (phase 1–2)` | 重新建表并重新导入 |
| `DELETE FROM orders` | 1235 / 42000 | `DELETE is unsupported in M2 (phase 1 for primary-key DELETE)` | 重新建表并重新导入；清空整张表可用 `TRUNCATE TABLE` |
| `INSERT OVERWRITE orders SELECT ...` | 1235 / 42000 | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | 先 `TRUNCATE TABLE`，再 `INSERT` 或导入 |

`DELETE t2 FROM t2` 和 `INSERT OVERWRITE TABLE t3 SELECT ...` 同样返回 1235 / 42000。

### 6.2 其它 INSERT 形式

| 语句 | 错误码 | 消息 |
| --- | --- | --- |
| `INSERT INTO orders VALUES (...) ON DUPLICATE KEY UPDATE amount = 1` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) ON CONFLICT DO NOTHING` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) RETURNING id` | 1210 / HY000 | `Error during planning: Insert-returning clause not supported` |
| `INSERT INTO orders PARTITION (p1) VALUES (...)` | 1210 / HY000 | `Error during planning: Partitioned inserts not yet supported` |
| `REPLACE INTO orders VALUES (...)` | 1064 / 42000 | `sql parser error: Unsupported statement REPLACE ...` |
| `INSERT IGNORE INTO orders VALUES (...)` | 1064 / 42000 | 语法错误 |
| `INSERT INTO orders SET id = 1, name = 's'` | 1064 / 42000 | 语法错误 |
| `INSERT INTO orders WITH LABEL l1 VALUES (...)` | 1064 / 42000 | `sql parser error: Expected: AS, found: l1 ...` |
| `INSERT LOW_PRIORITY INTO`、`INSERT DELAYED INTO` | 1064 / 42000 | 语法错误 |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | 1054 / 42S22 | `Schema error: No field named "DEFAULT".` |
| `INSERT INTO orders VALUES ()` | 1064 / 42000 | 语法错误 |
| `LOAD DATA LOCAL INFILE '/tmp/x.csv' INTO TABLE orders` | 1064 / 42000 | 语法错误 |
| `EXPLAIN INSERT INTO ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |

需要 label 幂等时，使用 Stream Load 的 `label` 请求头。需要从文件导入时，使用 Stream Load 或 `INSERT ... SELECT ... FROM FILES()`。

`INSERT INTO TABLE orders VALUES (...)` 与 `INSERT INTO orders VALUES (...)` 相同，实测成功。

## 7. 事务语句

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

## 8. KILL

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
