---
title: DDL 参考
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# DDL 参考

> 本文面向阶段 0，软件尚未发布。适用于里程碑 M8，只描述当前代码中确实存在的行为。

本文列出阶段 0 支持和不支持的数据定义语句（DDL），以及出错时经 MySQL 协议返回的错误码。错误码写成「错误码 / SQLSTATE」。

## 1. 错误码

| 错误码 / SQLSTATE | 含义 | 常见情形 |
| --- | --- | --- |
| 1064 / 42000 | 语法错误 | 语句无法解析，例如表级 `COMMENT`、一条 `DROP TABLE` 列出多张表 |
| 1210 / HY000 | 参数不合法 | 排序键类型不允许、`DUPLICATE KEY` 不是前缀、重复列、`BUCKETS` 不合法、未知属性 |
| 1007 / HY000 | 库已存在 | `CREATE DATABASE` 时库已存在且没有 `IF NOT EXISTS` |
| 1050 / 42S01 | 表已存在 | `CREATE TABLE` 时同名表或视图已存在且没有 `IF NOT EXISTS` |
| 1049 / 42000 | 库不存在，或没有选择库 | `USE` 不存在的库；没有选择库时建表 |
| 1146 / 42S02 | 表或视图不存在 | `DROP TABLE`、`TRUNCATE TABLE`、`ALTER TABLE` 的目标不存在且没有 `IF EXISTS` |
| 1054 / 42S22 | 列不存在 | `DROP COLUMN` 的列不存在且没有 `IF EXISTS`；`AFTER` 指定的列不存在 |
| 1105 / HY000 | 内部错误 | 不带 `FORCE` 删除非空库 |
| 1235 / 42000 | 不支持 | 尚未实现的语句或选项 |

没有选择库时，建表返回 1049 / 42000，消息为 `no database selected`。

## 2. 库

### CREATE DATABASE

```sql
CREATE DATABASE [IF NOT EXISTS] 库名;
```

- 库已存在且没有 `IF NOT EXISTS` 时返回 1007 / HY000。
- `CHARACTER SET` 等选项返回 1235 / 42000。

### DROP DATABASE

```sql
DROP DATABASE [IF EXISTS] 库名 [FORCE];
```

- 库不存在且没有 `IF EXISTS` 时返回 1049 / 42000。
- 库中还有表且没有 `FORCE` 时拒绝删除，返回 1105 / HY000，消息为 `database '<库名>' is not empty; drop the tables first or use FORCE`。带 `FORCE` 时先删除库中的表，再删除库。

### USE

```sql
USE 库名;
```

库不存在时返回 1049 / 42000。

## 3. 建表

```text
CREATE TABLE [IF NOT EXISTS] [库名.]表名 (
  列名 类型 [NULL | NOT NULL] [COMMENT '注释'] [, ...]
)
[DUPLICATE KEY (列名 [, ...]) | PRIMARY KEY (列名 [, ...]) | UNIQUE KEY (列名 [, ...])]
[DISTRIBUTED BY HASH (列名 [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS 数量]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- 表已存在且没有 `IF NOT EXISTS` 时返回 1050 / 42S01。同名视图已存在时也返回 1050 / 42S01。
- 没有选择库且表名没有写库名时返回 1049 / 42000。
- 列选项只支持 `NULL`、`NOT NULL` 和 `COMMENT`，列默认是可空的。`DEFAULT` 等其它列选项返回 1235 / 42000。
- 同一张表中列名重复（大小写不敏感）时返回 1210 / HY000。
- 表级 `COMMENT` 无法解析，返回 1064 / 42000。

### 3.1 列类型

支持：`BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL(p, s)`（`p` 为 1 到 38）、`DATE`、`DATETIME`、`CHAR(n)`、`VARCHAR(n)`、`STRING`、`VARBINARY`、`JSON`。

其它类型（如 `LARGEINT`、无符号整数、`ARRAY`）返回 1210 / HY000，消息形如 `column 'a' has unsupported or invalid type LARGEINT`。

### 3.2 明细模型与 DUPLICATE KEY

阶段 0 只有明细模型（Duplicate）的列存表可以读写。

省略 `DUPLICATE KEY`（并且没有写 `PRIMARY KEY` 或 `UNIQUE KEY`）时：

- 按列定义顺序，取**前 `min(3, 列数)` 列**作为排序键。
- **不会跳过**类型不能用作排序键的列，也不补 `NOT NULL`。其中任一列类型不允许时，`CREATE TABLE` 失败，返回 1210 / HY000。

不能用作排序键的类型：`FLOAT`、`DOUBLE`、`JSON`、`STRING`、`VARBINARY`，以及精度小于 38 的 `DECIMAL`。`DECIMAL(38, s)` 可以。

显式写出 `DUPLICATE KEY` 时，列出的列必须是按定义顺序排列的前 K 列（K ≥ 1），K 可以大于 3，否则返回 1210 / HY000，消息为 `DUPLICATE KEY must match the first K columns in definition order`。

```sql
-- 默认排序键包含 amount，而 DECIMAL(18,2) 不能用作排序键，建表失败（1210）
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- 显式指定排序键后可以建表
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

详见[建表与表模型](../../user-guide/tables.md)。

### 3.3 PRIMARY KEY 与 UNIQUE KEY

`PRIMARY KEY` 和 `UNIQUE KEY` 表可以建表，`SHOW CREATE TABLE` 也会还原写下的键子句，但阶段 0 不能写入或查询这类表，返回 1235 / 42000。

二级 `UNIQUE` 约束、一张表写多个键子句返回 1235 / 42000。

### 3.4 DISTRIBUTED BY 与 BUCKETS

- 省略 `DISTRIBUTED BY` 或写 `DISTRIBUTED BY RANDOM` 时使用随机分布；`DISTRIBUTED BY HASH (列名 [, ...])` 按指定列分布。
- 省略 `BUCKETS` 时，分桶数默认为服务端可用的 CPU 核数，取不到时为 1。
- `BUCKETS` 必须是 1 到 4294967295 之间的整数，否则返回 1210 / HY000。
- `HASH` 指定的列不存在或重复时返回 1210 / HY000。

### 3.5 PROPERTIES

- 只识别 `orientation`，取值为 `column`、`row` 或 `hybrid`，不区分大小写。
- 省略时，明细表默认为 `column`，`PRIMARY KEY` 和 `UNIQUE KEY` 表默认为 `row`。
- 未知属性名或非法取值返回 1210 / HY000。`PROPERTIES ()` 无法解析，返回 1064 / 42000。
- `orientation=row` 和 `orientation=hybrid` 的表可以建表，但不能读写。

### 3.6 不支持的建表子句

| 子句 | 错误码 |
| --- | --- |
| `AGGREGATE KEY` | 1235 / 42000 |
| `PARTITION BY` | 1235 / 42000 |
| `CREATE TABLE ... ORDER BY` | 1235 / 42000 |

## 4. 修改表

支持的语句每次只改一列，目标必须是基表：

```sql
ALTER TABLE [库名.]表名 ADD [COLUMN] 列定义 [FIRST | AFTER 列名];
ALTER TABLE [库名.]表名 ADD [COLUMN] IF NOT EXISTS 列定义 [FIRST | AFTER 列名];
ALTER TABLE [库名.]表名 DROP [COLUMN] 列名;
ALTER TABLE [库名.]表名 DROP [COLUMN] IF EXISTS 列名;
```

`ADD` / `DROP COLUMN` 只改元数据，不重写已有的 Segment（数据文件）。`ADD COLUMN` 之后，旧行的新列读出为 NULL；`DROP COLUMN` 之后，被删除的列不再可见。删除后再添加同名列时，旧行上该列读出 NULL，不会读出删除前的值。

### 4.1 ADD COLUMN

- 新列必须可空。省略 `NULL` 与显式 `NULL` 相同。
- 新列带 `NOT NULL` 或任何 `DEFAULT` 时返回 1235 / 42000。`COMMENT` 可以带。
- 未写位置时，新列加在末尾；`FIRST` 放到第一列；`AFTER 列名` 放到指定列之后。`AFTER` 指定的列不存在时返回 1054 / 42S22。
- 列已存在（大小写不敏感）且没有 `IF NOT EXISTS` 时返回 1210 / HY000，消息形如 `duplicate column 'c1'`。带 `IF NOT EXISTS` 时语句成功，表不变。
- 新列的类型必须是建表支持的类型。

```sql
ALTER TABLE orders ADD COLUMN note STRING COMMENT 'note';
ALTER TABLE orders ADD seq INT FIRST;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS paid DATE AFTER amount;
```

### 4.2 DROP COLUMN

- 不能删除排序键列、`HASH` 分布列或主键列，返回 1235 / 42000，消息为 `DROP COLUMN cannot remove a clustering key, HASH distribution, or primary key column`。
- 删除后表没有任何列时返回 1210 / HY000。只有一列的表中，这一列也是排序键，因此实际先返回上面的 1235 / 42000。
- 列不存在且没有 `IF EXISTS` 时返回 1054 / 42S22；带 `IF EXISTS` 时语句成功，表不变。
- 带 `CASCADE` 或 `RESTRICT` 时返回 1235 / 42000。

### 4.3 其它 ALTER TABLE

下列形式返回 1235 / 42000：

- 一条语句中的多个操作，或一条 `DROP` 列出多个列名。
- `ALTER TABLE IF EXISTS`。
- 改名、修改列类型、改排序键、改分布等其它形式。
- 对视图执行 `ADD` / `DROP COLUMN`。

`ALTER TABLE` 的分区和索引形式目前不会被识别为不支持的语句，不返回 1235 / 42000，而是按其它规则报错：

- `ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` 被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'PARTITION' has unsupported or invalid type p1`。
- `ALTER TABLE t ADD INDEX idx (a)` 同样被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'INDEX' has unsupported or invalid type idx(a)`。
- `ALTER TABLE t DROP PARTITION p1` 返回 1064 / 42000（语法错误），消息为 `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30`。

表不存在时返回 1146 / 42S02。

## 5. 清空与删除表

```sql
TRUNCATE TABLE [IF EXISTS] [库名.]表名;
DROP TABLE [IF EXISTS] [库名.]表名;
```

- `TRUNCATE TABLE` 清空数据，保留表定义。
- 表不存在且没有 `IF EXISTS` 时返回 1146 / 42S02。
- 一条 `DROP TABLE` 列出多张表时无法解析，返回 1064 / 42000。多表 `TRUNCATE` 返回 1235 / 42000。`TRUNCATE ... PARTITION` 返回 1235 / 42000。
- 对视图执行 `DROP TABLE` 返回 1146 / 42S02。

## 6. 视图

```sql
CREATE [OR REPLACE] VIEW [库名.]视图名 [(列名 [, ...])] AS 查询;
CREATE VIEW IF NOT EXISTS [库名.]视图名 [(列名 [, ...])] AS 查询;
DROP VIEW [IF EXISTS] [库名.]视图名;
```

- **视图只保存在进程内存中，`ferrolapd` 重启后视图不再存在。**
- 视图与表不能同名。
- `DROP VIEW` 的目标不存在且没有 `IF EXISTS` 时返回 1146 / 42S02；目标是表时返回 1210 / HY000。
- `SHOW TABLES` 不列出视图。`DESC` 和 `SHOW CREATE TABLE` 对视图返回 1146 / 42S02。`SHOW CREATE VIEW` 返回 1235 / 42000。
- `OR REPLACE` 与 `IF NOT EXISTS` 不能同时使用，否则返回 1210 / HY000。视图的其它选项不被接受，返回 1235 / 42000 或解析错误 1064 / 42000。

## 7. SHOW 与 DESC

支持 `SHOW DATABASES`、`SHOW TABLES [FROM 库名]`、`SHOW CREATE TABLE`、`SHOW [FULL] COLUMNS`、`DESC` / `DESCRIBE`、`SHOW VARIABLES`、`SHOW PROCESSLIST`、`SHOW TABLE STATUS` 和 `SHOW WARNINGS`。`SHOW FULL TABLES` 会列出对象类型。

## 8. 其它不支持的 DDL

| 语句 | 错误码 |
| --- | --- |
| `CREATE INDEX` | 1235 / 42000 |
| `CREATE UNIQUE INDEX` | 1235 / 42000 |
| `CREATE MATERIALIZED VIEW` | 1235 / 42000 |
| `CREATE DYNAMIC TABLE` | 1235 / 42000 |
| `CREATE EXTERNAL CATALOG` | 1235 / 42000 |
| `CREATE USER`、`GRANT` 等用户与权限语句 | 1235 / 42000 |

## 相关参考

- [建表与表模型](../../user-guide/tables.md)
- [兼容性与已知限制](../compatibility.md)
- [兼容性差异清单](../compatibility-differences.md)
- [术语表](../../glossary.md)
