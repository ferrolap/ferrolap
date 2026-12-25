---
title: 建表与表模型
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 建表与表模型

> 本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。

本文说明明细模型、主键 / 唯一键行存表，以及 `CREATE TABLE` 中 `DUPLICATE KEY`、`DISTRIBUTED BY` 和 `PROPERTIES` 的写法与默认规则。如何启动 `ferrolapd` 并连接，见[快速开始](./quick-start.md)。

## 你将完成什么

- 了解当前 `main` 可以读写哪种表。
- 正确写出 `DUPLICATE KEY`，避免因默认排序键包含不支持的类型而建表失败。
- 了解 `DISTRIBUTED BY` 的默认分桶方式和 `PROPERTIES` 中 `orientation` 的取值。

## 1. 明细模型

当前 `main` 可以读写**明细模型（Duplicate）且列存（`orientation=column`）**的表，以及**主键（PRIMARY KEY）/ 唯一键（UNIQUE KEY）且行存（`orientation=row`）**的表。主键 / 唯一键行表的读写在 main 上已合入，尚未发布（#198、#200）。明细表保留写入的每一行，相同的行不会被合并或去重。

明细表的排序键由 `DUPLICATE KEY` 指定，也可以省略而使用默认规则，见第 3 节。

其它组合可以建表，但当前不能读写：

| 建表写法 | 建表 | 写入 | 查询 |
| --- | --- | --- | --- |
| 明细表，`orientation=column`（默认） | 可以 | 可以 | 可以 |
| `PRIMARY KEY (...)` | 可以，默认 `orientation=row` | 可以 | 可以 |
| `UNIQUE KEY (...)` | 可以，默认 `orientation=row` | 可以 | 可以 |
| 明细表，`PROPERTIES ("orientation"="row")` | 可以 | 返回 1235 / 42000 | 返回 1235 / 42000 |
| 主键 / 唯一键表，`PROPERTIES ("orientation"="column")` | 可以 | 返回 1235 / 42000 | 返回 1235 / 42000 |
| `PROPERTIES ("orientation"="hybrid")` | 可以 | 返回 1235 / 42000 | 返回 1235 / 42000 |

写入被拒绝时，明细表且 `orientation=row` 的消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`；主键 / 唯一键表且 `orientation=column` 的消息为 `column orientation with primary key / unique key table writes is not implemented`。查询被拒绝时，明细表且 `orientation=row` 的消息为 `this table model is not implemented for queries`；主键 / 唯一键表且 `orientation=column` 的消息为 `column orientation with primary key / unique key tables is not implemented`。`orientation=hybrid` 的消息为 `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`。

`AGGREGATE KEY` 和 `PARTITION BY` 在建表时即返回 1235 / 42000。

## 2. CREATE TABLE 语法

```text
CREATE TABLE [IF NOT EXISTS] 表名 (
  列名 类型 [NULL | NOT NULL] [COMMENT '注释'] [, ...]
)
[DUPLICATE KEY (列名 [, ...])]
[DISTRIBUTED BY HASH (列名 [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS 数量]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- 表名可以写成 `库名.表名`；不写库名时使用当前库。没有选择库时返回 `no database selected`。
- 列选项只支持 `NULL`、`NOT NULL` 和 `COMMENT`，列默认是可空的。`DEFAULT` 等其它列选项返回不支持。
- 表级 `COMMENT` 不支持。

### 列类型

当前支持的列类型：`BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL(p, s)`（`p` 为 1 到 38）、`DATE`、`DATETIME`、`CHAR(n)`、`VARCHAR(n)`、`STRING`、`VARBINARY`、`JSON`。

## 3. DUPLICATE KEY 与默认排序键

### 3.1 省略 DUPLICATE KEY 时的默认规则

省略 `DUPLICATE KEY`（并且没有写 `PRIMARY KEY` 或 `UNIQUE KEY`）时：

- 按列定义顺序，取**前 `min(3, 列数)` 列**作为排序键。表只有 1 列或 2 列时，取全部列。
- **不会跳过**类型不能用作排序键的列，也不会自动补 `NOT NULL`。前 `min(3, 列数)` 列中只要有一列类型不允许，`CREATE TABLE` 就失败，返回 1210 / HY000。

不能用作排序键的类型：

| 类型 | 能否用作排序键 |
| --- | --- |
| `FLOAT`、`DOUBLE`、`JSON`、`STRING`（含 `TEXT`）、`VARBINARY` | 不能 |
| `DECIMAL(p, s)` | 只有 `p = 38` 时可以；`p` 小于 38 时不能 |
| `BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`DATE`、`DATETIME`、`CHAR`、`VARCHAR` | 可以 |

例如，下面的表有 3 列，默认排序键是 `id`、`name`、`amount`。`amount` 是 `DECIMAL(18, 2)`，精度不是 38，所以建表失败：

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
);
```

```text
ERROR 1210 (HY000): column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY
```

解决办法是显式写出 `DUPLICATE KEY`，只列出前面类型允许的列，见 3.2。把不能用作排序键的列放到第 4 列或更后面也可以，因为默认规则只看前 3 列：

```sql
CREATE TABLE k_default4 (a INT, b INT, c INT, d DECIMAL(10, 2));
SHOW CREATE TABLE k_default4;
```

```text
CREATE TABLE `k_default4` (
  `a` INT,
  `b` INT,
  `c` INT,
  `d` DECIMAL(10,2)
)
DUPLICATE KEY (`a`, `b`, `c`)
DISTRIBUTED BY RANDOM BUCKETS 8
PROPERTIES ("orientation"="column")
```

`BUCKETS 8` 是本机的默认值，与 CPU 核数有关，见第 4 节。

### 3.2 显式写出 DUPLICATE KEY

- 列出的列必须是按定义顺序排列的**前 K 列**（K 至少为 1），K 可以大于 3。
- 顺序不对、从中间某列开始，或列出空列表，都会失败。例如 `CREATE TABLE t (a INT, b INT) DUPLICATE KEY (b)` 返回 `DUPLICATE KEY must match the first K columns in definition order`。
- 列出的每一列都必须是允许用作排序键的类型。

上面失败的 `orders` 表显式指定 `DUPLICATE KEY (id)` 即可建表：

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);
```

也可以列出前两列：

```sql
CREATE TABLE orders2 (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id, name);
```

需要超过 3 列作为排序键时，显式列出：

```sql
CREATE TABLE k_explicit4 (a INT, b VARCHAR(8), c DATE, d INT, e STRING)
DUPLICATE KEY (a, b, c, d);
```

## 4. DISTRIBUTED BY 与分桶

表的数据按 bucket（分桶）分布。

- 省略 `DISTRIBUTED BY`，或写 `DISTRIBUTED BY RANDOM` 时，使用随机分布。
- `DISTRIBUTED BY HASH (列名 [, ...])` 按指定列的哈希值分布。列必须存在，且不能重复。
- 省略 `BUCKETS` 时，分桶数默认为**服务端可用的 CPU 核数**；取不到核数时为 1。因此同一条建表语句在不同机器上得到的默认分桶数可能不同。
- `BUCKETS` 可以单独写，也可以跟在 `DISTRIBUTED BY` 后面。数量必须是 1 到 4294967295 之间的整数，否则返回 `BUCKETS must be a positive 32-bit integer`。

```sql
CREATE TABLE d_hash (a INT, b INT) DISTRIBUTED BY HASH (b, a) BUCKETS 4;
SHOW CREATE TABLE d_hash;
```

```text
CREATE TABLE `d_hash` (
  `a` INT,
  `b` INT
)
DUPLICATE KEY (`a`, `b`)
DISTRIBUTED BY HASH (`b`, `a`) BUCKETS 4
PROPERTIES ("orientation"="column")
```

只写 `BUCKETS` 时，分布方式仍是随机分布：

```sql
CREATE TABLE d_buckets (a INT) BUCKETS 3;
```

## 5. PROPERTIES

当前 `PROPERTIES` 只识别 `orientation` 一个属性，取值不区分大小写：

| 取值 | 含义 | 当前读写 |
| --- | --- | --- |
| `"column"` | 列存 | 明细表可以读写；主键 / 唯一键表不能读写 |
| `"row"` | 行存 | 主键 / 唯一键表可以读写；明细表不能读写 |
| `"hybrid"` | 行列混存 | 不能读写 |

- 省略 `PROPERTIES` 时，明细表默认为 `column`；`PRIMARY KEY` 和 `UNIQUE KEY` 表默认为 `row`。
- 写了其它属性名时返回 `unknown table property '<名称>'`。
- 属性名和值都要加引号，单引号或双引号都可以。

```sql
CREATE TABLE p_col (a INT) PROPERTIES ("orientation" = "column");
```

`SHOW CREATE TABLE` 总会输出 `PROPERTIES ("orientation"=...)`，显示表实际使用的值。

## 6. 查看表

```sql
SHOW TABLES;
DESC orders;
SHOW CREATE TABLE orders;
```

`DESC`（以及 `DESCRIBE`、`SHOW [FULL] COLUMNS`）列出列名、类型、是否可空等信息，排序键列在 `Key` 一栏显示 `MUL`。

## 7. 修改与删除表

- `ALTER TABLE` 支持 `ADD [COLUMN]` 和 `DROP [COLUMN]`（可带 `IF NOT EXISTS` / `IF EXISTS`，以及 `FIRST` / `AFTER`），只修改元数据。其它 `ALTER TABLE` 操作返回不支持。
- `TRUNCATE TABLE 表名` 清空表中的数据，保留表定义。
- `DROP TABLE [IF EXISTS] 表名` 删除表。

## 常见问题

- **建表报 `... cannot be used in DUPLICATE KEY`：** 默认排序键的前几列中有不能用作排序键的类型。显式写出 `DUPLICATE KEY`，只列出前面类型允许的列，或调整列的顺序，把这类列放到第 4 列之后。
- **建表报 `DUPLICATE KEY must match the first K columns in definition order`：** 显式列出的排序键不是按定义顺序排列的前 K 列。
- **建表报 `no database selected`：** 先执行 `USE 库名`，或写成 `库名.表名`。
- **写入或查询报 1235：** 表不是明细列存表，也不是主键 / 唯一键行存表，见第 1 节的表。

## 相关参考

- [快速开始](./quick-start.md)
- [导入数据](./data-loading.md)
- [术语表](../glossary.md)
