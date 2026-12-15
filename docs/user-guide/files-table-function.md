---
title: 用 FILES() 从表函数导入
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: 2026-12-04
---

# 用 FILES() 从表函数导入

本文面向阶段 0，软件尚未发布。下面只写当前已经可以执行的行为，以及明确尚未提供的部分。

## 你将完成什么

用一条 `INSERT ... SELECT` 把一个本地 CSV 或 Parquet 文件写入表。也可以直接 `SELECT` 这个文件，不写入表。

## 当前语法

```sql
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet');
```

`format` 大小写不敏感。`path` 与 `format` 都要写，顺序不限。也可以先选出文件里的行：

```sql
SELECT column_1, column_2
FROM FILES('path'='/var/lib/ferrolap/inbox/orders.csv', 'format'='csv');
```

一条 `INSERT ... SELECT ... FROM FILES(...)` 是一次导入、一次提交，走现有的 `INSERT ... SELECT`。不经过 `FILES()` 的 `INSERT ... VALUES` 与 `INSERT ... SELECT` 仍然可用，见 [导入数据](./data-loading.md)。

`INSERT ... WITH LABEL` **尚未提供**。

## 当前参数

必须提供 `path` 和 `format`。

| 参数 | 当前行为 |
| --- | --- |
| `path` | 一个本地文件。先做路径检查，再规范化（解析 `..` 与符号链接），然后对照白名单。 |
| `format` | `csv` 或 `parquet`。其它值（包括 `json`、`ndjson`）会失败。 |
| `column_separator` | 仅 `format='csv'`。省略时分隔符是制表符 `\t`。显式传入时，一个字面字节、`\t`，或 `\xNN`（两个十六进制数字）各表示一个字节。结果不是恰好一个字节时失败，消息为 `FILES() column_separator must be exactly one byte`。 |

`format='csv'` 时，第一行是数据，不会被当成表头跳过。未写表头时，列名为 `column_1`、`column_2`，依此类推。

下列能力 **尚未提供**。写进语句里不会被忽略：未知参数返回 `FILES() argument '<name>' is not supported`。

- 通配：SQL 路径里的 `*`、`?`、`[` 返回 `FILES() does not support glob patterns`。本片不按通配展开目录。
- URL 与对象存储路径（例如 `s3://`、`http://`）返回 `FILES() does not support URL schemes`。
- `skip_header`、`enclose`、`escape`。
- JSON / NDJSON。`format='json'` 与 `format='ndjson'` 返回 `FILES() format '<format>' is not supported`。数据接入 P-5 仍把 JSON / NDJSON 列为 M6 验收项，只是这一片还没有实现，不要当成已经可以导入。
- `read_json_by_line` 与 `INSERT ... WITH LABEL`。

## 路径与白名单

读取前必须配置 `storage.files_allowed_dirs`，列出允许的本地目录。默认是空列表。空列表时 `FILES()` 被拒绝，消息为：

```text
FILES() is disabled because storage.files_allowed_dirs is empty
```

配置项里的条目必须是本地目录路径。空字符串、URL，或含 `*`、`?`、`[` 的条目，进程启动校验失败，消息为：

```text
storage.files_allowed_dirs entries must be local directories
```

语句里的路径按下面的顺序处理：

1. 拒绝 URL，以及 SQL 路径文本中的通配符。
2. 规范化路径，解析 `..` 和符号链接。
3. 规范化后的文件必须落在某个已规范化的白名单目录里面，按目录边界比较。`/allowed-evil` 不算在 `/allowed` 里面。指向白名单外的符号链接会被拒绝。

文件不存在时消息为 `FILES() path not found`。路径是目录时消息为 `FILES() path must be a file`。落在白名单外时消息为 `FILES() path is outside storage.files_allowed_dirs`。

规范化之后，按这一个文件打开。文件名本身含有 `*`、`?` 或 `[` 时，只读该文件，不会把父目录里的其它文件列出来。安全文件名的符号链接若指向这样的文件，也只读该目标文件。

**读取对象存储路径，以及外部凭证 / Secret，尚未提供。**

把 `FILES()` 的结果写入表时，权限与其它 `INSERT` 相同。

## 当前限制

- 只写入明细（Duplicate）、列存表。对未实现的唯一键表、主键表执行 `INSERT ... FILES()` 时返回 `Unsupported`（协议错误码 1235 / 42000），消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`。不会按明细表静默追加。
- 主键 / 唯一键表上的按键写入属于后续阶段。
- `INSERT ... FROM FILES()` 没有单独的 strict 会话变量。
- 该语句同时占用一个查询名额和一个导入名额（`max_concurrent_queries` 与 `max_concurrent_loads`）。
- Parquet 只通过 `FILES()` 导入，不走 Stream Load。

## 示例

先把目录写入配置，再启动进程：

```toml
[storage]
files_allowed_dirs = ["/var/lib/ferrolap/inbox"]
```

CSV 文件没有表头，列之间是制表符：

```text
1001	widget	12.50
1002	gadget	3.00
```

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);

INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv'
);
```

显式写出默认分隔符，效果相同：

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv',
  'column_separator'='\t'
);
```

逗号分隔的文件要写上 `column_separator`。`'\x2c'` 也是逗号：

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders-comma.csv',
  'format'='csv',
  'column_separator'=','
);
```

Parquet：

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.parquet',
  'format'='parquet'
);
```

不要写成下面这样。这些语句当前都会失败：

```sql
-- 通配、skip_header、JSON 都尚未提供
SELECT * FROM FILES('path'='/var/lib/ferrolap/inbox/*.csv', 'format'='csv');
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv',
  'skip_header'='1'
);
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.ndjson',
  'format'='ndjson'
);
```

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [HTTP 入口](./http-interfaces.md)
