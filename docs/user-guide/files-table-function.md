---
title: 用 FILES() 从表函数导入
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 用 FILES() 从表函数导入

本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。尚未实现、计划提供的能力标为「规划中」。

## 你将完成什么

用一条 `INSERT ... SELECT` 把一个本地 CSV、Parquet、JSON 或 NDJSON 文件写入表。也可以直接 `SELECT` 这个文件，不写入表。

## 当前语法

```sql
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='json');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='ndjson');
```

`format` 大小写不敏感。`path` 与 `format` 都要写，顺序不限。也可以先选出文件里的行：

```sql
SELECT column_1, column_2
FROM FILES('path'='/var/lib/ferrolap/inbox/orders.csv', 'format'='csv');
```

一条 `INSERT ... SELECT ... FROM FILES(...)` 是一次导入、一次提交，走现有的 `INSERT ... SELECT`。不经过 `FILES()` 的 `INSERT ... VALUES` 与 `INSERT ... SELECT` 仍然可用，见 [导入数据](./data-loading.md)。

`INSERT INTO ... WITH LABEL` 与 `SHOW LOAD` 状态为「main 上已合入，尚未发布」（#290，见 [DML 参考](../reference/sql/dml.md)第 8.4 节）。

## 当前参数

必须提供 `path` 和 `format`。

| 参数 | 当前行为 |
| --- | --- |
| `path` | 一个本地文件或单个 `s3://bucket/key` 对象路径（#289）。本地文件先做路径检查并规范化，再对照 `storage.files_allowed_dirs` 白名单。 |
| `format` | `csv`、`parquet`、`json` 或 `ndjson`。其它值会失败，消息为 `FILES() format '<format>' is not supported`。JSON / NDJSON 在 main 上已合入，尚未发布（#233）。 |
| `skip_header` | 仅 CSV。跳过文件开头的行数，规则与 Stream Load 同名请求头一致：去掉首尾空白后必须是非负整数。在 main 上已合入，尚未发布（#246）。 |
| `enclose` | 仅 CSV。包围符，单字节。与 `column_separator` 相同时失败，消息为 `FILES() enclose must differ from column_separator`。在 main 上已合入，尚未发布（#246）。 |
| `escape` | 仅 CSV。转义符，单字节。在 main 上已合入，尚未发布（#246）。 |
| `column_separator` | 仅 `format='csv'`。省略时分隔符是制表符 `\t`。显式传入时，一个字面字节、`\t`，或 `\xNN`（两个十六进制数字）各表示一个字节。结果不是恰好一个字节时失败，消息为 `FILES() column_separator must be exactly one byte`。 |
| `credential` | 仅 `s3://` 路径。引用经 `CREATE SECRET` 创建的 S3 Secret 名称（状态：「main 上已合入，尚未发布」，#289）。详见 [DDL 参考](../reference/sql/ddl.md)第 11 节。 |
| `endpoint`、`region`、`allow_http` | 仅 `s3://` 路径。可选覆盖 S3 端点、区域及是否允许明文 HTTP（#289）。 |

`format='csv'` 且未传 `skip_header` 时，第一行是数据，不会被当成表头跳过。未写表头时，列名为 `column_1`、`column_2`，依此类推。传入 `skip_header`、`enclose` 或 `escape` 中任意一个时，CSV 按 Stream Load 方言解码，各列均为可空文本。

JSON / NDJSON 的列名是对象键的并集，按首次出现的顺序排列，各列均为可空文本。

下列能力为**规划中**。写进语句里不会被忽略：未知参数返回 `FILES() argument '<name>' is not supported`。

- 通配：SQL 路径里的 `*`、`?`、`[` 返回 `FILES() does not support glob patterns`。当前不按通配展开目录。
- 非 `s3://` 的其它 URL 协议（例如 `http://`）返回 `FILES() does not support URL schemes`（`s3://` 状态为「main 上已合入，尚未发布」，#289）。
- `read_json_by_line`（`INSERT INTO ... WITH LABEL` 状态为「main 上已合入，尚未发布」，#290）。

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

1. 拒绝非 `s3://` 的 URL 协议，以及 SQL 路径文本中的通配符。
2. 规范化路径，解析 `..` 和符号链接。
3. 规范化后的文件必须落在某个已规范化的白名单目录里面，按目录边界比较。`/allowed-evil` 不算在 `/allowed` 里面。指向白名单外的符号链接会被拒绝。

文件不存在时消息为 `FILES() path not found`。路径是目录时消息为 `FILES() path must be a file`。落在白名单外时消息为 `FILES() path is outside storage.files_allowed_dirs`。

规范化之后，按这一个文件打开。文件名本身含有 `*`、`?` 或 `[` 时，只读该文件，不会把父目录里的其它文件列出来。安全文件名的符号链接若指向这样的文件，也只读该目标文件。

读取 `s3://` 对象存储路径与 S3 Secret 凭据（`CREATE SECRET` + `credential` 参数）状态为「main 上已合入，尚未发布」（#289）；`s3://` 路径不受本地 `storage.files_allowed_dirs` 白名单限制。

把 `FILES()` 的结果写入表时，权限与其它 `INSERT` 相同。

## 当前限制

- 可以写入明细（Duplicate）列存表，以及主键 / 唯一键行存表。主键 / 唯一键行表的写入在 main 上已合入，尚未发布（#198、#200、#222）。
- 明细表且 `orientation=row`、主键 / 唯一键表且 `orientation=column`，以及 `orientation=hybrid` 的写入会被拒绝（协议错误码 1235 / 42000），不会按明细表静默追加。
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

不要写成下面这样。这条语句当前会失败：

```sql
-- 通配为规划中，下面的语句会失败
SELECT * FROM FILES('path'='/var/lib/ferrolap/inbox/*.csv', 'format'='csv');
```

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [HTTP 入口](./http-interfaces.md)
