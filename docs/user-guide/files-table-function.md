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

本文面向阶段 0，软件尚未发布。

> **本版本尚未提供。** 下面的语法与参数是本里程碑（M6 P0）的计划表面。当前 `main`（`6b9d84e97d609d96e9d7d9e2448f114644ea4dc6`）没有注册名为 `FILES` 的表函数，SQL 层也没有为该形态提供专用解析。示例配置中的 `storage.files_allowed_dirs` 尚未写入 `StorageConfig`，白名单不会生效。请不要把下列语句当作已经可以执行的功能。

## 你将完成什么

了解计划中的 `FILES()` 语法、参数、格式、路径限制与本里程碑边界。实现落地后，可以用一条 `INSERT ... SELECT` 从本地文件导入表。

## 计划语法

```sql
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet');
```

也可以列出目标列：

```sql
INSERT INTO t (id, name, amount)
SELECT * FROM FILES('path'='/data/orders/*.csv', 'format'='csv');
```

一条 `INSERT ... SELECT * FROM FILES(...)` 计划对应一个导入事务、一次提交。

当前已经可用的是不经过 `FILES()` 的 `INSERT ... VALUES` 与 `INSERT ... SELECT`（从已有表或查询读取），见 [导入数据](./data-loading.md)。

`INSERT ... WITH LABEL` **不在本里程碑提供**。

## 计划参数与格式

本阶段必须提供 `path` 与 `format`。

| 参数 | 计划含义 |
| --- | --- |
| `path` | 文件路径。计划支持 `*` 通配。本里程碑只读**本地白名单**路径，见下文。 |
| `format` | 本里程碑按已定决策纳入 `parquet`、`csv`、`json`、`ndjson`。JSON / NDJSON 与 Stream Load 共用解码。这是里程碑验收范围，**并不表示当前 `main` 已经实现**。实现第一刀可以先打通 CSV / Parquet，不把 JSON 当作开工阻塞。 |
| `column_separator` | CSV 列分隔符（与 Stream Load 共用时，设计默认值为制表符）。 |
| `skip_header` | 跳过 CSV 头部行数。 |
| `enclose` / `escape` | CSV 包围符与转义符。 |
| `read_json_by_line` | 与 Stream Load 共用的按行 JSON 选项；`format='ndjson'` 时的具体写法以实现为准。 |

后三项在设计中标为建议，并计划与 Stream Load 共用解码选项；实现若有出入，以实现为准。

## 路径与权限

本里程碑计划只允许读取 `storage.files_allowed_dirs` 白名单中的本地目录。路径须先规范化（解析 `..` 与符号链接），再做前缀检查；白名单外拒绝。示例配置中该键默认值为空列表，**空白名单会拒绝所有路径**，下文示例中的目录必须先加入 `storage.files_allowed_dirs` 才能读取。该键目前尚未写入 `StorageConfig`，因此既不存在「默认允许读任意本地文件」的已发布行为，也不能靠写入该配置项开放路径。

**读取对象存储路径，以及外部凭证 / Secret，不在本里程碑提供。**

把 `FILES()` 的结果写入表时，权限与其它 `INSERT` 相同。更细的对象权限模型不在本文范围。

## 计划限制

- 只写入明细（Duplicate）、列存表。对未实现的唯一键表、主键表执行 `INSERT ... FILES()` 时，必须明确报错（经 MySQL 协议时为 1235 / 42000），不得按明细表静默追加。
- 主键 / 唯一键表上的按键写入属于后续阶段，不在本里程碑。
- `INSERT ... VALUES` / 从已有表的 `INSERT ... SELECT` 遇到类型转换失败时，设计建议整句失败，不受 Stream Load 的 `strict_mode` 影响。`INSERT ... FROM FILES()` 是否提供类似的会话变量尚未对齐，本文不预先规定。
- 该语句计划同时占用一个查询名额和一个导入名额（`max_concurrent_queries` 与 `max_concurrent_loads`）。
- Parquet 只通过 `FILES()` 导入，不走 Stream Load。

## 计划中的示例

下面的语句展示计划表面，**当前执行不会按文件导入**。示例中的目录 `/var/lib/ferrolap/inbox` 必须先加入 `storage.files_allowed_dirs`；白名单为空时所有路径都会被拒绝。

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
);

INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.parquet',
  'format'='parquet'
);
```

CSV：

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv',
  'column_separator'=',',
  'skip_header'='1'
);
```

JSON / NDJSON 的写法以实现落地为准。下面只表明本里程碑验收将纳入这些格式，不是当前可用的语句：

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.ndjson',
  'format'='ndjson'
);
```

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [HTTP 入口](./http-interfaces.md)
