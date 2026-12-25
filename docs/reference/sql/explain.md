---
title: EXPLAIN 参考
lang: zh
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# EXPLAIN 参考

English: [EXPLAIN Reference](explain.en.md)

`EXPLAIN` 显示查询的执行计划。本文以 `crates/ferrolap-query/src/lib.rs` 和 `crates/ferrolap-sql/src/lib.rs` 的行为为准。`EXPLAIN` 的状态为「main 上已合入，尚未发布」。

## 1. 支持的形式

```sql
EXPLAIN SELECT ...;
EXPLAIN ANALYZE SELECT ...;
EXPLAIN VERBOSE SELECT ...;
EXPLAIN ANALYZE VERBOSE SELECT ...;
```

| 形式 | 行为 |
| --- | --- |
| `EXPLAIN SELECT ...` | 返回逻辑计划和物理计划，不执行查询 |
| `EXPLAIN ANALYZE SELECT ...` | 执行查询，返回带执行指标（`metrics=[...]`）的物理计划 |
| `EXPLAIN VERBOSE SELECT ...` | 返回初始逻辑计划、每个优化步骤之后的逻辑计划和物理计划；计划没有变化的步骤显示 `SAME TEXT AS ABOVE` |
| `EXPLAIN ANALYZE VERBOSE SELECT ...` | 执行查询，返回 `Plan with Metrics` 和 `Plan with Full Metrics` |
| `DESCRIBE SELECT ...`、`DESC SELECT ...` | 不返回执行计划，而是返回查询结果的列信息，列为 `column_name`、`data_type`、`is_nullable` |

`SELECT` 前可以带 `WITH`，查询也可以用括号括起来，例如 `EXPLAIN (SELECT k FROM t)`。

## 2. 输出

结果有两列，都是字符串：

| 列 | 含义 |
| --- | --- |
| `plan_type` | 计划的种类，例如 `logical_plan`、`physical_plan`、`Plan with Metrics` |
| `plan` | 计划文本；一个计划跨多行时，后续行的 `plan_type` 为空 |

```text
+---------------+-------------------------------------------------------------------------------------------------------+
| plan_type     | plan                                                                                                  |
+---------------+-------------------------------------------------------------------------------------------------------+
| logical_plan  | Filter: t.k = Int32(1)                                                                                |
|               |   TableScan: t projection=[k], partial_filters=[t.k = Int32(1)]                                       |
| physical_plan | FilterExec: k@0 = 1                                                                                   |
|               |   RepartitionExec: partitioning=RoundRobinBatch(8), input_partitions=1                                |
|               |     StorageScanExec: manifests=1/1, files=1/1, bytes=776/776, scan_limit=none, pushdown=[Unsupported] |
|               |       StreamingTableExec: partition_sizes=1, projection=[k]                                           |
+---------------+-------------------------------------------------------------------------------------------------------+
```

物理计划中的 `StorageScanExec` 会显示 Manifest 和数据文件的扫描数量，以及 `pushdown` 信息。计划输出中的一些差异见[兼容性差异清单](../compatibility-differences.md)「执行计划（EXPLAIN）」一节。

## 3. 不支持的形式与错误

| 语句 | 错误码 / SQLSTATE | 消息 |
| --- | --- | --- |
| `EXPLAIN INSERT ...`、`EXPLAIN UPDATE ...`、`EXPLAIN DELETE ...`、`EXPLAIN REPLACE INTO ...`、`EXPLAIN SHOW ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |
| `EXPLAIN FORMAT JSON SELECT ...`、`EXPLAIN FORMAT TREE SELECT ...` | 1105 / HY000 | `Invalid or Unsupported Configuration: Invalid explain format. Expected 'indent', 'tree', 'pgjson' or 'graphviz'. Got 'FORMAT JSON'` |
| `EXPLAIN FORMAT INDENT SELECT ...` | 1064 / 42000 | `sql parser error: Expected: fileformat, found: INDENT at Line: 1, Column: 16` |
| `EXPLAIN TABLE t` | 1064 / 42000 | `sql parser error: Expected: end of statement, found: t at Line: 1, Column: 15` |
| `EXPLAIN EXPLAIN SELECT ...` | 1064 / 42000 | `sql parser error: Explain must be root of the plan` |
| `EXPLAIN SELECT` 的表不存在 | 1146 / 42S02 | `table 'd.nope' not found` |

## 4. 已知缺陷：EXPLAIN 后接 DDL 会被执行

`EXPLAIN` 后面直接跟 DDL 时，`EXPLAIN` 不起作用，后面的 DDL 会被实际执行，并返回与普通 DDL 相同的成功结果，不返回计划，也不报错。这是已知缺陷，见 [#274](https://github.com/ferrolap/ferrolap/issues/274)。`EXPLAIN` 不应产生任何副作用。

- `EXPLAIN CREATE TABLE u (a INT)` 会创建表 `u`。
- `EXPLAIN DROP TABLE t` 会删除表 `t`，表中数据随之丢失。
- `EXPLAIN TRUNCATE TABLE t` 会清空表 `t` 的数据。
- `EXPLAIN ALTER TABLE ...`、`EXPLAIN CREATE DATABASE ...`、`EXPLAIN DROP DATABASE ...`、`EXPLAIN CREATE VIEW ...`、`EXPLAIN DROP VIEW ...`、`EXPLAIN CREATE EXTERNAL CATALOG ...`、`EXPLAIN DROP EXTERNAL CATALOG ...`、`EXPLAIN ADMIN COMPACT TABLE ...` 同样会执行后面的 DDL。
- 小写的 `explain drop table t`，以及 `EXPLAIN` 与 DDL 之间有注释（如 `EXPLAIN /* c */ DROP TABLE t`）时，也会执行。
- 带 `ANALYZE` 或 `VERBOSE` 时不执行，返回 1235 / 42000，消息为 `nested Ferrolap DDL is unsupported in M2`，例如 `EXPLAIN ANALYZE CREATE TABLE v (a INT)`。

因此，在缺陷修复前，不要用 `EXPLAIN` 来查看 DDL，以免误改数据或结构。

缺陷修复后，`EXPLAIN` 后接 DDL 将返回 1235 / 42000，不执行后面的 DDL。

## 相关参考

- [DML 参考](dml.md)第 8.3 节
- [DDL 参考](ddl.md)
- [错误码汇总](../error-codes.md)
- [兼容性差异清单](../compatibility-differences.md)
