---
title: EXPLAIN Reference
lang: en
source: explain.md
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# EXPLAIN Reference

中文：[EXPLAIN 参考](explain.md)

`EXPLAIN` shows the execution plan of a query. This page follows the behavior in `crates/ferrolap-query/src/lib.rs` and `crates/ferrolap-sql/src/lib.rs`. The status of `EXPLAIN` is "Merged to main, not yet released".

## 1. Supported forms

```sql
EXPLAIN SELECT ...;
EXPLAIN ANALYZE SELECT ...;
EXPLAIN VERBOSE SELECT ...;
EXPLAIN ANALYZE VERBOSE SELECT ...;
```

| Form | Behavior |
| --- | --- |
| `EXPLAIN SELECT ...` | Returns the logical plan and the physical plan without executing the query |
| `EXPLAIN ANALYZE SELECT ...` | Executes the query and returns the physical plan with execution metrics (`metrics=[...]`) |
| `EXPLAIN VERBOSE SELECT ...` | Returns the initial logical plan, the logical plan after each optimization step, and the physical plan; a step that does not change the plan shows `SAME TEXT AS ABOVE` |
| `EXPLAIN ANALYZE VERBOSE SELECT ...` | Executes the query and returns `Plan with Metrics` and `Plan with Full Metrics` |
| `DESCRIBE SELECT ...`, `DESC SELECT ...` | Does not return an execution plan; returns the columns of the query result, with the columns `column_name`, `data_type`, and `is_nullable` |

`SELECT` can be preceded by `WITH`, and the query can be enclosed in parentheses, for example `EXPLAIN (SELECT k FROM t)`.

## 2. Output

The result has two columns, both strings:

| Column | Meaning |
| --- | --- |
| `plan_type` | Kind of plan, for example `logical_plan`, `physical_plan`, or `Plan with Metrics` |
| `plan` | Plan text; when a plan spans several rows, `plan_type` is empty on the following rows |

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

In the physical plan, `StorageScanExec` shows how many manifests and data files are scanned, plus `pushdown` information. For some differences in plan output, see the "Execution plans (EXPLAIN)" section of [Compatibility Differences](../compatibility-differences.en.md).

## 3. Unsupported forms and errors

| Statement | Error code / SQLSTATE | Message |
| --- | --- | --- |
| `EXPLAIN INSERT ...`, `EXPLAIN UPDATE ...`, `EXPLAIN DELETE ...`, `EXPLAIN REPLACE INTO ...`, `EXPLAIN SHOW ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |
| `EXPLAIN FORMAT JSON SELECT ...`, `EXPLAIN FORMAT TREE SELECT ...` | 1105 / HY000 | `Invalid or Unsupported Configuration: Invalid explain format. Expected 'indent', 'tree', 'pgjson' or 'graphviz'. Got 'FORMAT JSON'` |
| `EXPLAIN FORMAT INDENT SELECT ...` | 1064 / 42000 | `sql parser error: Expected: fileformat, found: INDENT at Line: 1, Column: 16` |
| `EXPLAIN TABLE t` | 1064 / 42000 | `sql parser error: Expected: end of statement, found: t at Line: 1, Column: 15` |
| `EXPLAIN EXPLAIN SELECT ...` | 1064 / 42000 | `sql parser error: Explain must be root of the plan` |
| The table in `EXPLAIN SELECT` does not exist | 1146 / 42S02 | `table 'd.nope' not found` |

## 4. Known defect: DDL after EXPLAIN is executed

When `EXPLAIN` is directly followed by DDL, `EXPLAIN` has no effect: the DDL that follows is actually executed, and the statement returns the same success result as ordinary DDL, without returning a plan or an error. This is a known defect; see [#274](https://github.com/ferrolap/ferrolap/issues/274). `EXPLAIN` should not have any side effects.

- `EXPLAIN CREATE TABLE u (a INT)` creates the table `u`.
- `EXPLAIN DROP TABLE t` drops the table `t`, and the data in the table is lost.
- `EXPLAIN TRUNCATE TABLE t` clears the data in the table `t`.
- `EXPLAIN ALTER TABLE ...`, `EXPLAIN CREATE DATABASE ...`, `EXPLAIN DROP DATABASE ...`, `EXPLAIN CREATE VIEW ...`, `EXPLAIN DROP VIEW ...`, `EXPLAIN CREATE EXTERNAL CATALOG ...`, `EXPLAIN DROP EXTERNAL CATALOG ...`, and `EXPLAIN ADMIN COMPACT TABLE ...` likewise execute the DDL that follows.
- The lowercase form `explain drop table t`, and a comment between `EXPLAIN` and the DDL (such as `EXPLAIN /* c */ DROP TABLE t`), are executed as well.
- With `ANALYZE` or `VERBOSE`, the DDL is not executed; the statement returns 1235 / 42000 with the message `nested Ferrolap DDL is unsupported in M2`, for example `EXPLAIN ANALYZE CREATE TABLE v (a INT)`.

Therefore, until the defect is fixed, do not use `EXPLAIN` to inspect DDL, to avoid changing data or schema by mistake.

After the defect is fixed, `EXPLAIN` followed by DDL will return 1235 / 42000 and will not execute the DDL.

## Related references

- [DML Reference](dml.en.md), section 8.3
- [DDL Reference](ddl.en.md)
- [Error Code Summary](../error-codes.en.md)
- [Compatibility Differences](../compatibility-differences.en.md)
