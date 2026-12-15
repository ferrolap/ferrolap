# 决策：M7 规划实现后 `information_schema` 的 `getTables` 返回 0 行

> **状态**：已决（架构师裁定）
> **日期**：2026-12-13
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地重测提交 `e007ebf1fdd0da0b534c2750b0564d3c2e7868bf`，分支 `m7-jdbc-database-metadata-planning-retest`。该提交的父提交是规划实现 `2d03bcb672f0edfe430baa5f56347b4c3047e6da`。探测记录在 `/workspace/ferrolap-m7-jdbc-database-metadata-planning-retest-logs/RESULTS.zh.md` 与 `CAPTURE.zh.md`。语句原文以同目录 `capture-events.jsonl` 为准。
> **写入位置**：`docs/design/query-engine.md` §3.4。
> **范围**：只裁定规划实现后，`information_schema` 的 `getTables` 返回 0 行是否必须改为返回 `columns`，以及若必须返回，改哪一处 `TABLE_TYPE`。不改生产代码。不裁定 `ALTER TABLE ADD/DROP COLUMN`。这不是图形客户端验收。

## 探测事实

重测提交 `e007ebf` 的父提交是规划实现 `2d03bcb`。构建来源提交是 `2d03bcb`。本轮 `ferrolapd` 的 sha256 是 `f46dccf83970ae1a20eec912acd52da3346cece971379d536d443d55728f06a4`。

Connector/J 8.4.0 和 9.7.0 的客户端结果相同，六个调用都没有抛 `SQLException`。「未抛错」只表示没有抛出该异常，不表示语义验收通过。

- 用户库 `m7_jdbc_metadata` 的 `getTables` 返回 1 行，`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`。
- `information_schema` 的 `getTables` 返回 0 行。两版抓包原文都是 `WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)`。条件是 `TABLE_NAME = 'columns'`，不是 `LIKE`。
- 探测后直连查询显示，`columns`、`schemata`、`tables` 的源列 `TABLE_TYPE` 都是 `SYSTEM VIEW`。套上驱动的 `CASE` 别名后，`columns` 的别名 `TABLE_TYPE` 仍是 `SYSTEM VIEW`。用户表 `orders` 的源列 `TABLE_TYPE` 是 `BASE TABLE`。
- 用户表 `orders` 的 `getColumns` 返回 3 行，`information_schema.columns` 的 `getColumns` 返回 22 行。尚未逐列比对。
- `getSchemas` 的 0 行来自驱动自身：8.4.0 在前后标记之间没有向服务端发 SQL；9.7.0 发出的是 `INFORMATION_SCHEMA.SCHEMATA WHERE FALSE`。这不是服务端漏返回。

上一份规划裁定 `docs/design/decisions/2026-12-13-m7-jdbc-metadata-planning.md` 第 5 条写明：不把虚拟视图的 `TABLE_TYPE` 从 `SYSTEM VIEW` 改成 `VIEW`；若后续要把这个 `getTables` 定为必须返回 `columns`，需要另一次裁定。用户指南 `docs/user-guide/connect.md` 仍写这三张虚拟表的 `TABLE_TYPE` 为 `SYSTEM VIEW`。当前会话测试 `jdbc_get_tables_information_schema_plans_and_may_return_zero_rows` 断言这两条抓包语句返回 0 行。该断言记录的是规划实现后的观察，不是本条的产品结论。

抓包中的别名表达式，8.4.0 为：

```sql
CASE WHEN TABLE_TYPE='BASE TABLE' THEN CASE WHEN TABLE_SCHEMA = 'mysql' OR TABLE_SCHEMA = 'performance_schema' THEN 'SYSTEM TABLE' ELSE 'TABLE' END WHEN TABLE_TYPE='TEMPORARY' THEN 'LOCAL_TEMPORARY' ELSE TABLE_TYPE END AS TABLE_TYPE
```

9.7.0 的 `CASE` 多了 `TABLE_SCHEMA = 'sys'`。`SYSTEM VIEW` 不匹配 `BASE TABLE`，也不匹配 `TEMPORARY`，因此走 `ELSE`，别名结果仍是源列值。

## 决定

### 1. 这次 `information_schema` 的 `getTables` 必须返回 `columns`

必须返回。0 行不能保留。

理由：该调用的表名条件是 `TABLE_NAME = 'columns'`，`HAVING` 的类型列表包含 `VIEW`。`columns` 是虚拟库中已经提供、并且可以直接查询的虚拟视图。同一轮探测里，对 `information_schema.columns` 的 `getColumns` 返回了 22 行，说明这个对象的列元数据已经能被读到。对象存在，按包含 `VIEW` 的类型列表列举时却得到 0 行，客户端会把它当成不存在。上一份规划裁定只是没有决定这个结果，并写明需要另一次裁定，不是决定保留 0 行。

`schemata` 和 `tables` 的源列 `TABLE_TYPE` 与 `columns` 相同。对这两张虚拟视图，若 `getTables` 用同样包含 `VIEW` 的类型列表并按名称匹配，也必须返回对应的一行，不能因为源列取值被滤掉。

### 2. 改源列 `TABLE_TYPE`，直接查询和用户指南一并改为 `VIEW`

把三张虚拟视图在 `information_schema.tables` 中的源列 `TABLE_TYPE` 从 `SYSTEM VIEW` 改为 `VIEW`。

不采用「只改驱动别名 `CASE` 能看到的取值」。别名是驱动发出的表达式，`ELSE` 分支返回源列。服务端若要让别名看到与源列不同的值，只能改源列，或者改写客户端语句。改写这一条驱动 `CASE` 会把兼容绑在当前语句形状上，直接查询仍然看到 `SYSTEM VIEW`，`WHERE TABLE_TYPE` 也仍然按源列过滤。

不采用在 `HAVING` 中把 `SYSTEM VIEW` 视为匹配 `VIEW`。过滤条件即使因此留下这一行，SELECT 返回的别名 `TABLE_TYPE` 仍是 `SYSTEM VIEW`。该调用请求的类型是 `VIEW`、`SYSTEM TABLE`、`TABLE`，返回值仍对不上。

源列改为 `VIEW` 之后，别名 `CASE` 的 `ELSE` 返回 `VIEW`，`HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',...)` 匹配这一行。返回给 `getTables` 的 `TABLE_TYPE` 为 `VIEW`。

直接查询 `information_schema.tables` 时，`columns`、`schemata`、`tables` 的 `TABLE_TYPE` 也是 `VIEW`，不再是 `SYSTEM VIEW`。不保留「直接查询仍为 `SYSTEM VIEW`、只有 `getTables` 别名变成 `VIEW`」的两套取值。

用户表的源列 `TABLE_TYPE` 仍为 `BASE TABLE`。用户库 `m7_jdbc_metadata` 的 `getTables` 仍返回 `orders`，别名 `TABLE_TYPE` 仍为 `TABLE`。

用户指南 `docs/user-guide/connect.md` 写着这三张虚拟表自身的 `TABLE_TYPE` 为 `SYSTEM VIEW`。实现落地时必须改成 `VIEW`。本裁定只写设计，现在不改用户指南。

### 3. 不保留 0 行

第 1 条已经要求返回 `columns`，因此不采用「0 行可以保留」。

### 4. 不把本轮结果写成客户端验收通过

六个调用没有抛 `SQLException`，加上本条要求 `information_schema` 的 `getTables` 返回 `columns`，都不等于 Connector/J、Go 驱动或图形客户端已经验收通过。`getColumns` 尚未逐列比对。`getSchemas` 的 0 行是驱动自身行为，不记为服务端漏返回，也不记为通过。

## 对实现和测试的要求

实现落地时：

- 把 `information_schema.tables` 中 `columns`、`schemata`、`tables` 的 `TABLE_TYPE` 从 `SYSTEM VIEW` 改为 `VIEW`。
- 不改写驱动发出的 `CASE`，不在 `HAVING` 中为 `SYSTEM VIEW` 增加与 `VIEW` 的等价匹配。
- 用户表的 `TABLE_TYPE` 保持 `BASE TABLE`。
- 同步修改 `docs/user-guide/connect.md`，把这三张虚拟表的 `TABLE_TYPE` 写成 `VIEW`。
- 不改 `ALTER TABLE ADD/DROP COLUMN`。

测试至少覆盖：

- 重放两版抓包中 `information_schema` 的 `getTables` 语句。语句成功执行，返回 1 行，`TABLE_NAME` 为 `columns`，结果中的 `TABLE_TYPE` 为 `VIEW`。现有断言 0 行的测试改为这一期望。
- 直接查询 `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'information_schema'` 返回 3 行，三张虚拟视图的 `TABLE_TYPE` 都是 `VIEW`。
- 用户库 `m7_jdbc_metadata` 的 `getTables` 仍返回 1 行 `orders`，别名 `TABLE_TYPE` 为 `TABLE`。
- 对照：`WHERE TABLE_TYPE = 'BASE TABLE'` 仍按源列匹配用户表；`WHERE TABLE_TYPE = 'VIEW'` 匹配这三张虚拟视图；`WHERE TABLE_TYPE = 'SYSTEM VIEW'` 不再匹配它们。
- 不把 Connector/J `DatabaseMetaData`、Go 驱动或图形客户端记为验收通过。

## 不做的事

- 不改生产代码。
- 不提交、不推送、不开 PR、不开 CI。
- 不裁定 `ALTER TABLE ADD/DROP COLUMN`。
- 现在不改用户指南；实现落地时再改。
- 不把 `getSchemas` 的 0 行当成服务端漏返回。
- 不把本轮结果写成 Connector/J、Go 驱动或图形客户端已经验收通过。
