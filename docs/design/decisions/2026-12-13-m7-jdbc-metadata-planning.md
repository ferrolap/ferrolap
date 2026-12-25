# 决策：M7 Connector/J `DatabaseMetaData` 大小写匹配之后的规划失败

> **状态**：已决（架构师裁定）
> **日期**：2026-12-13
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地提交 `8fbed6392f26e69a700338d3f4fa193efe762a12`，分支 `m7-jdbc-database-metadata-case-retest`。该提交的父提交是大小写实现 `61f11f2fc6961342c7b97d7965d6556a7538b912`。探测记录在 `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/RESULTS.zh.md` 与 `CAPTURE.zh.md`。语句原文以同目录 `capture-events.jsonl` 为准。
> **写入位置**：`docs/design/query-engine.md` §3.4。
> **范围**：只裁定大小写匹配落地后，`getTables` 的 `HAVING` 规划失败，以及 `getColumns` 的 `LOCATE` 规划失败，并说明同一条 `getColumns` 语句中尚未执行到的语法是否纳入。不改生产代码。不裁定 `ALTER TABLE ADD/DROP COLUMN`。这不是图形客户端验收。

## 探测事实

新的 `ferrolapd` 从 `61f11f2` 构建，sha256 `a83faedf22b563154e8ad7b2913ce6bc92bdadca241d5ec01ed3a7c1cd7565d6`。上一轮的 1049 / 42000 `database 'INFORMATION_SCHEMA' not found` 没有再出现。驱动仍发出大写 `INFORMATION_SCHEMA.TABLES`、`INFORMATION_SCHEMA.COLUMNS`、`INFORMATION_SCHEMA.SCHEMATA`。8.4.0 和 9.7.0 都是 2 个调用未抛错、4 个调用报 1210。`getTables` 和 `getColumns` 的成功结果还没有拿到。「未抛错」没有另做语义断言。

`RESULTS.zh.md` 的环境表把「父提交」写成 `f6fd585fe884049482adb34c7153977a5968c72a`。那是大小写实现 `61f11f2` 的父提交。测试提交 `8fbed63` 自己的父提交是 `61f11f2`。

`getTables` 的错误是：

`1210/HY000 Error during planning: HAVING clause references: information_schema.tables.TABLE_TYPE IN (...) must appear in the GROUP BY clause or be used in an aggregate function`

抓包原文没有 `GROUP BY`。`TABLE_TYPE` 同时是源列名和 SELECT 别名。别名是把 `BASE TABLE` 映射成 `TABLE` 或 `SYSTEM TABLE` 的 `CASE`。

8.4.0 用户库语句：

```sql
SELECT TABLE_SCHEMA AS TABLE_CAT, NULL AS TABLE_SCHEM, TABLE_NAME, CASE WHEN TABLE_TYPE='BASE TABLE' THEN CASE WHEN TABLE_SCHEMA = 'mysql' OR TABLE_SCHEMA = 'performance_schema' THEN 'SYSTEM TABLE' ELSE 'TABLE' END WHEN TABLE_TYPE='TEMPORARY' THEN 'LOCAL_TEMPORARY' ELSE TABLE_TYPE END AS TABLE_TYPE, TABLE_COMMENT AS REMARKS, NULL AS TYPE_CAT, NULL AS TYPE_SCHEM, NULL AS TYPE_NAME, NULL AS SELF_REFERENCING_COL_NAME, NULL AS REF_GENERATION FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME LIKE '%' HAVING TABLE_TYPE IN ('TABLE',null,null,null,null) ORDER BY TABLE_TYPE, TABLE_SCHEMA, TABLE_NAME
```

8.4.0 对 `information_schema` 的语句把表名条件写成 `TABLE_NAME = 'columns'`，`HAVING` 列表为 `'VIEW','SYSTEM TABLE','TABLE'`。`CAPTURE.zh.md` 把这一处写成 `TABLE_NAME LIKE 'columns'`，与抓包原文不符，以抓包为准。9.7.0 同类，`CASE` 里多了 `TABLE_SCHEMA = 'sys'`。

错误信息中的表达式是源列 `information_schema.tables.TABLE_TYPE` 上的 `IN`，不是别名上的 `CASE`。当前标识符改写在 `HAVING` 中会优先匹配 SELECT 别名，但只把引用改写成别名的定义写法。别名与源列同名时写法不变，随后的规划仍把未限定的 `TABLE_TYPE` 绑到源列。

源列取值是：用户表为 `BASE TABLE`，三张虚拟视图为 `SYSTEM VIEW`。用户库这次的 `HAVING` 列表是 `'TABLE'` 加若干 `NULL`。`information_schema` 这次的列表是 `'VIEW','SYSTEM TABLE','TABLE'` 加 `NULL`。

`getColumns` 的错误是：

`1210/HY000 Error during planning: Invalid function 'locate'`

语句使用 `LOCATE`、`IF`、`CONCAT`、`UPPER`。抓包中的 `LOCATE` 全部是两参数，例如 `LOCATE('UNSIGNED', UPPER(COLUMN_TYPE))` 和 `LOCATE('(1)', COLUMN_TYPE)`。9.7.0 还写了 `IS_NULLABLE COLLATE utf8mb4_general_ci` 和 `EXTRA COLLATE utf8mb4_general_ci LIKE ...`。当前错误停在 `locate`，后面的函数和 `COLLATE` 是否也能执行，这次没有看到。

## 决定

### 1. `HAVING` 中未限定的 `TABLE_TYPE` 按 SELECT 别名解释

当 SELECT 列表存在别名 `TABLE_TYPE` 时，`HAVING` 中未限定的 `TABLE_TYPE` 按该别名解释，即按那个 `CASE` 的结果过滤。不按源列 `information_schema.tables.TABLE_TYPE` 解释。

理由：别名把用户表的 `BASE TABLE` 映射为 `TABLE`。`HAVING` 列表要的是 `TABLE`、`VIEW`、`SYSTEM TABLE`，这些是别名映射后的取值，不是源列取值。若按源列解释，即使用户库语句通过了规划，`BASE TABLE` 也不在 `'TABLE'` 列表中，用户表会被滤掉。错误信息已经表明当前规划绑定的是源列。

限定名，例如 `information_schema.tables.TABLE_TYPE`，仍指源列。`WHERE` 中的 `TABLE_TYPE` 仍指源列。`GROUP BY` 继续按现有规则优先匹配输入列，本条不改 `GROUP BY`。

同一语句的 `ORDER BY TABLE_TYPE` 也是未限定名称，并且与该别名同名。它按同一别名解释，避免过滤按别名、排序按源列。

### 2. 没有 `GROUP BY` 时，这种 `HAVING` 作为行过滤

这些语句没有 `GROUP BY`，也没有聚合。`HAVING` 作为投影之后的行过滤生效，不因为缺少 `GROUP BY` 而返回规划错误。

`IN` 列表中的 `NULL` 不使语句失败。某一行的别名值等于列表中的非空项时保留；否则不保留。

### 3. `LOCATE` 的兼容范围是抓包中的两参数形式

本次要求支持两参数 `LOCATE(substr, str)`：

- 第一个参数是要查找的子串，第二个参数是被搜索的字符串。
- 返回第一次出现的位置，按字符计数，从 1 开始。
- 未找到时返回 0。
- 任一参数为 NULL 时返回 NULL。
- 子串为空、且被搜索的字符串不是 NULL 时返回 1。
- 函数名大小写不敏感，`LOCATE` 与 `locate` 相同。
- 比较按字节进行。抓包中的子串是 `'ZEROFILL'`、`'UNSIGNED'`、`'(1)'`、`'SET'`、`'ENUM'`，被搜索值是类型名或 `COLUMN_TYPE`。

已有的子串位置函数参数顺序与此相反，并且没有以 `locate` 注册，所以不能只加一个同名别名而不交换参数。

三参数 `LOCATE(substr, str, pos)` 没有出现在这次抓包中。本次不要求实现三参数形式，也不把它定为不支持。

### 4. 同一条 `getColumns` 语句中尚未执行到的语法纳入本次裁定

纳入，但只覆盖抓包已经出现的写法。只补 `LOCATE` 会让失败点移到同一条语句的后续语法，不能说明 `getColumns` 已经可以规划。

- `IF`：已注册为三参数条件函数。这些语句继续使用现有语义。8.4.0 用 `CASE` 表达的同类条件不另定规则。
- `CONCAT`、`UPPER`：当前构建已启用对应字符串函数。这些语句要求它们能够规划并执行。不借这次扩展其他字符串函数，也不改它们已有的 NULL 语义。
- `COLLATE utf8mb4_general_ci`：9.7.0 把它写在 `IS_NULLABLE` 的等值比较和 `EXTRA` 的 `LIKE` 上。表达式上的这一 `COLLATE` 必须被接受，不能落到不支持的语法节点。该校对规则下，比较对 ASCII 字母大小写不敏感。当前 `IS_NULLABLE` 为 `YES` 或 `NO`，`EXTRA` 为空串，抓包字面量与这些写法一致，因此对本轮语句，大小写不敏感比较与按字节比较的结果相同。其他校对规则名称本次不纳入，未纳入的名称仍可报错。
- 没有 `COLLATE` 的谓词字符串，包括 `TABLE_SCHEMA = 'information_schema'`，不因本条改成大小写不敏感。

### 5. 虚拟视图的 `TABLE_TYPE` 不在本次改动

`information_schema.tables` 中，三张虚拟视图自身的 `TABLE_TYPE` 为 `SYSTEM VIEW`。别名 `CASE` 的 `ELSE` 分支返回源列值，所以别名结果仍是 `SYSTEM VIEW`。`information_schema` 那次 `getTables` 的 `HAVING` 列表是 `'VIEW','SYSTEM TABLE','TABLE'`，不包含 `SYSTEM VIEW`。

因此，按别名完成过滤之后，这次 `information_schema` 的 `getTables` 仍可能返回 0 行。本裁定不把 `SYSTEM VIEW` 改成 `VIEW`，也不改用户指南中已经写明的 `SYSTEM VIEW`。若后续要把该调用的结果定为必须返回 `columns`，需要另一次裁定。规划不再报 1210，不等于这个调用已经返回了预期的表元数据。

## 对实现和测试的要求

实现落地时：

- 当 `HAVING` 或 `ORDER BY` 中的未限定名称命中 SELECT 别名，并且该别名与输入列同名时，按别名表达式求值。只把名称改写成别名的定义写法不够。
- 没有 `GROUP BY`、也没有聚合时，允许 `HAVING` 作为行过滤，不再要求被引用的列出现在 `GROUP BY` 中或用于聚合。
- 提供两参数 `LOCATE`，参数顺序和返回值按第 3 条。
- 接受表达式上的 `COLLATE utf8mb4_general_ci`，并按第 4 条比较。
- 不改虚拟视图的 `TABLE_TYPE`，不改生产代码，不实现 `ALTER TABLE ADD/DROP COLUMN`。

测试至少覆盖：

- 重放抓包中的四条 `getTables` 语句和四条 `getColumns` 语句。规划不得再因 `HAVING` 引用 `TABLE_TYPE` 或 `Invalid function 'locate'` 失败。9.7.0 的 `getColumns` 不得再因 `COLLATE utf8mb4_general_ci` 失败。
- 用户库 `m7_jdbc_metadata` 的 `getTables` 语句应成功，并返回 `orders`，其结果中的 `TABLE_TYPE` 为别名值 `TABLE`，不是源列值 `BASE TABLE`。
- 另写对照：`WHERE TABLE_TYPE = 'BASE TABLE'` 仍按源列匹配用户表。没有同名别名时，`HAVING` 中的源列仍按源列过滤。
- 没有 `GROUP BY` 的 `HAVING` 别名过滤应保留别名值为 `TABLE` 的行，并去掉别名值不是列表非空项的行。
- `LOCATE`：能找到时返回 1 起始位置；找不到返回 0；参数顺序与「先子串、后被搜索字符串」一致；NULL 参数返回 NULL；空子串返回 1。
- `information_schema` 的 `getTables` 语句若成功执行但返回 0 行，按第 5 条记录，不把它写成已经返回 `columns`。
- 不把 Connector/J `DatabaseMetaData` 记为全部通过，不把图形客户端记为通过。

## 不做的事

- 不改生产代码。
- 不提交、不推送、不开 PR、不开 CI。
- 不裁定 `ALTER TABLE ADD/DROP COLUMN`。
- 不改虚拟视图的 `TABLE_TYPE = 'SYSTEM VIEW'`。
- 不要求三参数 `LOCATE`。
- 不把这次重测记为 `getTables` 或 `getColumns` 已经成功。
