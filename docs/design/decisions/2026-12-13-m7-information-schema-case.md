# 决策：M7 `information_schema` 库名和视图名的大小写匹配

> **状态**：已决（架构师裁定）
> **日期**：2026-12-13
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地分支 `m7-jdbc-database-metadata`，HEAD `e78c08300e4010a1bdee9d47f2e6cef8059fa0f1`。JDBC `DatabaseMetaData` 探测记录在 `/workspace/ferrolap-m7-jdbc-database-metadata-logs/RESULTS.zh.md` 与 `CAPTURE.zh.md`。
> **写入位置**：`docs/design/query-engine.md` §3.3；用户指南 `docs/user-guide/connect.md` 的 `information_schema` 一节。
> **范围**：只裁定虚拟库名和三张虚拟视图名是否接受大小写变体。不改生产代码。不裁定 `ALTER TABLE ADD/DROP COLUMN`。

## 探测事实

JDBC `DatabaseMetaData` 通过 `COM_QUERY` 查询大写的 `INFORMATION_SCHEMA.TABLES`、`INFORMATION_SCHEMA.COLUMNS`、`INFORMATION_SCHEMA.SCHEMATA`。服务端返回 1049 / 42000 `database 'INFORMATION_SCHEMA' not found`。所测 8.4.0 的 `getTables`、`getColumns` 失败；所测 9.7.0 的 `getSchemas`、`getCatalogs`、`getTables`、`getColumns` 都失败。同一轮里，小写 `information_schema` 的文本查询可以成功。

当前实现把库名 `information_schema` 和视图名 `schemata`、`tables`、`columns` 都按精确小写匹配。查询绑定时，`bind_tables` 用 `db_name == information_schema::SCHEMA_NAME` 判断虚拟库，注册时视图名只接受 `"schemata" | "tables" | "columns"`。`USE` 和连接时选择默认库走 `select_session_database`，同样精确比较。`SHOW [FULL] COLUMNS`、`DESC`、`DESCRIBE` 走 `show_columns_target`，库名精确比较，视图名由 `virtual_view_columns` 精确匹配。测试 `information_schema_unknown_table_and_wrong_case_name` 断言 `information_schema.TABLES` 返回表不存在，`USE Information_Schema` 返回库不存在。`show_columns_unknown_information_schema_view_is_table_not_found` 还断言 `SHOW COLUMNS FROM information_schema.TABLES`、`DESC information_schema.Schemata`、`DESC Information_Schema.schemata`，以及当前库为 `information_schema` 时的 `DESCRIBE TABLES`，返回表不存在或库不存在。`docs/user-guide/connect.md` 写了库名和视图名须写成小写。

产品规则是用户库名、用户表名大小写敏感，对应 `lower_case_table_names=0`。`MySqlPolicy` 保留标识符原写法，反引号不改变这一点。

## 决定

### 1. 虚拟库名按 ASCII 大小写不敏感匹配

虚拟库名 `information_schema` 按 ASCII 大小写不敏感匹配，包括 `INFORMATION_SCHEMA` 和 `Information_Schema`。反引号引用与未加引号相同。

理由：失败发生在库名解析，客户端发出的是大写库名。只接受小写会使 `DatabaseMetaData` 在库名处失败，小写文本查询却成功。虚拟库是系统目录，不是用户创建的对象，对它放宽大小写不会把两个用户库合成一个。

### 2. 三张虚拟视图名在虚拟库内也按 ASCII 大小写不敏感匹配

`schemata`、`tables`、`columns` 在库名已经解析为虚拟库时，按 ASCII 大小写不敏感匹配，包括 `TABLES`、`COLUMNS`、`SCHEMATA`。反引号引用相同。

理由：抓包中的语句同时使用大写库名和大写视图名。只放宽库名，`INFORMATION_SCHEMA.TABLES` 仍会在视图名处返回表不存在。视图名的放宽不扩展到用户库：用户库里的 `TABLES` 仍是大小写敏感的用户表名。

未实现的虚拟视图不因为大小写而变成存在。`views`、`VIEWS` 仍返回 1146 / 42S02。

### 3. 用户库名和用户表名继续大小写敏感

用户库名、用户表名继续精确匹配。`information_schema` 中记录的用户库名、用户表名也保持定义时的写法。已有测试 `information_schema_preserves_identifier_case` 的口径不变：库 `Db` 与 `db`、表 `Orders` 与 `orders` 不是同一个对象。

谓词中的字符串不是标识符。`TABLE_SCHEMA = 'INFORMATION_SCHEMA'` 不因为本裁定而等于 `'information_schema'`。本次探测里，驱动在谓词中写的是小写 `'information_schema'`，失败点是 `FROM` 中的大写库名。

### 4. 各入口使用同一规则，并改写成规范小写

下列入口使用同一规则：

- `USE`
- 连接时选择默认库
- 限定名查询，包括预处理语句中的同类名称
- 当前库为虚拟库时的未限定查询
- `SHOW [FULL] COLUMNS`、`DESC`、`DESCRIBE`，包括 `FROM ... IN ...` 和 `DESC db.view`

匹配成功后，把虚拟库名和这三张虚拟视图名改写成规范小写 `information_schema`、`schemata`、`tables`、`columns`，再进入现有的精确匹配、绑定和注册。会话当前库若选定虚拟库，保存规范小写 `information_schema`，这样随后的 `SHOW TABLES` 和未限定查询仍能按现有精确比较识别虚拟库。

`SHOW DATABASES` 继续列出小写 `information_schema`。`SHOW TABLES` 在虚拟库中继续列出小写 `columns`、`schemata`、`tables`。虚拟视图的结果列和 `information_schema.schemata` 中的 `SCHEMA_NAME` 仍为规范小写。

`SHOW CREATE TABLE` 和 `COM_FIELD_LIST` 当前不描述这三张虚拟视图，本裁定不把它们改成支持虚拟视图。若以后支持，名称匹配沿用本条。

`CREATE DATABASE` 不得创建与 `information_schema` 仅 ASCII 大小写不同的用户库，否则大小写不敏感的虚拟库名会挡住这个用户库。拒绝时沿用库已存在的错误。`DROP DATABASE` 不删除虚拟库；若历史上已经存在仅大小写不同的用户库，`DROP DATABASE` 仍按精确名称删除该用户库，名称查找仍优先解析为虚拟库。

### 5. 测试和文档

实现落地时修改这些断言，而不是保留“大小写错误即失败”：

- `information_schema_unknown_table_and_wrong_case_name`：`information_schema.TABLES` 应成功；`USE Information_Schema` 应成功，且之后的当前库按规范小写工作。未知视图 `information_schema.views` 仍为表不存在。
- `show_columns_unknown_information_schema_view_is_table_not_found`：`SHOW COLUMNS FROM information_schema.TABLES`、`DESC information_schema.Schemata`、`DESC Information_Schema.schemata` 应成功。当前库为虚拟库时，`DESCRIBE TABLES` 应成功。`views` 仍为表不存在。当前库是用户库 `App` 时，未限定的 `schemata` 仍按用户库查找，保持表不存在。
- 增补 `INFORMATION_SCHEMA.TABLES`、`INFORMATION_SCHEMA.COLUMNS`、`INFORMATION_SCHEMA.SCHEMATA`，以及 `USE INFORMATION_SCHEMA` 之后的未限定查询和 `SHOW TABLES`。
- 保留用户库、用户表大小写敏感的测试。

`docs/user-guide/connect.md` 改为：虚拟库名和这三张虚拟视图名接受 ASCII 大小写变体；输出仍为小写；用户库名和用户表名仍区分大小写。在实现落地前，该文档注明当前实现仍按精确小写匹配。

## 不做的事

- 不改生产代码。
- 不放宽用户库名、用户表名的大小写。
- 不把谓词字符串比较改成大小写不敏感。
- 不裁定 `ALTER TABLE ADD/DROP COLUMN`。
- 不把这次 JDBC `DatabaseMetaData` 探测记为通过，也不把未测的图形客户端记为通过。
