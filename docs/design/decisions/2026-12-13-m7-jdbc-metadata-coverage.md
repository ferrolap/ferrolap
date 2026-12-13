# 决策：M7 Connector/J `DatabaseMetaData` 覆盖探测中的新失败

> **状态**：已决（架构师裁定）
> **日期**：2026-12-13
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地更多方法探测提交 `258253983e7fdc5f90070cac3ef7886e6b1e0cde`，分支 `m7-jdbc-database-metadata-more-methods`。该提交的父提交是 `448e3c8838b324fe09dd9b6b67fc690172f93c5a`。构建来源提交是 `448e3c8`，`ferrolapd` 的 sha256 是 `fce1af39a8798f0225f170b970175673f45d774f5913bafed594637b0d2a9a07`。探测记录在 `/workspace/ferrolap-m7-jdbc-database-metadata-more-methods-logs/RESULTS.zh.md` 与 `CAPTURE.zh.md`。`getPrimaryKeys`、`getIndexInfo`、`getImportedKeys` 的语句原文同时核对了上一片覆盖探测 `/workspace/ferrolap-m7-jdbc-database-metadata-coverage-logs/` 的抓包。
> **写入位置**：`docs/design/query-engine.md` §3.4。
> **范围**：只裁定覆盖探测中缺失虚拟表导致的 1146、`ROUTINES` 与 `PARAMETERS` 是否纳入 M7、8.4.0 `getVersionColumns` 的 `LCASE`，以及 `getBestRowIdentifier` 的 0 行和整数列 `DECIMAL_DIGITS` 是否要改服务端。不改生产代码。不实现或裁定 `ALTER TABLE ADD/DROP COLUMN`。这不是图形客户端验收。本文写「不改生产代码」，只限定本裁定文档自己的范围，不是跳过后续实现。

## 探测事实

Connector/J 8.4.0 和 9.7.0，`sslMode=DISABLED`，`useServerPrepStmts` 未设置，实际为 false。当前实现只提供 `information_schema.schemata`、`tables`、`columns`。用户指南写明其他 `information_schema` 视图不可用，查询返回 1146 / 42S02。

缺失对象导致的失败，两版相同：

- `getPrimaryKeys`、`getIndexInfo`：`1146/42S02 table 'information_schema.STATISTICS' not found`。
- `getImportedKeys`、`getExportedKeys`、`getCrossReference`：`1146/42S02 table 'information_schema.KEY_COLUMN_USAGE' not found`。这些 SQL 还连接了 `TABLE_CONSTRAINTS` 和 `REFERENTIAL_CONSTRAINTS`，错误先落在 `KEY_COLUMN_USAGE`。
- `getProcedures`、`getFunctions`：`1146/42S02 table 'information_schema.ROUTINES' not found`。
- `getProcedureColumns`、`getFunctionColumns`：`1146/42S02 table 'information_schema.PARAMETERS' not found`。SQL 含 `LCASE`，但错误先落在缺失表。

8.4.0 `getVersionColumns(orders)`：`1210/HY000 Error during planning: Invalid function 'lcase'`。SQL 查询已有的 `INFORMATION_SCHEMA.COLUMNS`，含 `LCASE(DATA_TYPE)`，条件 `EXTRA LIKE '%on update CURRENT_TIMESTAMP%'`。9.7.0 同一调用未抛错，0 行，SQL 不含 `LCASE`。

测试表是 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`。

只记录的观察：

- 用户库 `getTables`，`tableNamePattern=col%`：两版未抛错，0 行。库里只有 `orders`。
- `getTableTypes`：5 行，驱动本地结果，没有服务端 SQL。`getTypeInfo`：44 行，同样没有服务端 SQL。
- `getBestRowIdentifier(orders)`：两版 JDBC 都是 0 行。8.4.0 抓包 `SHOW COLUMNS FROM \`orders\` FROM \`m7_jdbc_metadata\``，服务端返回 3 行，驱动过滤后 JDBC 0 行。9.7.0 查 `INFORMATION_SCHEMA.COLUMNS`，条件 `COLUMN_KEY = 'PRI'`，服务端 0 行。
- 已映射的 `getColumns` 字段里，不一致只有整数列 JDBC `DECIMAL_DIGITS` 为 null、直连 `NUMERIC_SCALE` 为 0。
- `getSchemas` 0 行仍是驱动自身行为。

`getPrimaryKeys` 的抓包条件包含 `INDEX_NAME='PRIMARY'`，读取 `TABLE_SCHEMA`、`TABLE_NAME`、`COLUMN_NAME`、`SEQ_IN_INDEX`。`getIndexInfo` 读取 `NON_UNIQUE`、`INDEX_NAME`、`SEQ_IN_INDEX`、`COLUMN_NAME`、`COLLATION`、`CARDINALITY`。外键类语句按 `CONSTRAINT_TYPE = 'FOREIGN KEY'` 连接，8.4.0 的连接列包含 `TABLE_SCHEMA`、`TABLE_NAME`、`CONSTRAINT_NAME`，上一片 `getImportedKeys` 的连接列包含 `CONSTRAINT_SCHEMA`、`CONSTRAINT_NAME`、`TABLE_NAME`，并读取 `UPDATE_RULE`、`DELETE_RULE`、`UNIQUE_CONSTRAINT_NAME`、`REFERENCED_TABLE_SCHEMA`、`REFERENCED_TABLE_NAME`、`REFERENCED_COLUMN_NAME`、`ORDINAL_POSITION`。

## 决定

### 1. M7 必须补四张键与约束虚拟视图

必须补 `statistics`、`key_column_usage`、`table_constraints`、`referential_constraints`。补上之后，`getPrimaryKeys`、`getIndexInfo`、`getImportedKeys`、`getExportedKeys`、`getCrossReference` 不再因 1146 失败。

理由：这些调用查询的是已经存在的用户表的主键、索引和外键元数据。1146 表示虚拟表不存在，客户端无法区分「没有主键或外键」和「目录不可用」。没有这类键时，正确结果是 0 行，不是表不存在。只补 `STATISTICS` 和 `KEY_COLUMN_USAGE` 不够，因为外键语句还会连接另外两张表。

这四张视图的名字与已有三张虚拟视图使用同一规则：库名已经解析为虚拟库时，按 ASCII 大小写不敏感匹配，反引号引用相同，匹配后改写成规范小写。驱动发出的 `INFORMATION_SCHEMA.STATISTICS`、`KEY_COLUMN_USAGE`、`TABLE_CONSTRAINTS`、`REFERENTIAL_CONSTRAINTS` 必须能解析。`information_schema.tables` 为这四张各生成一行，`TABLE_TYPE` 为 `VIEW`。当前库为虚拟库时，`SHOW TABLES` 也列出它们。实现落地时，用户指南改为列出这四张，并继续写明其余未提供的视图返回 1146 / 42S02。本裁定不改用户指南。

目录值 `TABLE_CATALOG`、`CONSTRAINT_CATALOG` 与现有虚拟视图一致，为 `def`。

#### `statistics`

| 列 | 类型 | 可空 | 含义 |
| --- | --- | --- | --- |
| `TABLE_CATALOG` | 字符串 | 否 | `def` |
| `TABLE_SCHEMA` | 字符串 | 否 | 库名 |
| `TABLE_NAME` | 字符串 | 否 | 表名 |
| `NON_UNIQUE` | 整数 | 否 | 唯一索引为 0，非唯一为 1 |
| `INDEX_SCHEMA` | 字符串 | 否 | 索引所在库名，等于 `TABLE_SCHEMA` |
| `INDEX_NAME` | 字符串 | 否 | 索引名 |
| `SEQ_IN_INDEX` | 整数 | 否 | 索引中的列序号，从 1 开始 |
| `COLUMN_NAME` | 字符串 | 否 | 列名 |
| `COLLATION` | 字符串 | 是 | 升序为 `A` |
| `CARDINALITY` | 整数 | 是 | 没有统计时为 NULL |
| `SUB_PART` | 整数 | 是 | 没有前缀长度时为 NULL |
| `PACKED` | 字符串 | 是 | 没有打包信息时为 NULL |
| `NULLABLE` | 字符串 | 否 | 该列可空为 `YES`，否则为空串 |
| `INDEX_TYPE` | 字符串 | 否 | 本条生成的键索引为 `BTREE` |
| `COMMENT` | 字符串 | 否 | 空串 |
| `INDEX_COMMENT` | 字符串 | 否 | 空串 |

行来源是 catalog 中的用户表键模型，不是 clustering key 的排序用途。

- `keys_type` 为 `PrimaryKeys`：每个主键列一行，`INDEX_NAME` 为 `PRIMARY`，`NON_UNIQUE` 为 0，`SEQ_IN_INDEX` 按 `primary_key` 的键顺序从 1 开始。
- `keys_type` 为 `UniqueKeys`：每个键列一行，`INDEX_NAME` 为 `UNIQUE`，`NON_UNIQUE` 为 0，顺序按该表键列顺序。不使用 `PRIMARY`，因为 `SHOW COLUMNS` 和 `information_schema.columns` 把唯一键标为 `UNI`，不是 `PRI`。`getPrimaryKeys` 只筛选 `INDEX_NAME='PRIMARY'`，因此唯一键不作为主键返回。阶段 0 不能创建这类表，本条只规定 catalog 里若已有这种键模型时如何列出。
- `keys_type` 为 `DupKeys` 或 `AggregateKeys`：不生成行。`DUPLICATE KEY` 的排序列不是主键，也不是二级索引。
- 三张已有虚拟视图，以及本条新增的虚拟视图：不生成索引行。
- 不把 `CREATE INDEX` 纳入本条。当前没有二级索引可列。

没有主键的表，`statistics` 中没有 `INDEX_NAME='PRIMARY'` 的行，`getPrimaryKeys` 返回 0 行。`orders` 属于这种情况。`getIndexInfo` 对 `orders` 也返回 0 行。

#### `key_column_usage`

| 列 | 类型 | 可空 |
| --- | --- | --- |
| `CONSTRAINT_CATALOG` | 字符串 | 否 |
| `CONSTRAINT_SCHEMA` | 字符串 | 否 |
| `CONSTRAINT_NAME` | 字符串 | 否 |
| `TABLE_CATALOG` | 字符串 | 否 |
| `TABLE_SCHEMA` | 字符串 | 否 |
| `TABLE_NAME` | 字符串 | 否 |
| `COLUMN_NAME` | 字符串 | 否 |
| `ORDINAL_POSITION` | 整数 | 否 |
| `POSITION_IN_UNIQUE_CONSTRAINT` | 整数 | 是 |
| `REFERENCED_TABLE_SCHEMA` | 字符串 | 是 |
| `REFERENCED_TABLE_NAME` | 字符串 | 是 |
| `REFERENCED_COLUMN_NAME` | 字符串 | 是 |

行来源：`PrimaryKeys` 和 `UniqueKeys` 的每个键列一行。`CONSTRAINT_SCHEMA` 和 `TABLE_SCHEMA` 为库名。`PrimaryKeys` 的 `CONSTRAINT_NAME` 为 `PRIMARY`，`UniqueKeys` 的 `CONSTRAINT_NAME` 为 `UNIQUE`。`ORDINAL_POSITION` 从 1 开始。主键和唯一键没有被引用表，三个 `REFERENCED_*` 列为 NULL，`POSITION_IN_UNIQUE_CONSTRAINT` 为 NULL。`DupKeys`、`AggregateKeys` 和虚拟视图不生成行。当前没有外键，因此没有外键行，三个 `REFERENCED_*` 不会出现非空引用。

#### `table_constraints`

| 列 | 类型 | 可空 |
| --- | --- | --- |
| `CONSTRAINT_CATALOG` | 字符串 | 否 |
| `CONSTRAINT_SCHEMA` | 字符串 | 否 |
| `CONSTRAINT_NAME` | 字符串 | 否 |
| `TABLE_SCHEMA` | 字符串 | 否 |
| `TABLE_NAME` | 字符串 | 否 |
| `CONSTRAINT_TYPE` | 字符串 | 否 |
| `ENFORCED` | 字符串 | 否 |

行来源：`PrimaryKeys` 每张表一行，`CONSTRAINT_NAME` 为 `PRIMARY`，`CONSTRAINT_TYPE` 为 `PRIMARY KEY`。`UniqueKeys` 每张表一行，`CONSTRAINT_NAME` 为 `UNIQUE`，`CONSTRAINT_TYPE` 为 `UNIQUE`。`ENFORCED` 为 `YES`。`DupKeys`、`AggregateKeys` 和虚拟视图不生成行。没有 `FOREIGN KEY` 行。

#### `referential_constraints`

| 列 | 类型 | 可空 |
| --- | --- | --- |
| `CONSTRAINT_CATALOG` | 字符串 | 否 |
| `CONSTRAINT_SCHEMA` | 字符串 | 否 |
| `CONSTRAINT_NAME` | 字符串 | 否 |
| `UNIQUE_CONSTRAINT_CATALOG` | 字符串 | 是 |
| `UNIQUE_CONSTRAINT_SCHEMA` | 字符串 | 是 |
| `UNIQUE_CONSTRAINT_NAME` | 字符串 | 是 |
| `MATCH_OPTION` | 字符串 | 否 |
| `UPDATE_RULE` | 字符串 | 否 |
| `DELETE_RULE` | 字符串 | 否 |
| `TABLE_NAME` | 字符串 | 否 |
| `REFERENCED_TABLE_NAME` | 字符串 | 否 |

catalog 不保存外键。这张视图存在，但没有行。`getImportedKeys`、`getExportedKeys`、`getCrossReference` 在四张视图都存在后返回 0 行，不再返回 1146。

本条不增加外键语法，也不改变阶段 0 对 `PRIMARY KEY`、`UNIQUE KEY` 的拒绝。

### 2. `ROUTINES` 和 `PARAMETERS` 不纳入 M7

不纳入。`getProcedures`、`getFunctions`、`getProcedureColumns`、`getFunctionColumns` 保持 1146 / 42S02。

理由：产品没有存储过程和存储函数。M7 已要求的 `information_schema` 是库、表、列，本条第 1 款补的是表的键和约束。过程和函数目录不是这次让主键、索引、外键调用脱离 1146 所必需的。保持 1146 与用户指南中「其他视图不可用」一致。这些语句里的 `LCASE` 在缺表时没有执行到，不单独构成要把 `PARAMETERS` 纳入 M7 的理由。

### 3. 8.4.0 `getVersionColumns` 必须支持单参数 `LCASE`

必须支持。否则 8.4.0 的这个调用在已有的 `columns` 上规划失败。

范围是抓包中的单参数形式 `LCASE(expr)`：

- 一个参数，抓包中是 `DATA_TYPE`。
- 返回把字符串中的字母转为小写后的字符串。
- 参数为 NULL 时返回 NULL。
- 函数名大小写不敏感，`LCASE` 与 `lcase` 相同。
- `LCASE` 是 `LOWER` 的别名，语义与单参数 `LOWER` 相同。
- 抓包用它与小写字面量 `'date'`、`'time'`、`'datetime'`、`'timestamp'` 比较。

不要求多参数形式。不借这次扩展其他字符串函数。

该语句还有 `EXTRA LIKE '%on update CURRENT_TIMESTAMP%'`。当前 `EXTRA` 为空串，所以规划成功后，`orders` 的 `getVersionColumns` 返回 0 行。0 行在这里表示没有匹配的版本列，不是失败。

### 4. `getBestRowIdentifier` 的 0 行和整数列 `DECIMAL_DIGITS` 不改服务端

`getBestRowIdentifier(orders)` 的 0 行不改服务端。

- 8.4.0 发出 `SHOW COLUMNS FROM \`orders\` FROM \`m7_jdbc_metadata\``，服务端返回 3 行。JDBC 结果 0 行发生在驱动过滤之后。
- 9.7.0 的条件是 `COLUMN_KEY = 'PRI'`。`orders` 是 `DUPLICATE KEY (id)`。现有规则下，重复键排序列的 `COLUMN_KEY` 是 `MUL`，不是 `PRI`。服务端返回 0 行与这个条件一致。不得为了让这个调用出现行，把 `DUPLICATE KEY` 的 `COLUMN_KEY` 改成 `PRI`。

整数列 JDBC `DECIMAL_DIGITS` 为 null、直连 `NUMERIC_SCALE` 为 0，不改服务端。整数列的 `NUMERIC_SCALE` 保持 0，包括 `orders.id` 和虚拟视图中的 BIGINT 列。`amount` 的 JDBC `DECIMAL_DIGITS` 为 2，与 `NUMERIC_SCALE` 2 一致，不改。这个差别是驱动对整数小数位数的呈现，直连读到的 0 仍是服务端保存的整数小数位数。

用户库 `getTables` 且 `tableNamePattern=col%` 的 0 行不改，库里只有 `orders`。`getTableTypes` 和 `getTypeInfo` 没有发到服务端。`getSchemas` 的 0 行仍是驱动自身行为。

## 对实现和测试的要求

实现落地时：

- 提供 `statistics`、`key_column_usage`、`table_constraints`、`referential_constraints`，列和行按第 1 条。
- 这四张虚拟视图名按 ASCII 大小写不敏感匹配。
- 在 `information_schema.tables` 和虚拟库 `SHOW TABLES` 中列出这四张，`TABLE_TYPE` 为 `VIEW`。
- 实现落地时更新用户指南，列出新增的四张，其余未提供视图仍返回 1146 / 42S02。
- 提供单参数 `LCASE`，按第 3 条。
- 不提供 `ROUTINES` 和 `PARAMETERS`。
- 不改 `DUPLICATE KEY` 的 `COLUMN_KEY`，不改整数列 `NUMERIC_SCALE`。
- 不实现 `ALTER TABLE ADD/DROP COLUMN`，不开放阶段 0 尚不支持的主键、唯一键或外键建表。

测试至少覆盖：

- 重放 `getPrimaryKeys`、`getIndexInfo` 的抓包语句。对 `orders` 成功执行并返回 0 行，不再返回 `information_schema.STATISTICS` 不存在。
- 重放 `getImportedKeys`、`getExportedKeys`、`getCrossReference` 的抓包语句。成功执行并返回 0 行，不再返回 `KEY_COLUMN_USAGE` 不存在，也不因 `TABLE_CONSTRAINTS` 或 `REFERENTIAL_CONSTRAINTS` 不存在而失败。
- 直接查询四张新视图。大写名 `STATISTICS`、`KEY_COLUMN_USAGE`、`TABLE_CONSTRAINTS`、`REFERENTIAL_CONSTRAINTS` 可以解析。`orders` 在 `statistics` 中没有行。`referential_constraints` 为 0 行。
- 若测试能构造 `PrimaryKeys` 的 catalog 记录，`statistics` 中对应键列为 `INDEX_NAME='PRIMARY'`，`NON_UNIQUE=0`。若能构造 `UniqueKeys` 记录，对应键列为 `INDEX_NAME='UNIQUE'`，`NON_UNIQUE=0`，且不被 `getPrimaryKeys` 的 `INDEX_NAME='PRIMARY'` 选中。不能创建这类表时，不把建表失败当成这条元数据规则失败。
- 重放 8.4.0 `getVersionColumns` 抓包语句。不再因 `Invalid function 'lcase'` 失败，对 `orders` 返回 0 行。`LCASE('INT')` 返回 `int`，`LCASE(NULL)` 返回 NULL。
- 9.7.0 `getVersionColumns` 仍成功且为 0 行。
- `getProcedures`、`getFunctions` 仍可返回 `ROUTINES` 不存在；`getProcedureColumns`、`getFunctionColumns` 仍可返回 `PARAMETERS` 不存在。
- 9.7.0 `getBestRowIdentifier` 对应查询仍为 0 行，`orders.id` 的 `COLUMN_KEY` 仍为 `MUL`。
- 整数列 `NUMERIC_SCALE` 仍为 0。
- 不把 Connector/J、Go 驱动或图形客户端记为验收通过。

## 不做的事

- 不改生产代码。这只限定本裁定文档的范围，后续实现仍要按上面的要求落地。
- 不提交、不推送、不开 PR、不开 CI。
- 不实现或裁定 `ALTER TABLE ADD/DROP COLUMN`。
- 不把 `ROUTINES` 和 `PARAMETERS` 纳入 M7。
- 不改 `getBestRowIdentifier` 的 0 行，不改整数列 `NUMERIC_SCALE`。
- 不把本轮探测写成 Connector/J、Go 驱动或图形客户端已经验收通过。
