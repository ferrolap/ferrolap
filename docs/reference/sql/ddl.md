---
title: DDL 参考
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# DDL 参考

> 本文描述的能力状态为「main 上已合入，尚未发布」。只描述 main 上的代码中确实存在的行为。

本文列出 main 上支持和不支持的数据定义语句（DDL），以及出错时经 MySQL 协议返回的错误码。错误码写成「错误码 / SQLSTATE」。

## 1. 错误码

| 错误码 / SQLSTATE | 含义 | 常见情形 |
| --- | --- | --- |
| 1064 / 42000 | 语法错误 | 语句无法解析，例如表级 `COMMENT`、一条 `DROP TABLE` 列出多张表 |
| 1210 / HY000 | 参数不合法 | 排序键类型不允许、`DUPLICATE KEY` 不是前缀、重复列、`BUCKETS` 不合法、未知属性 |
| 1007 / HY000 | 库已存在 | `CREATE DATABASE` 时库已存在且没有 `IF NOT EXISTS` |
| 1050 / 42S01 | 表已存在 | `CREATE TABLE` 时同名表或视图已存在且没有 `IF NOT EXISTS` |
| 1007 / HY000 | 外部 Catalog 已存在 | `CREATE EXTERNAL CATALOG` 时同名外部 Catalog 已存在且没有 `IF NOT EXISTS`（与库已存在共用错误码） |
| 1049 / 42000 | 库不存在，或没有选择库 | `USE` 不存在的库；没有选择库时建表 |
| 1146 / 42S02 | 表或视图不存在 | `DROP TABLE`、`TRUNCATE TABLE`、`ALTER TABLE` 的目标不存在且没有 `IF EXISTS` |
| 1054 / 42S22 | 列不存在 | `DROP COLUMN` 的列不存在且没有 `IF EXISTS`；`AFTER` 指定的列不存在 |
| 1105 / HY000 | 内部错误 | 不带 `FORCE` 删除非空库 |
| 1235 / 42000 | 不支持 | 尚未实现的语句或选项 |

没有选择库时，建表返回 1049 / 42000，消息为 `no database selected`。

## 2. 库

### CREATE DATABASE

```sql
CREATE DATABASE [IF NOT EXISTS] 库名;
```

- 库已存在且没有 `IF NOT EXISTS` 时返回 1007 / HY000。
- `CHARACTER SET` 等选项返回 1235 / 42000。

### DROP DATABASE

```sql
DROP DATABASE [IF EXISTS] 库名 [FORCE];
```

- 库不存在且没有 `IF EXISTS` 时返回 1049 / 42000。
- 库中还有表且没有 `FORCE` 时拒绝删除，返回 1105 / HY000，消息为 `database '<库名>' is not empty; drop the tables first or use FORCE`。带 `FORCE` 时先删除库中的表，再删除库。

### USE

```sql
USE 库名;
```

库不存在时返回 1049 / 42000。

## 3. 建表

```text
CREATE TABLE [IF NOT EXISTS] [库名.]表名 (
  列名 类型 [NULL | NOT NULL] [COMMENT '注释'] [, ...]
)
[DUPLICATE KEY (列名 [, ...]) | PRIMARY KEY (列名 [, ...]) | UNIQUE KEY (列名 [, ...])]
[DISTRIBUTED BY HASH (列名 [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS 数量]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- 表已存在且没有 `IF NOT EXISTS` 时返回 1050 / 42S01。同名视图已存在时也返回 1050 / 42S01。
- 没有选择库且表名没有写库名时返回 1049 / 42000。
- 列选项只支持 `NULL`、`NOT NULL` 和 `COMMENT`，列默认是可空的。`DEFAULT` 等其它列选项返回 1235 / 42000。
- 同一张表中列名重复（大小写不敏感）时返回 1210 / HY000。
- 表级 `COMMENT` 无法解析，返回 1064 / 42000。

### 3.1 列类型

支持：`BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL(p, s)`（`p` 为 1 到 38）、`DATE`、`DATETIME`、`CHAR(n)`、`VARCHAR(n)`、`STRING`、`VARBINARY`、`JSON`。

其它类型（如 `LARGEINT`、无符号整数、`ARRAY`）返回 1210 / HY000，消息形如 `column 'a' has unsupported or invalid type LARGEINT`。

### 3.2 明细模型与 DUPLICATE KEY

明细模型（Duplicate）的列存表可以读写。`PRIMARY KEY` 和 `UNIQUE KEY` 的行存表也可以读写，见第 3.3 节。

省略 `DUPLICATE KEY`（并且没有写 `PRIMARY KEY` 或 `UNIQUE KEY`）时：

- 按列定义顺序，取**前 `min(3, 列数)` 列**作为排序键。
- **不会跳过**类型不能用作排序键的列，也不补 `NOT NULL`。其中任一列类型不允许时，`CREATE TABLE` 失败，返回 1210 / HY000。

不能用作排序键的类型：`FLOAT`、`DOUBLE`、`JSON`、`STRING`、`VARBINARY`，以及精度小于 38 的 `DECIMAL`。`DECIMAL(38, s)` 可以。

显式写出 `DUPLICATE KEY` 时，列出的列必须是按定义顺序排列的前 K 列（K ≥ 1），K 可以大于 3，否则返回 1210 / HY000，消息为 `DUPLICATE KEY must match the first K columns in definition order`。

```sql
-- 默认排序键包含 amount，而 DECIMAL(18,2) 不能用作排序键，建表失败（1210）
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- 显式指定排序键后可以建表
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

详见[建表与表模型](../../user-guide/tables.md)。

### 3.3 PRIMARY KEY 与 UNIQUE KEY

`PRIMARY KEY` 和 `UNIQUE KEY` 表可以建表，`SHOW CREATE TABLE` 也会还原写下的键子句。

- 省略 `orientation` 时，`PRIMARY KEY` 和 `UNIQUE KEY` 表默认为 `row`。这类主键 / 唯一键行存表可以写入和查询，状态为「main 上已合入，尚未发布」（#198、#200）。按主键的 `UPDATE`、`DELETE` 和 `REPLACE INTO` 见 [DML 参考](./dml.md)。
- 显式写 `PROPERTIES ("orientation"="column")` 的 `PRIMARY KEY` 或 `UNIQUE KEY` 表可以建表，但查询返回 1235 / 42000，消息为 `column orientation with primary key / unique key tables is not implemented`；写入也返回 1235 / 42000，消息为 `column orientation with primary key / unique key table writes is not implemented`。
- `PRIMARY KEY` 列必须写 `NOT NULL`，否则返回 1210 / HY000，消息形如 `PRIMARY KEY column 'id' of type INT must be NOT NULL`。
- 主键列的类型限制见[类型参考](./types.md)第 11 节。

二级 `UNIQUE` 约束、一张表写多个键子句返回 1235 / 42000。

### 3.4 DISTRIBUTED BY 与 BUCKETS

- 省略 `DISTRIBUTED BY` 或写 `DISTRIBUTED BY RANDOM` 时使用随机分布；`DISTRIBUTED BY HASH (列名 [, ...])` 按指定列分布。
- 省略 `BUCKETS` 时，分桶数默认为服务端可用的 CPU 核数，取不到时为 1。
- `BUCKETS` 必须是 1 到 4294967295 之间的整数，否则返回 1210 / HY000。
- `HASH` 指定的列不存在或重复时返回 1210 / HY000。

### 3.5 PROPERTIES

- 只识别 `orientation`，取值为 `column`、`row` 或 `hybrid`，不区分大小写。
- 省略时，明细表默认为 `column`，`PRIMARY KEY` 和 `UNIQUE KEY` 表默认为 `row`。
- 未知属性名或非法取值返回 1210 / HY000。`PROPERTIES ()` 无法解析，返回 1064 / 42000。
- 明细模型的 `orientation=row` 表可以建表，但不能读写：写入返回 1235 / 42000，消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`；查询返回 1235 / 42000，消息为 `this table model is not implemented for queries`。
- `orientation=hybrid` 的表可以建表，但不能读写，返回 1235 / 42000，消息为 `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`。
- `PRIMARY KEY` 和 `UNIQUE KEY` 表的 `orientation` 见第 3.3 节。

### 3.6 不支持的建表子句

| 子句 | 错误码 |
| --- | --- |
| `AGGREGATE KEY` | 1235 / 42000 |
| `PARTITION BY` | 1235 / 42000 |
| `CREATE TABLE ... ORDER BY` | 1235 / 42000 |

## 4. 修改表

支持的语句每次只改一列，目标必须是基表：

```sql
ALTER TABLE [库名.]表名 ADD [COLUMN] 列定义 [FIRST | AFTER 列名];
ALTER TABLE [库名.]表名 ADD [COLUMN] IF NOT EXISTS 列定义 [FIRST | AFTER 列名];
ALTER TABLE [库名.]表名 DROP [COLUMN] 列名;
ALTER TABLE [库名.]表名 DROP [COLUMN] IF EXISTS 列名;
```

`ADD` / `DROP COLUMN` 只改元数据，不重写已有的 Segment（数据文件）。`ADD COLUMN` 之后，旧行的新列读出为 NULL；`DROP COLUMN` 之后，被删除的列不再可见。删除后再添加同名列时，旧行上该列读出 NULL，不会读出删除前的值。

### 4.1 ADD COLUMN

- 新列必须可空。省略 `NULL` 与显式 `NULL` 相同。
- 新列带 `NOT NULL` 或任何 `DEFAULT` 时返回 1235 / 42000。`COMMENT` 可以带。
- 未写位置时，新列加在末尾；`FIRST` 放到第一列；`AFTER 列名` 放到指定列之后。`AFTER` 指定的列不存在时返回 1054 / 42S22。
- 列已存在（大小写不敏感）且没有 `IF NOT EXISTS` 时返回 1210 / HY000，消息形如 `duplicate column 'c1'`。带 `IF NOT EXISTS` 时语句成功，表不变。
- 新列的类型必须是建表支持的类型。

```sql
ALTER TABLE orders ADD COLUMN note STRING COMMENT 'note';
ALTER TABLE orders ADD seq INT FIRST;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS paid DATE AFTER amount;
```

### 4.2 DROP COLUMN

- 不能删除排序键列、`HASH` 分布列或主键列，返回 1235 / 42000，消息为 `DROP COLUMN cannot remove a clustering key, HASH distribution, or primary key column`。
- 删除后表没有任何列时返回 1210 / HY000。只有一列的表中，这一列也是排序键，因此实际先返回上面的 1235 / 42000。
- 列不存在且没有 `IF EXISTS` 时返回 1054 / 42S22；带 `IF EXISTS` 时语句成功，表不变。
- 带 `CASCADE` 或 `RESTRICT` 时返回 1235 / 42000。

### 4.3 其它 ALTER TABLE

下列形式返回 1235 / 42000：

- 一条语句中的多个操作，或一条 `DROP` 列出多个列名。
- `ALTER TABLE IF EXISTS`。
- 改名、修改列类型、改排序键、改分布等其它形式。
- 对视图执行 `ADD` / `DROP COLUMN`。

`ALTER TABLE` 的分区和索引形式目前不会被识别为不支持的语句，不返回 1235 / 42000，而是按其它规则报错：

- `ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` 被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'PARTITION' has unsupported or invalid type p1`。
- `ALTER TABLE t ADD INDEX idx (a)` 同样被当作 `ADD COLUMN`，返回 1210 / HY000，消息为 `column 'INDEX' has unsupported or invalid type idx(a)`。
- `ALTER TABLE t DROP PARTITION p1` 返回 1064 / 42000（语法错误），消息为 `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30`。

表不存在时返回 1146 / 42S02。

## 5. 清空与删除表

```sql
TRUNCATE TABLE [IF EXISTS] [库名.]表名;
DROP TABLE [IF EXISTS] [库名.]表名;
```

- `TRUNCATE TABLE` 清空数据，保留表定义。
- 表不存在且没有 `IF EXISTS` 时返回 1146 / 42S02。
- 一条 `DROP TABLE` 列出多张表时无法解析，返回 1064 / 42000。多表 `TRUNCATE` 返回 1235 / 42000。`TRUNCATE ... PARTITION` 返回 1235 / 42000。
- 对视图执行 `DROP TABLE` 返回 1146 / 42S02。

## 6. 视图

```sql
CREATE [OR REPLACE] VIEW [库名.]视图名 [(列名 [, ...])] AS 查询;
CREATE VIEW IF NOT EXISTS [库名.]视图名 [(列名 [, ...])] AS 查询;
DROP VIEW [IF EXISTS] [库名.]视图名;
```

- **视图只保存在进程内存中，`ferrolapd` 重启后视图不再存在。**
- 视图与表不能同名。
- `DROP VIEW` 的目标不存在且没有 `IF EXISTS` 时返回 1146 / 42S02；目标是表时返回 1210 / HY000。
- `SHOW TABLES` 不列出视图。`DESC` 和 `SHOW CREATE TABLE` 对视图返回 1146 / 42S02。`SHOW CREATE VIEW` 返回 1235 / 42000。
- `OR REPLACE` 与 `IF NOT EXISTS` 不能同时使用，否则返回 1210 / HY000。视图的其它选项不被接受，返回 1235 / 42000 或解析错误 1064 / 42000。
- 用户视图会出现在 `information_schema.views` 中：每个用户视图一行，按（`TABLE_SCHEMA`、`TABLE_NAME`）排序。`information_schema.views` 的状态为「main 上已合入，尚未发布」（#241）。`information_schema.tables` 以 `TABLE_TYPE = 'VIEW'` 列出用户视图。`information_schema` 的其它说明见[连接 Ferrolap](../../user-guide/connect.md#information_schema)。

## 7. SHOW 与 DESC

支持 `SHOW DATABASES`、`SHOW TABLES [FROM 库名]`、`SHOW CREATE TABLE`、`SHOW [FULL] COLUMNS`、`DESC` / `DESCRIBE`、`SHOW VARIABLES`、`SHOW PROCESSLIST`、`SHOW TABLE STATUS` 和 `SHOW WARNINGS`。`SHOW FULL TABLES` 会列出对象类型。

`SHOW COMPUTE NODES` 列出集群中已注册的节点，状态为「main 上已合入，尚未发布」（#269）。返回固定列 `NodeId`、`State`、`Roles`、`RpcAddr`、`FlightAddr`、`MysqlAddr`、`HttpAddr`、`CpuCores`、`MemoryBytes`，按 `NodeId` 升序。`State` 为 `Joining`、`Active`、`Draining` 或 `Decommissioned`；`Roles` 为 `metadata,compute`、`metadata` 或 `compute`；节点的两个角色都是 false 时，`Roles` 输出空字符串。`SHOW COMPUTE NODES` 不支持 `LIKE` / `WHERE`，后面带其它内容时返回 1064 / 42000（语法错误），消息形如 `sql parser error: Expected: end of statement, found: LIKE at Line: 1, Column: 20`（带 `WHERE` 时为 `found: WHERE`）。单机未注册节点时返回 0 行，列结构不变。HTTP 侧的等价接口见 [HTTP API 参考](../api/http.md)第 8 节。

外部 Catalog 相关的 `SHOW`、`DESC` 和 `USE` 见第 9 节。

## 8. 其它不支持的 DDL

| 语句 | 错误码 |
| --- | --- |
| `CREATE INDEX` | 1235 / 42000 |
| `CREATE UNIQUE INDEX` | 1235 / 42000 |
| `CREATE MATERIALIZED VIEW` | 1235 / 42000 |
| `CREATE DYNAMIC TABLE` | 1235 / 42000 |
| `CREATE USER`、`GRANT` 等用户与权限语句 | 1235 / 42000 |

## 9. 外部 Catalog

外部 Catalog（external Catalog）用于只读访问 Iceberg 表。本节所述能力的状态为「main 上已合入，尚未发布」。

### 9.1 CREATE EXTERNAL CATALOG 与 DROP EXTERNAL CATALOG

```sql
CREATE EXTERNAL CATALOG [IF NOT EXISTS] 目录名 PROPERTIES ("属性名" = "属性值" [, ...]);
DROP EXTERNAL CATALOG [IF EXISTS] 目录名;
```

- `PROPERTIES` 必须写出。`type` 取 `iceberg_filesystem` 或 `iceberg_rest`；缺少 `type` 或取值不支持时返回 1210 / HY000。
- 可写的属性名：`type`、`warehouse`、`uri`、`storage.backend`、`storage.endpoint`、`storage.bucket`、`storage.access_key`、`storage.secret_key`、`credential`、`token`、`oauth2-server-uri`、`scope`。其它属性名返回 1210 / HY000，消息形如 `unsupported external catalog property '...'`。同一属性重复出现时返回 1210 / HY000。
- `iceberg_filesystem` 必须提供 `warehouse`。`iceberg_rest` 必须提供 `uri` 和 `warehouse`。
- `warehouse` 可以是本地绝对路径、`file://` URI 或 `s3://` URI。
- `warehouse` 为 `s3://` 或 `storage.backend` 为 `s3` 时，必须提供 `storage.endpoint` 和 `storage.bucket`。
- `uri`、`storage.endpoint` 和 `oauth2-server-uri` 可以使用 `http://` 或 `https://`。`https://` 连接会校验服务端证书。
- `storage.endpoint` 只写 `http(s)://主机[:端口]`，不能带用户信息、路径或查询参数。
- REST 目录的认证与前缀发现：`token` 是静态 Bearer 令牌；`credential` 用于 OAuth2 `client_credentials`，通常写成 `client_id:client_secret`。两者不能同时设置，否则返回 1210 / HY000。`oauth2-server-uri` 指定获取令牌的地址，`scope` 指定 OAuth2 scope。两者都不设置时不带认证访问。连接 REST 目录时会自动请求 `GET /v1/config` 发现服务端下发的 `prefix` 并用于后续 API 路径（#279）。
- 目录名 `ferrolap` 和 `information_schema` 是内置目录名，不能用作外部 Catalog 名（大小写不敏感），返回 1210 / HY000，消息形如 `external catalog name '...' conflicts with a built-in catalog`。
- 同名外部 Catalog 已存在且没有 `IF NOT EXISTS` 时返回 1007 / HY000，消息形如 `external catalog '...' already exists`。带 `IF NOT EXISTS` 时语句成功，已有目录不变。
- `DROP EXTERNAL CATALOG` 的目标不存在且没有 `IF EXISTS` 时返回 1049 / 42000，消息形如 `external catalog '...' not found`。

```sql
CREATE EXTERNAL CATALOG ice PROPERTIES ("type" = "iceberg_filesystem", "warehouse" = "/data/iceberg");
CREATE EXTERNAL CATALOG icer PROPERTIES ("type" = "iceberg_rest", "uri" = "https://catalog.example:8181", "warehouse" = "wh", "credential" = "client_id:client_secret");
DROP EXTERNAL CATALOG IF EXISTS ice;
```

### 9.2 浏览外部 Catalog

```sql
SHOW EXTERNAL CATALOGS;
SHOW {DATABASES | SCHEMAS} {FROM | IN} 目录名;
SHOW [FULL] TABLES FROM 目录名.命名空间;
USE 目录名.命名空间;
SELECT ... FROM 目录名.命名空间.表名;
```

- `SHOW EXTERNAL CATALOGS` 返回一列 `Catalog`，按名称排序。
- `SHOW DATABASES FROM 目录名` 和 `SHOW SCHEMAS FROM 目录名` 列出外部 Catalog 的单级命名空间。对内部库或 `information_schema` 使用 `SHOW DATABASES FROM` 返回 1235 / 42000。
- `SHOW TABLES FROM 目录名.命名空间` 列出该命名空间中的外部表。
- `USE 目录名.命名空间` 选中外部命名空间，之后可以用不带目录名的表名访问其中的表。
- 外部表用三段名 `目录名.命名空间.表名` 查询。
- 外部 Catalog 只读。向外部表 `INSERT` 返回 1235 / 42000，消息为 `INSERT INTO an external catalog table is unsupported in M9`。

### 9.3 外部表的 DESC 与 SHOW COLUMNS

`DESC` / `DESCRIBE`、`SHOW [FULL] COLUMNS` 支持外部表及外部表的元数据表（如 `DESC ice.ns.t$partitions`，#279），表名可以写成三段名 `目录名.命名空间.表名`；已用 `USE 目录名.命名空间` 选中命名空间时，也可以只写表名。Iceberg 的 `decimal(p, s)` 与 `fixed[L]` 类型已支持映射与查询（#279）。

对外部表执行 `SHOW CREATE TABLE` 返回 1235 / 42000，消息为 `SHOW CREATE TABLE for an external table is unsupported`。

### 9.4 外部表的时间旅行

```sql
SELECT ... FROM 目录名.命名空间.表名 VERSION AS OF 快照号;
SELECT ... FROM 目录名.命名空间.表名 FOR SYSTEM_TIME AS OF 时间戳;
SELECT ... FROM 目录名.命名空间.表名 TIMESTAMP AS OF 时间戳;
```

### 9.5 外部表的元数据表

在外部表名后加后缀，可以只读查询该表的元数据：

| 元数据表 | 列 |
| --- | --- |
| `表名$snapshots` | `committed_at`、`snapshot_id`、`parent_id`、`operation`、`manifest_list`、`summary` |
| `表名$refs` | `name`、`type`、`snapshot_id` |
| `表名$history` | `made_current_at`、`snapshot_id`、`parent_id`、`is_current_ancestor` |
| `表名$manifests` | `content`、`path`、`length`、`partition_spec_id`、`added_snapshot_id`、`added_data_files_count`、`existing_data_files_count`、`deleted_data_files_count`、`sequence_number`、`min_sequence_number` |
| `表名$files` | `content`、`file_path`、`file_format`、`spec_id`、`partition`、`record_count`、`file_size_in_bytes`、`sequence_number`、`equality_ids` |
| `表名$partitions` | `partition`、`spec_id`、`record_count`、`file_count`、`total_data_file_size_in_bytes`、`position_delete_record_count`、`position_delete_file_count`、`equality_delete_record_count`、`equality_delete_file_count` |

```sql
SELECT * FROM ice.ns.t$snapshots;
SELECT * FROM ice.ns.t$partitions;
DESC ice.ns.t$partitions;
```

- 后缀大小写不敏感。`$partitions` 与元数据表 `DESC` 已支持（#279）。
- `$partitions` 和 `$files` 的 `partition` 列中，`decimal` identity 分区值以十进制形式显示（#293，修复 #284）。
- 其它未知后缀不被识别为元数据表，按普通表名处理。
- 对元数据表使用 `VERSION AS OF` 或 `FOR SYSTEM_TIME AS OF` 返回 1235 / 42000。
- 内部表名中的 `$snapshots` 等后缀没有特殊含义。内部表可以用反引号命名为 `` `t$snapshots` ``，按普通表读写。

### 9.6 外部表的读取限制

- 只支持 Iceberg v2 表。表的 `format-version` 不是 2 时，查询或 `DESC` 该表返回 1235 / 42000，消息形如 `Iceberg format-version 1 is unsupported; only v2 is supported in M9-1A`，其中的数字是该表的 `format-version`。
- Iceberg v2 的 delete 文件（position delete 和 equality delete）在读取时合并，查询结果不包含被删除的行。
- 数据文件和 delete 文件只支持 Parquet。存在非 Parquet 的数据文件或 delete 文件时，查询或 `DESC` 该表返回 1235 / 42000，消息为 `only Parquet Iceberg data files are supported in M9`。

## 10. ADMIN COMPACT TABLE

```sql
ADMIN COMPACT TABLE [库名.]表名;
```

手动触发该表的 Compaction，语句立即返回，不等待合并结束。返回一行三列：`Status`、`TxnId`、`Message`。

| `Status` | `Message` | 含义 |
| --- | --- | --- |
| `STARTED` | `compaction started` | 已启动 Compaction |
| `RUNNING` | `compaction already running on this table` | 该表已有 Compaction 在运行，未再启动 |
| `OK` | `no compaction needed` | 当前 Snapshot 没有可合并的文件组 |

表不存在时返回 1146 / 42S02。

## 11. Secret 管理

状态：「main 上已合入，尚未发布」（#289）。

```sql
CREATE SECRET [IF NOT EXISTS] 名称 ('type' = 's3', 'access_key' = '<key>', 'secret_key' = '<secret>' [, 'region' = '...', 'endpoint' = '...', 'allow_http' = 'true']);
DROP SECRET [IF EXISTS] 名称;
SHOW SECRETS;
```

- Secret 使用 AES-GCM 信封加密存储于元数据中；主密钥通过环境变量 `FERROLAP_MASTER_KEY` 或配置文件 `[security] master_key_file` 提供。未配置主密钥时引擎仍可启动，但 `CREATE SECRET` 返回 1210 / HY000。
- `SHOW SECRETS` 返回四列：`name`、`kind`、`created_at`、`key_id`，不返回任何明文凭据。
- `type = 's3'` 的 Secret 可在 `FILES()` 中通过 `'credential' = '名称'` 读取 `s3://` 对象存储（见[用 FILES() 读取文件](../../user-guide/files-table-function.md)）。`type = 'kafka'` 的 Secret 已支持创建与校验，但 Routine Load 的 Kafka 凭据尚未接入 Secret。

## 12. Routine Load

状态：「main 上已合入，尚未发布」（#288）。

```sql
CREATE ROUTINE LOAD [库名.]任务名 ON 表名
  [COLUMNS (...)]
  [PROPERTIES ('format' = 'csv' | 'json', ...)]
  FROM KAFKA ('kafka_broker_list' = 'host:port', 'kafka_topic' = 'topic' [, ...]);
PAUSE ROUTINE LOAD FOR [库名.]任务名;
RESUME ROUTINE LOAD FOR [库名.]任务名;
STOP ROUTINE LOAD FOR [库名.]任务名;
SHOW ROUTINE LOAD [FOR [库名.]任务名];
```

- **默认构建不含 Kafka 消费后端**：在未启用 `ferrolap-load/kafka` 特性时，`CREATE ROUTINE LOAD` 在写入元数据前即返回 1235 / 42000，消息为 ``Kafka Routine Load consumer is not enabled in the default build; rebuild with `--features ferrolap-load/kafka` ``。
- 启用 `ferrolap-load/kafka` 特性构建后，链接 `rdkafka 0.39.0` 与内置 `librdkafka`，当前仅支持明文连接（`security.protocol = plaintext`）。以下校验在默认构建与 `kafka` 构建中都会先于创建消费者执行，均返回 1235 / 42000：
  - 非明文 `property.security.protocol`：消息形如 `Kafka TLS / SASL is not enabled in this build: property.security.protocol = '...' is unsupported (only 'plaintext' is supported)`。
  - 任意 `property.sasl.*` / `property.ssl.*`：消息形如 `Kafka TLS / SASL is not enabled in this build: property '...' is unsupported`。
  - `secret` 属性：消息为 `Routine Load 'secret' property is not available yet: Secret management (S1-L6) is not enabled in this build`（Routine Load 的 Kafka 凭据尚未接入 Secret）。

## 相关参考

- [建表与表模型](../../user-guide/tables.md)
- [兼容性与已知限制](../compatibility.md)
- [兼容性差异清单](../compatibility-differences.md)
- [术语表](../../glossary.md)
