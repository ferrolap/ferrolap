# M7：Connector/J DatabaseMetaData 更多方法本地探测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、裁定文档、依赖 pin、deny.toml、.github。未实现或裁定 ALTER TABLE ADD/DROP COLUMN。
>
> 本记录是 Connector/J 的 DatabaseMetaData 更多方法探测，不是 DBeaver 本身。本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，不把 DBeaver 记为通过。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「未抛错 / ok」仅表示该调用没有抛 SQLException，不表示语义验收通过。

## 环境

| 项 | 值 |
| --- | --- |
| 实现基线 / 父提交 | 448e3c8838b324fe09dd9b6b67fc690172f93c5a（m7-jdbc-database-metadata-coverage） |
| 探测分支 | m7-jdbc-database-metadata-more-methods |
| 工作树 | /workspace/ferrolap-m7-jdbc-database-metadata-more-methods |
| 基线工作树 | /workspace/ferrolap-m7-jdbc-database-metadata-coverage 保持不动，仍为 448e3c8 |
| 构建来源提交 | 448e3c8838b324fe09dd9b6b67fc690172f93c5a（构建前新工作树 HEAD，见 build-source-commit.txt；构建时工作树干净） |
| ferrolapd 二进制 | 本轮在新工作树从 448e3c8 重新构建；CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-more-methods-target；cargo build -p ferrolap-server --bin ferrolapd --locked --offline；sha256 fce1af39a8798f0225f170b970175673f45d774f5913bafed594637b0d2a9a07。未复用 coverage 的 d11a6cc4… 或更早二进制 |
| 服务端监听 | 127.0.0.1:19042（空闲，沿用；HTTP 关闭） |
| 抓包代理 | 127.0.0.1:41397 → 127.0.0.1:19042，仅回环 |
| JDK | Temurin 25.0.5.1+2，sha256 760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0 OK |
| Connector/J 8.4.0 | sha256 d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5 OK |
| Connector/J 9.7.0 | sha256 0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44 OK |
| 连接串 | jdbc:mysql://127.0.0.1:41397/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000 |
| useServerPrepStmts | 连接串未设置；驱动默认与实际均为 false |
| 测试数据 | 库 m7_jdbc_metadata，表 orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id) |
| 日志目录 | /workspace/ferrolap-m7-jdbc-database-metadata-more-methods-logs/ |
| 探测时间（北京时间） | 2026-12-13 约 23:32–23:33 |

## 探测程序

1. 原有探测（未改）：tests/clients/jdbc_database_metadata/、tests/clients/jdbc_database_metadata_coverage/（与基线工作树逐字节一致）
2. 新增本片探测：tests/clients/jdbc_database_metadata_more_methods/（DatabaseMetaDataMoreMethodsProbe.java、run_more_methods.sh 及结果文件）
3. 未改生产代码；未改上一片 RESULTS/CAPTURE

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 4 | 7 | 失败：KEY_COLUMN_USAGE×2、lcase、ROUTINES×2、PARAMETERS×2 |
| 9.7.0 | 5 | 6 | 失败：KEY_COLUMN_USAGE×2、ROUTINES×2、PARAMETERS×2；getVersionColumns 未抛错（0 行） |

## 1. 用户库 getTables tableNamePattern=col%

参数：catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`col%`，types=`TABLE,VIEW,SYSTEM TABLE`。

| 驱动 | 抛错 | 错误码/SQLState | 行数 | 关键列 | 抓包 SQL 要点 |
| --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 否 | — | 0 | 列：TABLE_CAT/TABLE_SCHEM/TABLE_NAME/TABLE_TYPE/…；无行 | `INFORMATION_SCHEMA.TABLES`，`TABLE_SCHEMA='m7_jdbc_metadata' AND TABLE_NAME LIKE 'col%'`，HAVING TABLE_TYPE IN (…) |
| 9.7.0 | 否 | — | 0 | 同上 | 同上（SQL 空白略异） |

说明：本库只有表 `orders`，无 `col%` 匹配名，0 行符合过滤条件。成功仅表示未抛错。

## 2. 新增 DatabaseMetaData 方法

### 2.1 getExportedKeys

参数：catalog=`m7_jdbc_metadata`，schema=null，table=`orders`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 / 关键列 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.KEY_COLUMN_USAGE' not found | SELECT … FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE A JOIN …TABLE_CONSTRAINTS… JOIN …REFERENTIAL_CONSTRAINTS… WHERE … REFERENCED_TABLE_NAME='orders' |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上 |

SQL 还引用了尚未提供的 `TABLE_CONSTRAINTS`、`REFERENTIAL_CONSTRAINTS`（错误先落在 KEY_COLUMN_USAGE）。

### 2.2 getCrossReference

参数：parentCatalog/foreignCatalog=`m7_jdbc_metadata`，parentSchema/foreignSchema=null，parentTable/foreignTable=`orders`（均用本库已有 orders）。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.KEY_COLUMN_USAGE' not found | 同 getExportedKeys 结构，另加 A.TABLE_NAME='orders' |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上 |

### 2.3 getTableTypes

参数：无参。

| 驱动 | 抛错 | 行数 | 关键列值 | 抓包 SQL |
| --- | --- | ---: | --- | --- |
| 8.4.0 | 否 | 5 | LOCAL TEMPORARY / SYSTEM TABLE / SYSTEM VIEW / TABLE / VIEW | 无服务端 SQL（驱动本地） |
| 9.7.0 | 否 | 5 | 同上 | 无服务端 SQL（驱动本地） |

### 2.4 getTypeInfo

参数：无参。

| 驱动 | 抛错 | 行数 | 关键列 | 抓包 SQL |
| --- | --- | ---: | --- | --- |
| 8.4.0 | 否 | 44 | TYPE_NAME 含 BIT,TINYINT,…,TIMESTAMP 等 44 项（见 more-methods-*-results.json） | 无服务端 SQL（驱动本地） |
| 9.7.0 | 否 | 44 | 与 8.4.0 的 TYPE_NAME 列表一致 | 无服务端 SQL（驱动本地） |

两版前几行示例：BIT(DATA_TYPE=-7)、TINYINT(-6)、TINYINT UNSIGNED(-6)、BIGINT(-5)、BIGINT UNSIGNED(-5)。完整 44 行见结果 JSON。成功仅表示未抛错，未做语义断言。

### 2.5 getBestRowIdentifier

参数：catalog=`m7_jdbc_metadata`，schema=null，table=`orders`，scope=2(bestRowSession)，nullable=false。

| 驱动 | 抛错 | 行数 | 关键列 | 抓包 SQL |
| --- | --- | ---: | --- | --- |
| 8.4.0 | 否 | 0 | 列：SCOPE/COLUMN_NAME/DATA_TYPE/TYPE_NAME/COLUMN_SIZE/BUFFER_LENGTH/DECIMAL_DIGITS/PSEUDO_COLUMN；无行 | `SHOW COLUMNS FROM \`orders\` FROM \`m7_jdbc_metadata\``（服务端返回 3 行，驱动过滤后 JDBC 0 行） |
| 9.7.0 | 否 | 0 | 同上列集；无行 | SELECT … FROM INFORMATION_SCHEMA.COLUMNS WHERE … TABLE_NAME='orders' AND … PRIMARY KEY …（服务端 0 行；表为 DUPLICATE KEY 非 PRIMARY KEY） |

### 2.6 getVersionColumns

参数：catalog=`m7_jdbc_metadata`，schema=null，table=`orders`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 说明 / 抓包 SQL |
| --- | --- | --- | --- | ---: | --- |
| 8.4.0 | 是 | 1210 | HY000 | 0 | `Error during planning: Invalid function 'lcase'. Did you mean 'locate'?`；SQL 查 INFORMATION_SCHEMA.COLUMNS，含 LCASE(DATA_TYPE)，且 EXTRA LIKE '%on update CURRENT_TIMESTAMP%' |
| 9.7.0 | 否 | — | — | 0 | 列同 bestRow；抓包仍查 INFORMATION_SCHEMA.COLUMNS + EXTRA LIKE '%on update CURRENT_TIMESTAMP%'；本表无匹配列 → 0 行 |

两版驱动行为不同：8.4.0 因 `lcase` 规划失败；9.7.0 未抛错但 0 行。按实际记录，未改服务端。

### 2.7 getProcedures

参数：catalog=`m7_jdbc_metadata`，schemaPattern=null，procedureNamePattern=`%`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.ROUTINES' not found | SELECT … FROM INFORMATION_SCHEMA.ROUTINES WHERE ROUTINE_SCHEMA='m7_jdbc_metadata' AND ROUTINE_NAME LIKE '%' |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上 |

### 2.8 getProcedureColumns

参数：catalog=`m7_jdbc_metadata`，schemaPattern=null，procedureNamePattern=`%`，columnNamePattern=`%`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.PARAMETERS' not found | SELECT … FROM INFORMATION_SCHEMA.PARAMETERS WHERE SPECIFIC_SCHEMA='m7_jdbc_metadata' … |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上（SQL 仍含 LCASE，但错误先落在缺失表） |

### 2.9 getFunctions

参数：catalog=`m7_jdbc_metadata`，schemaPattern=null，functionNamePattern=`%`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.ROUTINES' not found | SELECT … FROM INFORMATION_SCHEMA.ROUTINES WHERE ROUTINE_TYPE LIKE 'FUNCTION' … |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上 |

### 2.10 getFunctionColumns

参数：catalog=`m7_jdbc_metadata`，schemaPattern=null，functionNamePattern=`%`，columnNamePattern=`%`。

| 驱动 | 抛错 | 错误码 | SQLState | 行数 | 错误原文 | 抓包 SQL |
| --- | --- | --- | --- | ---: | --- | --- |
| 8.4.0 | 是 | 1146 | 42S02 | 0 | table 'information_schema.PARAMETERS' not found | SELECT … FROM INFORMATION_SCHEMA.PARAMETERS … ROUTINE_TYPE='FUNCTION' |
| 9.7.0 | 是 | 1146 | 42S02 | 0 | 同上 | 同上 |

## 3. 缺失 information_schema 对象与相关错误

| 对象 | 出现于 | 实际错误原文 |
| --- | --- | --- |
| information_schema.KEY_COLUMN_USAGE | getExportedKeys、getCrossReference | table 'information_schema.KEY_COLUMN_USAGE' not found（1146/42S02） |
| information_schema.TABLE_CONSTRAINTS | 同上 SQL JOIN（错误未先落到此对象） | （同上调用因 KEY_COLUMN_USAGE 失败） |
| information_schema.REFERENTIAL_CONSTRAINTS | 同上 SQL JOIN | （同上） |
| information_schema.ROUTINES | getProcedures、getFunctions | table 'information_schema.ROUTINES' not found（1146/42S02） |
| information_schema.PARAMETERS | getProcedureColumns、getFunctionColumns | table 'information_schema.PARAMETERS' not found（1146/42S02） |

另：8.4.0 getVersionColumns 访问已有 `INFORMATION_SCHEMA.COLUMNS`，但因函数 `lcase` 不可用失败：`Error during planning: Invalid function 'lcase'. Did you mean 'locate'?`（1210/HY000）。

上一片已记录、本片未再触发但仍相关的缺失对象：`information_schema.STATISTICS`（getPrimaryKeys/getIndexInfo）。

## 4. getSchemas 与 DECIMAL_DIGITS 差异（引用上一片，未重跑）

- **getSchemas**：本片未重跑。引用上一片 coverage / 基线探测：Connector/J 对 Ferrolap 返回 **0 行**，按**驱动自身行为**记录，不写成服务端漏返回。
- **DECIMAL_DIGITS**：本片未重跑 getColumns 比对。保持上一片结论：已映射字段中，不一致只有整数列 JDBC `DECIMAL_DIGITS` 为 null、直连 `NUMERIC_SCALE` 为 0（orders.id 与 information_schema.columns 的 BIGINT 列）。**不改成一致，不改上一片比对结论。**

## 5. 明确非验收通过

本片只提交探测记录。未把 Connector/J、Go 驱动、DBeaver 或图形客户端记为验收通过。

## 产物

- tests/clients/jdbc_database_metadata_more_methods/DatabaseMetaDataMoreMethodsProbe.java
- tests/clients/jdbc_database_metadata_more_methods/run_more_methods.sh
- more-methods-8.4.0-results.json / .stdout / .run.log
- more-methods-9.7.0-results.json / .stdout / .run.log
- capture-call-map.json、RESULTS.zh.md、CAPTURE.zh.md、client-checksums.txt、binary.sha256
- 日志：/workspace/ferrolap-m7-jdbc-database-metadata-more-methods-logs/
