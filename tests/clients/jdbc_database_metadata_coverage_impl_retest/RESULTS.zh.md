# M7：覆盖实现后 Connector/J DatabaseMetaData 本地重测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、裁定文档、依赖 pin、deny.toml、.github。未实现或裁定 ALTER TABLE ADD/DROP COLUMN。
>
> 本记录是 Connector/J 的 DatabaseMetaData 重测，不是 DBeaver 本身。本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，不把 DBeaver 记为通过。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「未抛错 / ok」仅表示该调用没有抛 SQLException，不表示语义验收通过。行数相同不等于逐列一致。

## 环境

| 项 | 值 |
| --- | --- |
| 实现提交 / 父提交 | bb65b6d1c7af05010256a4421fa4a166527aecda（父 3c55824352d257908b8e81832cc77eacb2f7b2dd；基线 d245bc07…） |
| 实现工作树 | /workspace/ferrolap-m7-jdbc-metadata-coverage-impl 保持不动，仍为 bb65b6d |
| 探测分支 | m7-jdbc-database-metadata-coverage-impl-retest |
| 工作树 | /workspace/ferrolap-m7-jdbc-database-metadata-coverage-impl-retest |
| 构建来源提交 | bb65b6d1c7af05010256a4421fa4a166527aecda（见 build-source-commit.txt；构建时工作树干净） |
| ferrolapd 二进制 | 本轮在新工作树从 bb65b6d 重新构建；CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-coverage-impl-retest-target；cargo build -p ferrolap-server --bin ferrolapd --locked --offline；sha256 cf0af0c9d54c12cc1185b7150c7e343c3132a75db2a1028322bd736b22a9c3a8。未复用 impl-target 的 3ee6ebb5…，也未复用已清理的 coverage/more-methods 旧二进制 |
| 服务端监听 | 127.0.0.1:19042（HTTP 关闭） |
| 抓包代理 | 127.0.0.1:33699 → 127.0.0.1:19042，仅回环 |
| JDK | Temurin 25.0.5.1+2，sha256 760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0 OK |
| Connector/J 8.4.0 | sha256 d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5 OK |
| Connector/J 9.7.0 | sha256 0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44 OK |
| 连接串 | jdbc:mysql://127.0.0.1:33699/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000 |
| useServerPrepStmts | 连接串未设置；驱动默认与实际均为 false |
| 测试数据 | 库 m7_jdbc_metadata，表 orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id) |
| 日志目录 | /workspace/ferrolap-m7-jdbc-database-metadata-coverage-impl-retest-logs/ |
| 探测时间（北京时间） | 2026-12-14 约 00:20–00:23 |

## 探测程序

1. 原有探测脚本（未改）：tests/clients/jdbc_database_metadata/、jdbc_database_metadata_coverage/、jdbc_database_metadata_more_methods/（sha256 与本片开始前一致）
2. 本片重测目录：tests/clients/jdbc_database_metadata_coverage_impl_retest/（汇总调用程序 + 直连核对 + 结果文件）
3. 未改生产代码

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 26 | 4 | 失败仅 ROUTINES×2、PARAMETERS×2 |
| 9.7.0 | 26 | 4 | 与 8.4.0 同结局；行内容关键字段一致 |

## 核对项（按实际）

| 核对项 | 实际 |
| --- | --- |
| getPrimaryKeys(orders) 不再因 STATISTICS 不存在失败，成功且 0 行 | **符合**：两版均未抛错，0 行；抓包查 INFORMATION_SCHEMA.STATISTICS … INDEX_NAME='PRIMARY'，服务端 ok |
| getIndexInfo(orders) 同上 | **符合**：两版未抛错，0 行；抓包查 STATISTICS，服务端 ok |
| getImportedKeys / getExportedKeys / getCrossReference 不再因 KEY_COLUMN_USAGE / TABLE_CONSTRAINTS / REFERENTIAL_CONSTRAINTS 不存在失败，成功且 0 行 | **符合**：三调用两版均未抛错，0 行；抓包 SQL 仍 JOIN 上述对象，服务端 ok |
| 8.4.0 getVersionColumns 不再因 Invalid function 'lcase' 失败，对 orders 成功且 0 行 | **符合**：未抛错，0 行；抓包 SQL 仍含 LCASE(DATA_TYPE)，服务端已接受并返回 0 行（EXTRA LIKE '%on update CURRENT_TIMESTAMP%'） |
| 9.7.0 getVersionColumns 仍成功且 0 行 | **符合** |
| getProcedures / getFunctions 仍为 ROUTINES 不存在，1146/42S02 | **符合** |
| getProcedureColumns / getFunctionColumns 仍为 PARAMETERS 不存在，1146/42S02 | **符合** |
| getBestRowIdentifier(orders) 仍为 0 行 | **符合**（8.4.0 抓包 SHOW COLUMNS 服务端 3 行、驱动过滤后 JDBC 0 行；9.7.0 查 COLUMNS+PRIMARY KEY，服务端 0 行） |
| orders.id 的 COLUMN_KEY 仍为 MUL | **符合**（直连 information_schema.columns / SHOW FULL COLUMNS / DESC 均为 MUL） |
| 整数列 NUMERIC_SCALE 仍为 0 | **符合**（orders.id 直连 NUMERIC_SCALE=0；information_schema.columns 的 7 个 BIGINT 列 NUMERIC_SCALE=0） |
| 已有 getTables / getColumns 基线不要无故变化 | **符合关键基线**：getTables_user 见 orders 且 TABLE_TYPE=TABLE；getTables_information_schema(columns) 1 行 TABLE_TYPE=VIEW；getColumns_user 3 行；getColumns_information_schema(columns) 22 行。information_schema 现有七张虚拟视图后，getTables(catalog=information_schema, tableNamePattern='%') 返回 7 行（预期扩展，不是无故回退） |
| getSchemas 0 行按驱动自身行为 | **符合**：两版均未抛错、0 行；不记为服务端漏返回 |
| 整数列 JDBC DECIMAL_DIGITS=null 与直连 NUMERIC_SCALE=0 差异保持记录 | **仍在**：orders.id DECIMAL_DIGITS=null；information_schema.columns 七个 BIGINT 的 DECIMAL_DIGITS 均为 null，直连 NUMERIC_SCALE=0 |

## 1. Baseline 调用

### getSchemas

| 驱动 | 抛错 | 行数 | 说明 |
| --- | --- | ---: | --- |
| 8.4.0 / 9.7.0 | 否 | 0 | 驱动自身行为；不写成服务端漏返回 |

### getCatalogs

| 驱动 | 抛错 | 行数 | 关键列 |
| --- | --- | ---: | --- |
| 8.4.0 / 9.7.0 | 否 | 2 | TABLE_CAT=information_schema, m7_jdbc_metadata |

### getTables_user（catalog=m7_jdbc_metadata, pattern=%, types=TABLE）

| 驱动 | 抛错 | 行数 | 关键列 |
| --- | --- | ---: | --- |
| 8.4.0 / 9.7.0 | 否 | 1 | TABLE_NAME=orders, TABLE_TYPE=TABLE |

### getTables_information_schema（tableNamePattern=columns）

| 驱动 | 抛错 | 行数 | 关键列 |
| --- | --- | ---: | --- |
| 8.4.0 / 9.7.0 | 否 | 1 | TABLE_NAME=columns, TABLE_TYPE=VIEW |

### getColumns_user（orders）

3 行，两版一致。关键字段：

| COLUMN_NAME | TYPE_NAME | COLUMN_SIZE | DECIMAL_DIGITS | IS_NULLABLE | REMARKS | ORDINAL_POSITION |
| --- | --- | ---: | --- | --- | --- | ---: |
| id | INT | 10 | null | NO | pk | 1 |
| label | VARCHAR | 20 | null | YES | （空） | 2 |
| amount | DECIMAL | 10 | 2 | YES | （空） | 3 |

### getColumns_information_schema（columns）

22 行，两版一致。7 个 BIGINT 列 DECIMAL_DIGITS 均为 null（与直连 NUMERIC_SCALE=0 差异保持记录）。

## 2. Coverage 补充调用

| 调用 | 8.4.0 / 9.7.0 | 关键列 / 说明 | 抓包要点 |
| --- | --- | --- | --- |
| getTables_is_col_percent | ok / 1 行 | columns / VIEW | TABLES + LIKE 'col%' |
| getTables_is_percent | ok / **7 行** | 七张虚拟视图均为 VIEW（见下） | TABLES + LIKE '%' |
| getTables_user_percent | ok / 1 | orders / TABLE | 同左 |
| getTables_user_types_null | ok / 1 | orders | types=null |
| getTables_is_types_null | ok / 7 | 同七张 VIEW | types=null |
| getTables_is_schemata | ok / 1 | schemata / VIEW | TABLE_NAME='schemata' |
| getTables_is_tables | ok / 1 | tables / VIEW | TABLE_NAME='tables' |
| getColumns_is_col_percent | ok / 22 | columns 的列 | COLUMNS + table LIKE 'col%' |
| getColumns_is_percent | ok / 94 | 七视图全部列 | COLUMNS + table LIKE '%' |
| getColumns_user_percent | ok / 3 | orders 三列 | 同左 |
| getPrimaryKeys_user | ok / 0 | — | STATISTICS … PRIMARY → 0 行 ok |
| getIndexInfo_user | ok / 0 | — | STATISTICS → 0 行 ok |
| getImportedKeys_user | ok / 0 | — | KEY_COLUMN_USAGE+TABLE_CONSTRAINTS+REFERENTIAL_CONSTRAINTS → 0 行 ok |

### information_schema.tables 七张虚拟视图（直连）

| TABLE_NAME | TABLE_TYPE |
| --- | --- |
| columns | VIEW |
| key_column_usage | VIEW |
| referential_constraints | VIEW |
| schemata | VIEW |
| statistics | VIEW |
| table_constraints | VIEW |
| tables | VIEW |

客户端 getTables(information_schema, '%') 返回的 TABLE_NAME / TABLE_TYPE 与上表一致（别名 TABLE）。

## 3. More-methods 调用

| 调用 | 8.4.0 | 9.7.0 | 抓包 / 错误 |
| --- | --- | --- | --- |
| getTables_user_col_percent | ok / 0 | ok / 0 | TABLES + LIKE 'col%'（用户库无匹配名） |
| getExportedKeys_user | ok / 0 | ok / 0 | KEY_COLUMN_USAGE 等 → ok 0 行 |
| getCrossReference_user | ok / 0 | ok / 0 | 同上 |
| getTableTypes | ok / 5 | ok / 5 | 无服务端 SQL（驱动本地）：LOCAL TEMPORARY / SYSTEM TABLE / SYSTEM VIEW / TABLE / VIEW |
| getTypeInfo | ok / 44 | ok / 44 | 无服务端 SQL（驱动本地） |
| getBestRowIdentifier_user | ok / 0 | ok / 0 | 8.4.0：SHOW COLUMNS 服务端 3 行 / JDBC 0；9.7.0：COLUMNS+PRIMARY KEY 服务端 0 |
| getVersionColumns_user | ok / 0 | ok / 0 | 8.4.0 SQL 仍含 LCASE，但不再报 Invalid function 'lcase'；两版 EXTRA LIKE … → 0 行 |
| getProcedures_user | **1146/42S02** | 同左 | ROUTINES not found |
| getProcedureColumns_user | **1146/42S02** | 同左 | PARAMETERS not found |
| getFunctions_user | **1146/42S02** | 同左 | ROUTINES not found |
| getFunctionColumns_user | **1146/42S02** | 同左 | PARAMETERS not found |

## 4. 直连核对（同一 ferrolapd）

- orders.id：COLUMN_KEY=MUL；NUMERIC_SCALE=0；DATA_TYPE=int；NUMERIC_PRECISION=10
- orders.amount：NUMERIC_SCALE=2
- information_schema.columns 的 BIGINT 列：NUMERIC_SCALE 均为 0
- SHOW FULL COLUMNS / DESC：id 的 Key=MUL，Comment=pk

## 5. 缺失对象（本轮仍失败）

| 对象 | 出现于 | 错误原文 |
| --- | --- | --- |
| information_schema.ROUTINES | getProcedures、getFunctions | table 'information_schema.ROUTINES' not found（1146/42S02） |
| information_schema.PARAMETERS | getProcedureColumns、getFunctionColumns | table 'information_schema.PARAMETERS' not found（1146/42S02） |

本轮不再因 STATISTICS / KEY_COLUMN_USAGE / TABLE_CONSTRAINTS / REFERENTIAL_CONSTRAINTS / lcase 失败。

## 6. 推送与验收

- 仅本地提交探测记录；**未推送**、无上游、未开 PR、未开 CI
- **不是**客户端验收通过

## 日志与产物

- 结果 JSON / run.log / stdout：本目录 retest-8.4.0-*、retest-9.7.0-*
- 直连：direct-checks.json
- 抓包：capture-call-map.json、capture-decoded.txt；完整 jsonl 在日志目录
- 二进制 sha256：binary.sha256 / build-source-commit.txt
