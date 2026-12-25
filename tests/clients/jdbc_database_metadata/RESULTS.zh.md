# M7：Connector/J DatabaseMetaData 本地覆盖探测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、裁定文档、依赖 pin、deny.toml、.github。未实现或裁定 ALTER TABLE ADD/DROP COLUMN。
>
> 本记录是 Connector/J 的 DatabaseMetaData 覆盖探测，不是 DBeaver 本身。本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，不把 DBeaver 记为通过。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「未抛错 / ok」仅表示该调用没有抛 SQLException，不表示语义验收通过。行数符合预期不等于逐列一致。

## 环境

| 项 | 值 |
| --- | --- |
| 实现基线 / 父提交 | 1a86614277880b157346193d53c7d175e1aa5aeb（m7-jdbc-database-metadata-system-view-retest） |
| 探测分支 | m7-jdbc-database-metadata-coverage |
| 工作树 | /workspace/ferrolap-m7-jdbc-database-metadata-coverage |
| 基线工作树 | /workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest 保持不动，仍为 1a86614 |
| 构建来源提交 | 1a86614277880b157346193d53c7d175e1aa5aeb（构建前新工作树 HEAD，见 build-source-commit.txt） |
| ferrolapd 二进制 | 本轮在新工作树从 1a86614 重新构建；CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-coverage-target；cargo build -p ferrolap-server --bin ferrolapd --locked --offline；sha256 d11a6cc4a451add3b982d05713407fc861a9c838fc52b663dec4770c23c73c55。与旧二进制 177d12da…、1ec6cd7d…、f46dccf8… 均不同 |
| 服务端监听 | 127.0.0.1:19042（空闲，沿用；HTTP 关闭） |
| 抓包代理 | 127.0.0.1:52787 → 127.0.0.1:19042，仅回环 |
| JDK | Temurin 25.0.5.1+2，sha256 760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0 OK |
| Connector/J 8.4.0 | sha256 d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5 OK |
| Connector/J 9.7.0 | sha256 0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44 OK |
| 连接串 | jdbc:mysql://127.0.0.1:52787/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000 |
| useServerPrepStmts | 连接串未设置；驱动默认与实际均为 false |
| 测试数据 | 库 m7_jdbc_metadata，表 orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id) |
| 日志目录 | /workspace/ferrolap-m7-jdbc-database-metadata-coverage-logs/ |
| 探测时间（北京时间） | 2026-12-13 约 23:20–23:22 |

## 探测程序

1. 原有探测（未改）：tests/clients/jdbc_database_metadata/DatabaseMetaDataProbe.java / run_probe.sh（sha256 与基线一致：4d372929… / e94f6757…）
2. 新增覆盖探测：tests/clients/jdbc_database_metadata_coverage/（DatabaseMetaDataCoverageProbe.java、DirectColumnCompare.java）
3. 未改生产代码

## 汇总

| 驱动 | 基线未抛错/报错 | 覆盖未抛错/报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 6 / 0 | 10 / 3 | 失败三项：缺 information_schema.STATISTICS / KEY_COLUMN_USAGE |
| 9.7.0 | 6 / 0 | 10 / 3 | 同上；成功路径行内容与 8.4.0 一致 |

## 1. getColumns 逐列写出与直连对照

对照依据：Ferrolap 本轮建表定义 + 同一 ferrolapd 直连结果。不引入其他数据库产品对照。

### 字段映射

| JDBC getColumns | 对照来源 | 说明 |
| --- | --- | --- |
| TABLE_CAT | information_schema.columns.TABLE_SCHEMA | 驱动填入 catalog；不是 TABLE_CATALOG（直连为 def） |
| TABLE_NAME / COLUMN_NAME / ORDINAL_POSITION / IS_NULLABLE | 同名列 | 可直接比 |
| TYPE_NAME | DATA_TYPE | 大小写不敏感比较 |
| COLUMN_SIZE | 字符→CHARACTER_MAXIMUM_LENGTH；数值→NUMERIC_PRECISION | 依赖类型 |
| DECIMAL_DIGITS | NUMERIC_SCALE | 整数上 JDBC 常为 null，直连可能为 0 |
| CHAR_OCTET_LENGTH | CHARACTER_OCTET_LENGTH | 主要字符类型 |
| REMARKS | COLUMN_COMMENT / SHOW.Comment | 注释 |
| COLUMN_DEF | COLUMN_DEFAULT / Default | 默认值 |
| DATA_TYPE(JDBC码) / BUFFER_LENGTH / NUM_PREC_RADIX / SQL_* / SCOPE_* / SOURCE_DATA_TYPE / IS_AUTOINCREMENT / IS_GENERATEDCOLUMN | 无同名同义直连列或驱动派生 | 不硬判一致，只记录值 |
| SHOW.Type / DESC.Type | 展示串 | 与 TYPE_NAME+尺寸不是同一字段 |

两版驱动 getColumns_user（3 行）与 getColumns_information_schema（22 行）完全一致。

### 1.1 用户表 orders — JDBC 全部字段

| COLUMN_NAME | TABLE_CAT | TABLE_SCHEM | DATA_TYPE | TYPE_NAME | COLUMN_SIZE | BUFFER_LENGTH | DECIMAL_DIGITS | NUM_PREC_RADIX | NULLABLE | REMARKS | COLUMN_DEF | SQL_DATA_TYPE | SQL_DATETIME_SUB | CHAR_OCTET_LENGTH | ORDINAL_POSITION | IS_NULLABLE | IS_AUTOINCREMENT | IS_GENERATEDCOLUMN |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| id | m7_jdbc_metadata | null | 4 | INT | 10 | 65535 | null | 10 | 0 | pk | null | 0 | 0 | null | 1 | NO | NO | NO |
| label | m7_jdbc_metadata | null | 12 | VARCHAR | 20 | 65535 | null | 10 | 1 | （空） | null | 0 | 0 | 80 | 2 | YES | NO | NO |
| amount | m7_jdbc_metadata | null | 3 | DECIMAL | 10 | 65535 | 2 | 10 | 1 | （空） | null | 0 | 0 | null | 3 | YES | NO | NO |

其余 SCOPE_* / SOURCE_DATA_TYPE 均为 null；TABLE_NAME 均为 orders。完整 24 列见 metadata-*-results.json。

### 1.2 直连对照

information_schema.columns（orders）：

| COLUMN_NAME | TABLE_SCHEMA | DATA_TYPE | CHARACTER_MAXIMUM_LENGTH | CHARACTER_OCTET_LENGTH | NUMERIC_PRECISION | NUMERIC_SCALE | IS_NULLABLE | COLUMN_COMMENT | COLUMN_TYPE |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| id | m7_jdbc_metadata | int | null | null | 10 | 0 | NO | pk | INT |
| label | m7_jdbc_metadata | varchar | 20 | 80 | null | null | YES | （空） | VARCHAR(20) |
| amount | m7_jdbc_metadata | decimal | null | null | 10 | 2 | YES | （空） | DECIMAL(10,2) |

SHOW FULL COLUMNS：id INT NO MUL Comment=pk；label VARCHAR(20) YES；amount DECIMAL(10,2) YES。DESC 与之 Field/Type/Null/Key/Default 一致。

### 1.3 orders 映射结论

一致：TABLE_CAT↔TABLE_SCHEMA；TABLE_NAME/COLUMN_NAME/ORDINAL_POSITION；IS_NULLABLE；TYPE_NAME↔DATA_TYPE（忽略大小写）；COLUMN_SIZE↔NUMERIC_PRECISION 或 CHARACTER_MAXIMUM_LENGTH；label 的 CHAR_OCTET_LENGTH=80；amount 的 DECIMAL_DIGITS=2；REMARKS↔COLUMN_COMMENT；COLUMN_DEF 均为 null。

不一致：

| 列 | 映射 | JDBC | 直连 | 说明 |
| --- | --- | --- | --- | --- |
| id | DECIMAL_DIGITS ↔ NUMERIC_SCALE | null | 0 | 整数列 JDBC 返回 null；不改结果硬齐 |

SHOW.Type/DESC.Type 仅并列记录，不作同字段相等判定。

### 1.4 information_schema.columns 自身 22 行

见 metadata-*-results.json 全字段。摘要：VARCHAR 列 COLUMN_SIZE=1024、CHAR_OCTET_LENGTH=4096；BIGINT 列 DATA_TYPE=-5、TYPE_NAME=BIGINT、COLUMN_SIZE=19。

一致：TABLE_CAT↔TABLE_SCHEMA、名称/位置/可空、TYPE_NAME↔DATA_TYPE、VARCHAR 尺寸与 octet、BIGINT COLUMN_SIZE↔NUMERIC_PRECISION=19、REMARKS 空。

不一致：下列 BIGINT 列 DECIMAL_DIGITS(null) ↔ NUMERIC_SCALE(0)：ORDINAL_POSITION、CHARACTER_MAXIMUM_LENGTH、CHARACTER_OCTET_LENGTH、NUMERIC_PRECISION、NUMERIC_SCALE、DATETIME_PRECISION、SRS_ID。

机器可读：tests/clients/jdbc_database_metadata_coverage/column-compare.json。

## 2. 新增调用（两版驱动一致）

| 调用 | 参数要点 | 抛错 | 错误码 | 行数 | 关键列值 | 抓包条件 |
| --- | --- | --- | --- | ---: | --- | --- |
| getTables_is_col_percent | information_schema / col% | 否 | — | 1 | columns VIEW | TABLE_NAME LIKE 'col%' |
| getTables_is_percent | information_schema / % | 否 | — | 3 | columns/schemata/tables VIEW | TABLE_NAME LIKE '%' |
| getTables_user_percent | m7_jdbc_metadata / % / TABLE | 否 | — | 1 | orders TABLE | TABLE_NAME LIKE '%' |
| getTables_user_types_null | types=null | 否 | — | 1 | orders TABLE | LIKE '%'；无 HAVING TABLE_TYPE |
| getTables_is_types_null | types=null | 否 | — | 3 | 三视图 VIEW | LIKE '%'；无 HAVING TABLE_TYPE |
| getTables_is_schemata | schemata | 否 | — | 1 | schemata VIEW | TABLE_NAME = 'schemata' |
| getTables_is_tables | tables | 否 | — | 1 | tables VIEW | TABLE_NAME = 'tables' |
| getColumns_is_col_percent | col% / % | 否 | — | 22 | columns 的 22 列 | TABLE_NAME LIKE 'col%' |
| getColumns_is_percent | % / % | 否 | — | 48 | 三视图列合计 | TABLE_NAME LIKE '%' |
| getColumns_user_percent | user % / % | 否 | — | 3 | id/label/amount | TABLE_NAME LIKE '%' |
| getPrimaryKeys_user | orders | 是 | 1146/42S02 | 0 | — | INFORMATION_SCHEMA.STATISTICS not found |
| getIndexInfo_user | unique=false | 是 | 1146/42S02 | 0 | — | STATISTICS not found |
| getImportedKeys_user | orders | 是 | 1146/42S02 | 0 | — | KEY_COLUMN_USAGE not found |

失败按实际错误记录，未改服务端。

## 3. getSchemas

| 驱动 | 抛错 | 行数 | 记录方式 |
| --- | --- | ---: | --- |
| 8.4.0 | 否 | 0 | 驱动自身行为：标记之间无元数据 SQL（本地空结果） |
| 9.7.0 | 否 | 0 | 驱动自身行为：WHERE FALSE，服务端 OK 0 行 |

不写成服务端漏返回。

## 仍未覆盖 / 非验收通过

- PrimaryKeys/IndexInfo/ImportedKeys 因缺虚拟表失败
- 未宣称 getColumns 语义验收通过
- 未覆盖更多 DatabaseMetaData API
- 不把 Connector/J、Go 驱动、DBeaver 记为验收通过
- 未实现/裁定 ALTER TABLE ADD/DROP COLUMN

## 产物

- tests/clients/jdbc_database_metadata/metadata-*-results.json
- tests/clients/jdbc_database_metadata_coverage/coverage-*-results.json
- tests/clients/jdbc_database_metadata_coverage/direct-compare-8.4.0.json
- tests/clients/jdbc_database_metadata_coverage/column-compare.json
- 日志目录抓包与 capture-call-map.json
