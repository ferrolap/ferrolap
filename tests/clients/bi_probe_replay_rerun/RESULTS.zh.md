# M7-01 BI 探测语句回放 — 本地重跑记录

> **本地重跑，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`、opensrv pin。
>
> **这是经 Connector/J 8.4.0 和 9.7.0 的 BI 探测语句回放重跑，不是 DBeaver 验收。** 本轮没有下载、安装或启动 DBeaver，GUI 冒烟（连接、浏览库表、查看列、执行查询）仍记为**未测**。**不把 M7-01 或 M7 写成通过，也不把 Connector/J 或 Go 驱动写成已全部验收通过。**

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `6456d7ae4346171c643a2c80847933e9a0bbfdf1`（`m7-acceptance-type-gaps`） |
| 重跑分支 | `m7-bi-probe-rerun` |
| 工作树 | `/workspace/ferrolap-m7-bi-probe-rerun` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-bi-probe-rerun-target`（新建，未复用旧二进制） |
| 构建来源 | 本工作树 `6456d7a`，`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；`CARGO_HOME=/opt/ferrolap/cargo-home`；toolchain 1.100.0 |
| `ferrolapd` | `/opt/ferrolap/tmp/ferrolap-m7-bi-probe-rerun-target/debug/ferrolapd`，sha256 `8e2dc3dfcba9a9ad7640027ee8e4c4c06f5c8674a46f2e1c51297cc44eaeca28`（见 `binary.sha256`、`build-source-commit.txt`） |
| 服务端监听 | `127.0.0.1:19061`（HTTP 关闭） |
| 抓包代理 | `tests/clients/go_prepared_probe/capture_raw_frames.py`（基于 `capture_proxy.py`）；8.4.0：`127.0.0.1:36955`，9.7.0：`127.0.0.1:44461`，均转发到 `19061` |
| JDK | Eclipse Temurin 25.0.5.1+2-LTS，sha256 校验 **OK** |
| Connector/J 8.4.0 / 9.7.0 | sha256 校验均 **OK**（见 `client-checksums.txt`） |
| 连接串 | `jdbc:mysql://127.0.0.1:<代理端口>/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**，保持驱动默认。本次重新确认：两个版本驱动报告的默认值都是 `false`，连接后读到的实际值也都是 `false` |
| 执行方式 | `java.sql.Statement`（文本协议）；抓包中所有命令都是 `COM_QUERY`，没有 `COM_STMT_*` |
| 测试数据 | 库 `m7_bi_replay`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 仓库外日志 | `/workspace/ferrolap-m7-bi-probe-rerun-logs/`（raw 帧、ferrolapd.log、配置） |
| 重跑时间（Asia/Shanghai） | 2026-12-14 约 19:24 CST |

## 程序

- `BiProbeReplay.java`：与 `tests/clients/bi_probe_replay/BiProbeReplay.java` 逐字节相同（沿用旧建库、建表和 9 条语句的完整文本）。
- `DatabaseMetaDataRerunProbe.java`：单独调用 JDBC `DatabaseMetaData`，在同一服务端、同一库上运行；每次调用前后插入标记查询。
- `decode_capture.py`：把抓包事件日志整理成按连接、按顺序的命令清单。

## 9 条回放结果

「执行成功」只表示语句没有报错并能读出结果集，不判定 BI 语义是否对齐 MySQL。

| # | 语句 | 8.4.0 | 9.7.0 | 结果列 | 关键返回值 |
| --- | --- | --- | --- | --- | --- |
| 1 | `SHOW VARIABLES LIKE 'autocommit'` | 执行成功 | 执行成功 | `Variable_name`、`Value`（2 列） | 1 行：`autocommit` = `ON` |
| 2 | `SHOW VARIABLES LIKE '%'` | 执行成功 | 执行成功 | `Variable_name`、`Value`（2 列） | 26 行。`autocommit`=`ON`、`character_set_server`=`utf8mb4`、`lower_case_table_names`=`0`、`version_comment`=`Ferrolap`、`max_allowed_packet`=`67108864`；`character_set_results` 为 NULL |
| 3 | `SHOW FULL COLUMNS FROM m7_bi_replay.orders` | 执行成功 | 执行成功 | `Field`、`Type`、`Collation`、`Null`、`Key`、`Default`、`Extra`、`Privileges`、`Comment`（9 列） | 3 行：`id` / `INT` / NULL / `NO` / `MUL` / `pk`；`label` / `VARCHAR(20)` / `YES`；`amount` / `DECIMAL(10,2)` / `YES` |
| 4 | `SHOW FULL COLUMNS FROM information_schema.columns` | 执行成功 | 执行成功 | 同上 9 列 | 22 行，从 `TABLE_CATALOG` 到 `SRS_ID`；Collation 全部为 NULL |
| 5 | `SHOW WARNINGS`（紧接 `SET unknown_setting = 7`） | 执行成功 | 执行成功 | `Level`、`Code`、`Message`（3 列） | 1 行：`Warning` / `1193` / `Unknown system variable 'unknown_setting'`。前置 `SET` 执行成功，OK 包 warnings=1，JDBC `getWarnings()` 得到 `1193/HY000 Unknown system variable 'unknown_setting'` |
| 6 | `SELECT CONNECTION_ID()` | 执行成功 | 执行成功 | `CONNECTION_ID()`（1 列，BIGINT UNSIGNED） | 8.4.0：`1`；9.7.0：`3`（旧记录为 `2`，见下） |
| 7 | `SELECT * FROM information_schema.schemata ORDER BY SCHEMA_NAME` | 执行成功 | 执行成功 | `CATALOG_NAME`、`SCHEMA_NAME`、`DEFAULT_CHARACTER_SET_NAME`、`DEFAULT_COLLATION_NAME`、`SQL_PATH`（5 列） | 2 行：`def` / `information_schema` / `utf8mb4` / `utf8mb4_general_ci` / NULL；`def` / `m7_bi_replay` / `utf8mb4` / `utf8mb4_general_ci` / NULL |
| 8 | `SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_bi_replay'` | 执行成功 | 执行成功 | 21 列（`TABLE_CATALOG` … `TABLE_COMMENT`） | 1 行：`def` / `m7_bi_replay` / `orders` / `BASE TABLE`；`ENGINE` 等统计类列为 NULL，`TABLE_COMMENT` 为空串 |
| 9 | `SELECT * FROM information_schema.columns WHERE TABLE_SCHEMA = 'm7_bi_replay' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION` | 执行成功 | 执行成功 | 22 列（`TABLE_CATALOG` … `SRS_ID`） | 3 行：`id` / 1 / `NO` / `int` / `INT` / `COLUMN_KEY`=`MUL` / `pk`；`label` / 2 / `YES` / `varchar` / `VARCHAR(20)` / `utf8mb4` / `utf8mb4_general_ci`；`amount` / 3 / `YES` / `decimal` / `DECIMAL(10,2)` |

汇总：8.4.0 为 9 条执行成功、0 条报错；9.7.0 为 9 条执行成功、0 条报错。

### 与旧记录（基线 `efb4af7`，`tests/clients/bi_probe_replay/`）的差异

逐条比较结果 JSON 的 `sql`、`ok`、`error`、`columns`、`columnTypes`、`rowCount`、`rows`、`extra`：

- 8.4.0：9 条全部一致。
- 9.7.0：只有 `SELECT CONNECTION_ID()` 不同，旧记录为 `2`，本次为 `3`。原因是本次 9.7.0 回放之前，8.4.0 的 DatabaseMetaData 程序在同一服务端上多开了一个连接（连接编号 2），所以 9.7.0 回放连接是 3。其余 8 条全部一致。

## 抓包：实际发出的语句文本和顺序

详见 `CAPTURE.zh.md`、`capture-8.4.0-decoded.txt`、`capture-9.7.0-decoded.txt`。

## DatabaseMetaData 调用（只记录，不代表 DBeaver 浏览库表已验收）

两个版本 7 次调用都没有抛错。`databaseProductName` / `databaseProductVersion` 为 `MySQL` / `8.0.33-ferrolap`。

| 调用 | 8.4.0 | 9.7.0 | 返回列 | 返回行 |
| --- | --- | --- | --- | --- |
| `getSchemas()` | 未抛错，0 行 | 未抛错，0 行 | `TABLE_SCHEM`、`TABLE_CATALOG` | 0 行。8.4.0 在标记之间**没有发出任何语句**；9.7.0 发出 `SELECT SCHEMA_NAME AS TABLE_SCHEM, CATALOG_NAME AS TABLE_CATALOG FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ORDER BY TABLE_CATALOG, TABLE_SCHEM`。这是驱动行为，与旧 `jdbc_database_metadata/RESULTS.zh.md` 记录一致 |
| `getCatalogs()` | 未抛错，2 行 | 未抛错，2 行 | `TABLE_CAT` | `information_schema`；`m7_bi_replay`。8.4.0 发出 `SHOW DATABASES`；9.7.0 发出 `SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` |
| `getTables("m7_bi_replay", null, "%", ["TABLE"])` | 未抛错，1 行 | 未抛错，1 行 | `TABLE_CAT`、`TABLE_SCHEM`、`TABLE_NAME`、`TABLE_TYPE`、`REMARKS`、`TYPE_CAT`、`TYPE_SCHEM`、`TYPE_NAME`、`SELF_REFERENCING_COL_NAME`、`REF_GENERATION`（10 列） | `m7_bi_replay` / NULL / `orders` / `TABLE` / 空串 / 其余 NULL |
| `getTables("m7_bi_replay", null, "%", null)` | 未抛错，1 行 | 未抛错，1 行 | 同上 10 列 | 同上 1 行 |
| `getTables("information_schema", null, "%", ["VIEW","SYSTEM TABLE","TABLE"])` | 未抛错，7 行 | 未抛错，7 行 | 同上 10 列 | `columns`、`key_column_usage`、`referential_constraints`、`schemata`、`statistics`、`table_constraints`、`tables`，`TABLE_TYPE` 均为 `VIEW` |
| `getColumns("m7_bi_replay", null, "orders", "%")` | 未抛错，3 行 | 未抛错，3 行 | 24 列（`TABLE_CAT` … `IS_GENERATEDCOLUMN`） | `id` / 4 / `INT` / 10 / NULLABLE 0 / REMARKS `pk` / 1 / `NO`；`label` / 12 / `VARCHAR` / 20 / 1 / 2 / `YES` / CHAR_OCTET_LENGTH 80；`amount` / 3 / `DECIMAL` / 10 / DECIMAL_DIGITS 2 / 1 / 3 / `YES` |
| `getColumns("information_schema", null, "columns", "%")` | 未抛错，22 行 | 未抛错，22 行 | 同上 24 列 | 22 行，`TABLE_CATALOG` … `SRS_ID` |

两个版本的返回列和返回行一致。完整内容见 `metadata-8.4.0-results.json`、`metadata-9.7.0-results.json`。

## 观察（未改实现）

- `SHOW FULL COLUMNS` 和 `information_schema.columns` 对 `DUPLICATE KEY (id)` 的 `id` 列，`Key` / `COLUMN_KEY` 仍为 `MUL`，与旧记录相同。只记录，不判定。
- `information_schema.tables` 的 `ENGINE`、`TABLE_ROWS` 等列仍为 NULL，与旧记录相同。只记录，不判定。
- `getSchemas()` 返回 0 行是驱动自身行为（8.4.0 不发语句，9.7.0 发 `WHERE FALSE`），不写成服务端漏返回。
- 服务端日志 `ferrolapd.log` 中没有 panic。
- 本轮没有发现回放或 DatabaseMetaData 调用失败。

## 口径说明

- 抓包中，`SET unknown_setting = 7` 之后出现**两次** `SHOW WARNINGS`：第一次来自程序里的 `st.getWarnings()`（Connector/J 通过 `SHOW WARNINGS` 取警告），第二次才是回放程序显式执行的 `SHOW WARNINGS`。两次都返回同一行警告。
- 8.4.0 在每条 DDL/DML 之前会额外发出 `SELECT @@session.transaction_read_only`，这是驱动内部语句，不是回放语句。
- 提交的事件日志 `capture-*-events.jsonl` 已删除服务端 greeting 中的 `scramble` 字段；认证应答字节在 raw 帧日志中只记长度，未写入本目录。

## 文件

- `replay-8.4.0-results.json`、`replay-8.4.0.run.log`、`replay-9.7.0-results.json`、`replay-9.7.0.run.log`
- `metadata-8.4.0-results.json`、`metadata-8.4.0.run.log`、`metadata-9.7.0-results.json`、`metadata-9.7.0.run.log`
- `capture-*-events.jsonl`、`capture-*-decoded.txt`、`CAPTURE.zh.md`
- `binary.sha256`、`build-source-commit.txt`、`client-checksums.txt`

## 仍未覆盖

1. DBeaver：未安装，GUI 冒烟未测；DBeaver 实际发出的语句文本和顺序没有抓包。
2. 默认 `useServerPrepStmts=false` 下用 `PreparedStatement` 回放这些语句：未测。
3. Connector/J 26.10.0：未测。
4. TLS：只在回环明文连接上重跑。
