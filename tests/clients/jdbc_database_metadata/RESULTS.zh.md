# M7：Connector/J `DatabaseMetaData` 大小写匹配重测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`，未注册 `DphypJoinReorder`。
>
> **本记录是 Connector/J 的 `DatabaseMetaData` 重测，不是 DBeaver 本身。** 本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，**不把 DBeaver 记为通过**。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「成功 / ok」仅表示未抛 `SQLException`，**未另做语义断言**。

## 环境

| 项 | 值 |
| --- | --- |
| 实现基线 | `61f11f2fc6961342c7b97d7965d6556a7538b912`（`m7-information-schema-case`：information_schema 库名/视图名 ASCII 大小写不敏感匹配） |
| 探测分支 | `m7-jdbc-database-metadata-case-retest` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest` |
| 父提交 | `f6fd585fe884049482adb34c7153977a5968c72a` |
| `ferrolapd` 二进制 | **本轮从 `61f11f2` 重新构建**；`CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-case-retest-target`；命令：`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`（`CARGO_HOME=/opt/ferrolap/cargo-home`，toolchain 1.100.0）；sha256 `a83faedf22b563154e8ad7b2913ce6bc92bdadca241d5ec01ed3a7c1cd7565d6`。与旧二进制 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3` **不同**。构建源提交记录见日志目录 `build-source-commit.txt` |
| 服务端监听 | `127.0.0.1:19042`（HTTP 关闭） |
| 抓包代理 | `127.0.0.1:52451` → 上游 `127.0.0.1:19042`，仅回环；`capture_raw_frames.py` + `capture_proxy.py` |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**，压缩包 sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK**（复用，未重新下载） |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 连接串 | `jdbc:mysql://127.0.0.1:52451/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**。`Driver.getPropertyInfo` 默认值两版本均为 **`false`**；连接建立后读到的实际值均为 **`false`** |
| 测试数据 | 库 `m7_jdbc_metadata`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 日志目录 | `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/` |
| 探测时间（Asia/Shanghai） | 2026-12-13 约 21:41–21:43 CST |

## 探测程序

路径：`tests/clients/jdbc_database_metadata/`（从上一轮工作树复制 `DatabaseMetaDataProbe.java` / `run_probe.sh`，调用参数与上一轮相同）

- `getSchemas` / `getCatalogs` / `getTables`（用户库 + `information_schema.columns`）/ `getColumns`（用户表 + `information_schema.columns`）
- 调用前后插入标记查询以便抓包对应

## 与上一轮 `1049` 的对比

| 点 | 上一轮（`e78c083`，旧二进制） | 本轮（`61f11f2` 大小写匹配实现） |
| --- | --- | --- |
| 根因 | 驱动发出大写 `INFORMATION_SCHEMA.*`，服务端报 `1049/42000 database 'INFORMATION_SCHEMA' not found` | **不再出现 1049**；大写库名/视图名可解析到虚拟库 |
| 8.4.0 `getSchemas`/`getCatalogs` | 未抛错（本地空 / `SHOW DATABASES`） | 仍未抛错（行为同前） |
| 9.7.0 `getSchemas`/`getCatalogs` | **全部 1049**（`INFORMATION_SCHEMA.SCHEMATA`） | **未抛错**：`INFORMATION_SCHEMA.SCHEMATA` 查询成功 |
| 8.4.0/9.7.0 `getTables`/`getColumns` | **1049** | **改为 1210/HY000**（规划错误，见下） |

本轮失败不再是库名大小写，而是后续 SQL 语义/函数支持缺口（只记录，**本片不改实现**）。

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 2 | 4 | `getSchemas`、`getCatalogs` 未抛错；`getTables`×2 / `getColumns`×2 为 1210 |
| 9.7.0 | 2 | 4 | 同上；`getSchemas`/`getCatalogs` 相对上一轮由 1049 变为未抛错 |

## Connector/J 8.4.0 逐条结果

| 调用 | 参数 | 结果 | 结果列 / 返回行或错误 |
| --- | --- | --- | --- |
| `getSchemas()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_SCHEM` CHAR(1)、`TABLE_CATALOG` CHAR(1)；**0 行**。抓包：BEFORE/AFTER 之间**无服务端 SQL**（驱动本地空结果） |
| `getCatalogs()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_CAT` VARCHAR(12)；**2 行**：`information_schema`、`m7_jdbc_metadata`。抓包：`SHOW DATABASES`（COM_QUERY 0x03） |
| `getTables` 用户库 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`%`，types=`TABLE` | **报错** | `1210/HY000 Error during planning: HAVING clause references: information_schema.tables.TABLE_TYPE IN (...) must appear in the GROUP BY clause or be used in an aggregate function`。抓包发出 `FROM INFORMATION_SCHEMA.TABLES`（大写），**已通过库名解析**后在规划阶段失败。期望：返回含 `orders` 的表元数据。复现：同上连接串调用 `getTables` |
| `getTables` information_schema | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，types=`VIEW,SYSTEM TABLE,TABLE` | **报错** | 同上 `1210` HAVING/`TABLE_TYPE`；抓包 `FROM INFORMATION_SCHEMA.TABLES ... TABLE_NAME LIKE 'columns'` |
| `getColumns` 用户表 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`orders`，columnNamePattern=`%` | **报错** | `1210/HY000 Error during planning: Invalid function 'locate'`。抓包 `FROM INFORMATION_SCHEMA.COLUMNS`（含 `LOCATE(...)` 类型映射）。期望：返回 `orders` 列元数据 |
| `getColumns` information_schema.columns | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，columnNamePattern=`%` | **报错** | 同上 `locate` 无效 |

## Connector/J 9.7.0 逐条结果

| 调用 | 参数 | 结果 | 结果列 / 返回行或错误 |
| --- | --- | --- | --- |
| `getSchemas()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_SCHEM` CHAR(1)、`TABLE_CATALOG` CHAR(1)；**0 行**（`WHERE FALSE`）。抓包：`FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ...` → **OK**（上一轮此处 1049） |
| `getCatalogs()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_CAT` VARCHAR(12)；**2 行**：`information_schema`、`m7_jdbc_metadata`。抓包：`SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` → **OK** |
| `getTables` 用户库 | 同 8.4.0 | **报错** | `1210` HAVING/`TABLE_TYPE`；抓包 `FROM INFORMATION_SCHEMA.TABLES`（含 `sys` 分支） |
| `getTables` information_schema | 同 8.4.0 | **报错** | 同上 `1210` |
| `getColumns` 用户表 | 同 8.4.0 | **报错** | 抓包先成功执行 `SELECT DEFAULT_COLLATION_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'information_schema'`（上一轮在此即 1049，主 COLUMNS 未发出），随后主查询 `FROM INFORMATION_SCHEMA.COLUMNS` 因 `LOCATE` 报 `1210` |
| `getColumns` information_schema.columns | 同 8.4.0 | **报错** | `1210` `Invalid function 'locate'`（校对规则已缓存，本调用未再发 SCHEMATA 预查） |

## 仍未覆盖 / 缺口

- DBeaver GUI 冒烟未做，**不记为通过**。
- Connector/J / Go 驱动未写成全部验收通过。
- `getTables` 仍被 DataFusion 对 `HAVING`/`TABLE_TYPE` 的规划限制挡住（库名已通）。
- `getColumns` 仍缺 `LOCATE` 函数（库名已通；9.7.0 校对规则预查已通）。
- 未做 `COM_STMT_RESET`；未测 `ALTER TABLE ADD/DROP COLUMN`。
- 「未抛错」未做结果语义断言（例如 `getSchemas` 0 行是否符合期望产品语义）。

## 日志

- `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/`：`ferrolapd.log`、`ferrolap.toml`、`client-checksums.txt`、`binary.sha256`、`build-source-commit.txt`、`cargo-build.log`、`metadata-*-results.json`、`metadata-*.run.log`、`capture-events.jsonl`、`capture-raw.jsonl`、`capture-call-map.json`、`CAPTURE.zh.md`、`RESULTS.zh.md`
