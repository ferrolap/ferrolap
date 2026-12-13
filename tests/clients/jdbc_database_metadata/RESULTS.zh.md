# M7：Connector/J `DatabaseMetaData` 规划实现后本地重测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、裁定文档、依赖 pin、`deny.toml`、`.github`。
>
> **本记录是 Connector/J 的 `DatabaseMetaData` 重测，不是 DBeaver 本身。** 本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，**不把 DBeaver 记为通过**。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「未抛错 / ok」仅表示该调用没有抛 `SQLException`，**不表示语义验收通过**。

## 环境

| 项 | 值 |
| --- | --- |
| 实现基线 | `2d03bcb672f0edfe430baa5f56347b4c3047e6da`（`m7-jdbc-metadata-planning`：HAVING 别名过滤、LOCATE 与 COLLATE 规划实现） |
| 探测分支 | `m7-jdbc-database-metadata-planning-retest` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-database-metadata-planning-retest` |
| 父提交 | `2d03bcb672f0edfe430baa5f56347b4c3047e6da`（本测试提交的 git 父提交） |
| 构建来源提交 | `2d03bcb672f0edfe430baa5f56347b4c3047e6da`（构建前新工作树 HEAD，见日志目录 `build-source-commit.txt`） |
| `ferrolapd` 二进制 | **本轮在新工作树从 `2d03bcb` 重新构建**；`CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-planning-retest-target`；命令：`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`（`CARGO_HOME=/opt/ferrolap/cargo-home`，toolchain 1.100.0）；sha256 `f46dccf83970ae1a20eec912acd52da3346cece971379d536d443d55728f06a4`。与旧二进制 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`、大小写重测二进制 `a83faedf22b563154e8ad7b2913ce6bc92bdadca241d5ec01ed3a7c1cd7565d6` **均不同**。未复用旧二进制，也未使用规划检查目录里的二进制 |
| 服务端监听 | `127.0.0.1:19042`（空闲，沿用；HTTP 关闭） |
| 抓包代理 | `127.0.0.1:51405` → 上游 `127.0.0.1:19042`，仅回环；`tests/clients/go_prepared_probe/capture_raw_frames.py` + `tests/clients/capture_proxy.py` |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**，压缩包 sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK**（复用，未重新下载） |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 连接串 | `jdbc:mysql://127.0.0.1:51405/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**。`Driver.getPropertyInfo` 默认值两版本均为 **`false`**；连接建立后读到的实际值均为 **`false`** |
| 测试数据 | 库 `m7_jdbc_metadata`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 日志目录 | `/workspace/ferrolap-m7-jdbc-database-metadata-planning-retest-logs/` |
| 探测时间（北京时间） | 2026-12-13 约 22:39–22:40 |

## 探测程序

路径：`tests/clients/jdbc_database_metadata/`（从 `8fbed63` 工作树复制 `DatabaseMetaDataProbe.java` / `run_probe.sh`，sha256 与来源一致，**未修改**）

- `getSchemas` / `getCatalogs` / `getTables`（用户库 `m7_jdbc_metadata` + `information_schema.columns`）/ `getColumns`（用户表 `orders` + `information_schema.columns`）
- 调用前后插入标记查询以便抓包对应
- 两版驱动均通过 Connector/J 实际连接本轮 `ferrolapd`（经回环抓包代理），不是内嵌会话重放

## 与上一轮 `8fbed63` 的对比

| 点 | 上一轮（`8fbed63`，大小写匹配后） | 本轮（`2d03bcb` 规划实现） |
| --- | --- | --- |
| `getTables`（两版，用户库与 information_schema） | `1210/HY000` HAVING 规划错误（`TABLE_TYPE` 别名） | **不再报 1210**；用户库返回 1 行 `orders`，`TABLE_TYPE=TABLE`；information_schema 返回 **0 行**（见下） |
| `getColumns`（两版，用户表与 information_schema.columns） | `1210/HY000 Invalid function 'locate'` | **不再报 locate 错误**；用户表返回 3 行，information_schema.columns 返回 22 行 |
| 1049 | 已消失 | 仍未出现 |

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 6 | 0 | 6 个调用均未抛 `SQLException`；其中 information_schema 的 `getTables` 返回 0 行 |
| 9.7.0 | 6 | 0 | 同上 |

## Connector/J 8.4.0 逐条结果

| 调用 | 参数 | 是否抛错 | 错误码 | 行数 | 结果列 / 关键列值 |
| --- | --- | --- | --- | ---: | --- |
| `getSchemas()` | 无参 | 否 | — | 0 | 列：`TABLE_SCHEM`、`TABLE_CATALOG`；0 行。抓包：BEFORE/AFTER 之间无服务端 SQL（驱动本地空结果） |
| `getCatalogs()` | 无参 | 否 | — | 2 | 列：`TABLE_CAT`；`information_schema`、`m7_jdbc_metadata`。抓包：`SHOW DATABASES` |
| `getTables` 用户库 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`%`，types=`TABLE` | 否 | — | 1 | 10 列（`TABLE_CAT, TABLE_SCHEM, TABLE_NAME, TABLE_TYPE, REMARKS, ...`）；行：`[m7_jdbc_metadata \| NULL \| orders \| TABLE \| (空串) \| NULL ...]`，即 **`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`**（别名值） |
| `getTables` information_schema | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，types=`VIEW,SYSTEM TABLE,TABLE` | 否 | — | **0** | 10 列同上，**0 行**。抓包原文：`TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)` |
| `getColumns` 用户表 | catalog=`m7_jdbc_metadata`，tableNamePattern=`orders`，columnNamePattern=`%` | 否 | — | 3 | 24 列；`id` INT(4) 不可空 REMARKS=`pk`；`label` VARCHAR(12) 可空；`amount` DECIMAL(3) 精度 10 小数 2 可空；`ORDINAL_POSITION` 1/2/3 |
| `getColumns` information_schema.columns | catalog=`information_schema`，tableNamePattern=`columns`，columnNamePattern=`%` | 否 | — | 22 | 24 列；`TABLE_CAT=information_schema`，`TABLE_NAME=columns`；首列 `TABLE_CATALOG`（VARCHAR, 12），末列 `SRS_ID`（BIGINT, -5），`ORDINAL_POSITION` 1..22 |

## Connector/J 9.7.0 逐条结果

| 调用 | 参数 | 是否抛错 | 错误码 | 行数 | 结果列 / 关键列值 |
| --- | --- | --- | --- | ---: | --- |
| `getSchemas()` | 无参 | 否 | — | 0 | 列：`TABLE_SCHEM`、`TABLE_CATALOG`；0 行（`WHERE FALSE`）。抓包：`FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ...` → OK |
| `getCatalogs()` | 无参 | 否 | — | 2 | 列：`TABLE_CAT`；`information_schema`、`m7_jdbc_metadata`。抓包：`SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` → OK |
| `getTables` 用户库 | 同 8.4.0 | 否 | — | 1 | 行：`[m7_jdbc_metadata \| NULL \| orders \| TABLE \| (空串) \| NULL ...]`，即 **`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`** |
| `getTables` information_schema | 同 8.4.0 | 否 | — | **0** | **0 行**。抓包原文：`TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)` |
| `getColumns` 用户表 | 同 8.4.0 | 否 | — | 3 | 抓包先执行 `SELECT DEFAULT_COLLATION_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'information_schema'` → OK（`utf8mb4_general_ci`），再执行主查询 `FROM INFORMATION_SCHEMA.COLUMNS`（含 `LOCATE`、`COLLATE utf8mb4_general_ci`）→ OK，3 行，值与 8.4.0 相同 |
| `getColumns` information_schema.columns | 同 8.4.0 | 否 | — | 22 | 校对规则已缓存，无 SCHEMATA 预查；22 行，值与 8.4.0 相同 |

## information_schema `getTables` 返回 0 行的观察

- 两版驱动该调用均未抛错，但返回 **0 行**，如实记录；既不记为失败，也不记为通过。
- 补充诊断（探测结束后，用同一二进制直连 `127.0.0.1:19042`，Connector/J 8.4.0 执行普通查询，日志 `diagnostic-tables-type.log`）：`SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'information_schema'` 返回 3 行，`columns` / `schemata` / `tables` 的 `TABLE_TYPE` 均为 **`SYSTEM VIEW`**；套用驱动的 `CASE` 别名表达式后 `columns` 的别名 `TABLE_TYPE` 仍为 `SYSTEM VIEW`。
- 因此该调用的 `HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',...)` 不匹配 `SYSTEM VIEW`，与 0 行一致。这是对本轮结果的观察，不是语义验收结论。

## 仍未覆盖 / 缺口

- DBeaver GUI 冒烟未做，**不记为通过**。
- Connector/J / Go 驱动未写成全部验收通过；本轮只记录客户端实际返回。
- 「未抛错」未做完整语义断言：例如 `getSchemas` 0 行、information_schema `getTables` 0 行是否符合期望产品语义，未裁定。
- `getColumns` 返回值只记录，未与参考结果逐列比对（如 `BUFFER_LENGTH`、`DATA_TYPE` 映射）。
- 未覆盖其他 `DatabaseMetaData` 方法（`getPrimaryKeys`、`getIndexInfo`、`getImportedKeys` 等），未覆盖带通配符的 `tableNamePattern`（如 `col%`）或 `types=null`。
- 未做 `COM_STMT_*`（抓包中为 0）；未测 `ALTER TABLE ADD/DROP COLUMN`。

## 日志

- `/workspace/ferrolap-m7-jdbc-database-metadata-planning-retest-logs/`：`ferrolapd.log`、`ferrolap.toml`、`client-checksums.txt`、`binary.sha256`、`build-source-commit.txt`、`cargo-build.log`、`metadata-*-results.json`、`metadata-*.run.log`、`capture-events.jsonl`、`capture-raw.jsonl`、`capture-call-map.json`、`diagnostic-tables-type.log`、`CAPTURE.zh.md`、`RESULTS.zh.md`
