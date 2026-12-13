# M7：Connector/J `DatabaseMetaData` 本地重测记录（虚拟视图 TABLE_TYPE 改为 VIEW 后）

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、裁定文档、依赖 pin、`deny.toml`、`.github`。
>
> **本记录是 Connector/J 的 `DatabaseMetaData` 重测，不是 DBeaver 本身。** 本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，**不把 DBeaver 记为通过**。也不把 Connector/J 或 Go 驱动写成已全部验收通过。
>
> 「未抛错 / ok」仅表示该调用没有抛 `SQLException`，**不表示语义验收通过**。

## 环境

| 项 | 值 |
| --- | --- |
| 实现基线 | `94b98218ae0f3eff3e98113e29dffd3f22716185`（`m7-jdbc-metadata-system-view`：information_schema 虚拟视图 `TABLE_TYPE` 改为 `VIEW`） |
| 探测分支 | `m7-jdbc-database-metadata-system-view-retest` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest` |
| 父提交 | `94b98218ae0f3eff3e98113e29dffd3f22716185`（本测试提交的 git 父提交） |
| 构建来源提交 | `94b98218ae0f3eff3e98113e29dffd3f22716185`（构建前新工作树 HEAD，见日志目录 `build-source-commit.txt`） |
| `ferrolapd` 二进制 | **本轮在新工作树从 `94b98218` 重新构建**；`CARGO_TARGET_DIR=/opt/ferrolap/tmp/ferrolap-m7-jdbc-database-metadata-system-view-retest-target`；命令：`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`（`CARGO_HOME=/opt/ferrolap/cargo-home`，toolchain 1.100.0）；构建日志 `cargo-build.log` 显示 296 个 crate 被重新编译，`Finished` 退出码 0；sha256 `177d12dab891fce09d5ae1902f327d9a5802291885ff94a3e4ddf42765610679`。与旧二进制 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`、大小写重测二进制 `a83faedf22b563154e8ad7b2913ce6bc92bdadca241d5ec01ed3a7c1cd7565d6`、规划重测二进制 `f46dccf83970ae1a20eec912acd52da3346cece971379d536d443d55728f06a4`、实现检查目录二进制 `1ec6cd7dac852b160704fc793ee3b5782c9020943cb24431c0997333c3fff09e` **均不同**。未复用旧二进制，也未使用实现检查目录里的二进制 |
| 服务端监听 | `127.0.0.1:19042`（空闲，沿用；HTTP 关闭） |
| 抓包代理 | `127.0.0.1:60151` → 上游 `127.0.0.1:19042`，仅回环；`tests/clients/go_prepared_probe/capture_raw_frames.py` + `tests/clients/capture_proxy.py` |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**，压缩包 sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK**（复用，未重新下载） |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 连接串 | `jdbc:mysql://127.0.0.1:60151/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**。`Driver.getPropertyInfo` 默认值两版本均为 **`false`**；连接建立后读到的实际值均为 **`false`** |
| 测试数据 | 库 `m7_jdbc_metadata`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 日志目录 | `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/` |
| 探测时间（北京时间） | 2026-12-13 约 23:11 |

## 探测程序

路径：`tests/clients/jdbc_database_metadata/`（从 `e007ebf` 工作树 `/workspace/ferrolap-m7-jdbc-database-metadata-planning-retest/tests/clients/jdbc_database_metadata/` 复制 `DatabaseMetaDataProbe.java` / `run_probe.sh`，复制前后 sha256 一致，**未修改**）

- `DatabaseMetaDataProbe.java`：`4d37292952229704ced372bb8b9ddc9142395f4e8f760b2d5b2fa1ad8b8e9f65`
- `run_probe.sh`：`e94f67578dfb7cbafd5259990c0b9778f6e69dc9d6b52470a746a5737e76ede6`
- 调用集合：`getSchemas` / `getCatalogs` / `getTables`（用户库 `m7_jdbc_metadata` + `information_schema.columns`）/ `getColumns`（用户表 `orders` + `information_schema.columns`）
- 调用前后插入标记查询以便抓包对应
- 两版驱动均通过 Connector/J 实际连接本轮 `ferrolapd`（经回环抓包代理），不是内嵌会话重放

## 与上一轮 `e007ebf` 的对比

| 点 | 上一轮（`e007ebf`，规划实现后） | 本轮（`94b98218`，虚拟视图 `TABLE_TYPE` 改为 `VIEW`） |
| --- | --- | --- |
| information_schema 的 `getTables`（两版） | 未抛错，返回 **0 行**；直连显示三张虚拟视图源列 `TABLE_TYPE` 为 `SYSTEM VIEW` | 未抛错，返回 **1 行 `columns`**，结果 `TABLE_TYPE` 为 **`VIEW`** |
| 用户库 `getTables`（两版） | 1 行 `orders`，`TABLE_TYPE=TABLE` | 相同：1 行 `orders`，`TABLE_TYPE=TABLE` |
| `getColumns`（两版） | 用户表 3 行，information_schema.columns 22 行 | 相同：3 行 / 22 行，行内容与上一轮一致 |
| 1049 / 1210 / `Invalid function 'locate'` | 均未出现 | 均未出现（抓包中无错误响应） |

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 6 | 0 | 6 个调用均未抛 `SQLException` |
| 9.7.0 | 6 | 0 | 同上；两版各调用的列、列类型与行内容完全一致 |

## Connector/J 8.4.0 逐条结果

| 调用 | 参数 | 是否抛错 | 错误码 | 行数 | 结果列 / 关键列值 |
| --- | --- | --- | --- | ---: | --- |
| `getSchemas()` | 无参 | 否 | — | 0 | 列：`TABLE_SCHEM`、`TABLE_CATALOG`；0 行。抓包：BEFORE/AFTER 之间无服务端 SQL，是驱动自身行为，不是服务端漏返回 |
| `getCatalogs()` | 无参 | 否 | — | 2 | 列：`TABLE_CAT`；`information_schema`、`m7_jdbc_metadata`。抓包：`SHOW DATABASES` |
| `getTables` 用户库 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`%`，types=`TABLE` | 否 | — | 1 | 10 列（`TABLE_CAT, TABLE_SCHEM, TABLE_NAME, TABLE_TYPE, REMARKS, ...`）；行：`[m7_jdbc_metadata \| NULL \| orders \| TABLE \| (空串) \| NULL ...]`，即 **`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`**（别名值） |
| `getTables` information_schema | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，types=`VIEW,SYSTEM TABLE,TABLE` | 否 | — | **1** | 行：`[information_schema \| NULL \| columns \| VIEW \| (空串) \| NULL ...]`，即 **`TABLE_NAME=columns`，`TABLE_TYPE=VIEW`**。抓包原文：`TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)` |
| `getColumns` 用户表 | catalog=`m7_jdbc_metadata`，tableNamePattern=`orders`，columnNamePattern=`%` | 否 | — | 3 | 24 列；`id` INT(4) `COLUMN_SIZE` 10 不可空 REMARKS=`pk`；`label` VARCHAR(12) `COLUMN_SIZE` 20 可空 `CHAR_OCTET_LENGTH` 80；`amount` DECIMAL(3) 精度 10 小数 2 可空；`ORDINAL_POSITION` 1/2/3 |
| `getColumns` information_schema.columns | catalog=`information_schema`，tableNamePattern=`columns`，columnNamePattern=`%` | 否 | — | 22 | 24 列；`TABLE_CAT=information_schema`，`TABLE_NAME=columns`；首列 `TABLE_CATALOG`（VARCHAR, 12），末列 `SRS_ID`（BIGINT, -5），`ORDINAL_POSITION` 1..22 |

## Connector/J 9.7.0 逐条结果

| 调用 | 参数 | 是否抛错 | 错误码 | 行数 | 结果列 / 关键列值 |
| --- | --- | --- | --- | ---: | --- |
| `getSchemas()` | 无参 | 否 | — | 0 | 列：`TABLE_SCHEM`、`TABLE_CATALOG`；0 行。抓包：`FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ...` → OK，0 行，是驱动自身发出的恒假查询，不是服务端漏返回 |
| `getCatalogs()` | 无参 | 否 | — | 2 | 列：`TABLE_CAT`；`information_schema`、`m7_jdbc_metadata`。抓包：`SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` → OK |
| `getTables` 用户库 | 同 8.4.0 | 否 | — | 1 | 行：`[m7_jdbc_metadata \| NULL \| orders \| TABLE \| (空串) \| NULL ...]`，即 **`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`** |
| `getTables` information_schema | 同 8.4.0 | 否 | — | **1** | 行：`[information_schema \| NULL \| columns \| VIEW \| (空串) \| NULL ...]`，即 **`TABLE_NAME=columns`，`TABLE_TYPE=VIEW`**。抓包原文：`TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)` |
| `getColumns` 用户表 | 同 8.4.0 | 否 | — | 3 | 抓包先执行 `SELECT DEFAULT_COLLATION_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'information_schema'` → OK（`utf8mb4_general_ci`），再执行主查询 `FROM INFORMATION_SCHEMA.COLUMNS`（含 `LOCATE`、`COLLATE`）→ OK，3 行，值与 8.4.0 相同 |
| `getColumns` information_schema.columns | 同 8.4.0 | 否 | — | 22 | 校对规则已缓存，无 SCHEMATA 预查；22 行，值与 8.4.0 相同 |

## information_schema `getTables` 的核对

- 抓包原文（两版，`capture-raw.jsonl` 中 COM_QUERY 负载解码，与 `capture-events.jsonl` 一致）：条件为 **`TABLE_NAME = 'columns'`**（等号）。
- 两版驱动该调用均未抛错，返回 **1 行** `columns`，结果 `TABLE_TYPE` 为 **`VIEW`**，与本轮核对目标一致。行数符合目标只说明本次调用返回如此，不等于客户端验收通过。

## 直连对照（本轮重建二进制，直连 `127.0.0.1:19042`，Connector/J 8.4.0 执行普通查询）

日志：`/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/diagnostic-tables-type.log`（参考上一轮查询，本轮重新执行）。**直连对照不是客户端验收。**

| 对照项 | 结果 | 是否符合核对目标 |
| --- | --- | --- |
| 三张虚拟视图 `columns`、`schemata`、`tables` 的源列 `TABLE_TYPE` | 3 行，均为 **`VIEW`** | 符合 |
| `WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_TYPE = 'SYSTEM VIEW'` | **0 行**，不再匹配三张虚拟视图 | 符合 |
| 用户表 `orders` 的 `TABLE_TYPE` | `m7_jdbc_metadata \| orders \| BASE TABLE` | 符合 |

补充：`WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_TYPE = 'VIEW'` 返回 3 行（`columns`、`schemata`、`tables`，均为 `VIEW`）；套用驱动的 `CASE` 别名表达式查询 `columns`，别名 `TABLE_TYPE` 为 `VIEW`。

## 仍未覆盖 / 缺口

- DBeaver GUI 冒烟未做，**不记为通过**。
- Connector/J / Go 驱动未写成全部验收通过；本轮只记录客户端实际返回。
- `getColumns` 返回值只记录，**未与参考结果逐列比对**（如 `BUFFER_LENGTH`、`DATA_TYPE` 映射、`COLUMN_SIZE`）；两版 `getColumns` 均未抛错只表示没有 `SQLException`。
- `getSchemas` 0 行是驱动自身行为，未另做语义断言。
- 未覆盖其他 `DatabaseMetaData` 方法（`getPrimaryKeys`、`getIndexInfo`、`getImportedKeys` 等），未覆盖带通配符的 `tableNamePattern`（如 `col%`）或 `types=null`，未覆盖 `getTables` 列举 `schemata` / `tables` 虚拟视图本身。
- 未做 `COM_STMT_*`（抓包中为 0）；未测 `ALTER TABLE ADD/DROP COLUMN`。

## 日志

- `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/`：`ferrolapd.log`、`ferrolap.toml`、`client-checksums.txt`、`binary.sha256`、`binary.sha256.compare`、`build-source-commit.txt`、`cargo-build.log`、`probe-copy-sha256-before.txt`、`probe-copy-sha256-after.txt`、`metadata-*-results.json`、`metadata-*.run.log`、`metadata-*.stdout`、`capture-events.jsonl`、`capture-raw.jsonl`、`capture-call-map.json`、`capture-decoded.txt`、`diagnostic-tables-type.log`
