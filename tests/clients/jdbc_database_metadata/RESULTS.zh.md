# M7：Connector/J `DatabaseMetaData` 探测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`，未注册 `DphypJoinReorder`。
>
> **本记录是 Connector/J 的 `DatabaseMetaData` 探测，不是 DBeaver 本身。** 本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，**不把 DBeaver 记为通过**。
>
> 「成功 / ok」仅表示未抛 `SQLException`，**未另做语义断言**。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `4eb837c4bcc6edc6192a9509b5cdd2ed402830a5`（`m7-bi-probe-replay`） |
| 探测分支 | `m7-jdbc-database-metadata` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-database-metadata` |
| `ferrolapd` 二进制 | 复用 `/opt/ferrolap/tmp/ferrolap-m7-go-prepared-probe-target/debug/ferrolapd`，sha256 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`，与给定值一致。本轮未重新构建 |
| 服务端监听 | `127.0.0.1:19042`（HTTP 关闭） |
| 抓包代理 | `127.0.0.1:57103` → 上游 `127.0.0.1:19042`，仅回环；`capture_raw_frames.py` + `capture_proxy.py` |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**，sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK**（复用，未重新下载） |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 连接串 | `jdbc:mysql://127.0.0.1:<proxy>/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**。`Driver.getPropertyInfo` 默认值两版本均为 **`false`**；连接建立后读到的实际值均为 **`false`** |
| 测试数据 | 库 `m7_jdbc_metadata`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 日志目录 | `/workspace/ferrolap-m7-jdbc-database-metadata-logs/` |
| 探测时间（Asia/Shanghai） | 2026-12-13 约 20:55–21:00 CST |

## 探测程序

路径：`tests/clients/jdbc_database_metadata/`

- `DatabaseMetaDataProbe.java`：调用 `getSchemas` / `getCatalogs` / `getTables` / `getColumns`；用户库表与 `information_schema.columns`；调用前后插入标记查询以便抓包对应。
- `run_probe.sh`：本地启动辅助。

## 汇总

| 驱动 | 未抛错 | 报错 | 说明 |
| --- | ---: | ---: | --- |
| 8.4.0 | 2 | 4 | `getSchemas`、`getCatalogs` 未抛错；`getTables`/`getColumns` 四处均 `1049` |
| 9.7.0 | 0 | 6 | 六个调用全部 `1049/42000 database 'INFORMATION_SCHEMA' not found` |

根因观察（只记录，**本片不改实现**）：驱动发出的元数据 SQL 使用大写库名 `INFORMATION_SCHEMA`（例如 `FROM INFORMATION_SCHEMA.TABLES`），服务端在 `lower_case_table_names=0` 下按字面匹配，报 `database 'INFORMATION_SCHEMA' not found`。上一轮 BI 回放用小写 `information_schema` 的文本 SQL 可以成功。

## Connector/J 8.4.0 逐条结果

| 调用 | 参数 | 结果 | 结果列 / 返回行或错误 |
| --- | --- | --- | --- |
| `getSchemas()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_SCHEM` CHAR(1)、`TABLE_CATALOG` CHAR(1)；**0 行**。抓包：BEFORE/AFTER 标记之间**无服务端 SQL**（驱动本地空结果） |
| `getCatalogs()` | 无参 | 未抛错（无语义断言） | 列：`TABLE_CAT` VARCHAR(12)；**2 行**：`information_schema`、`m7_jdbc_metadata`。抓包：`SHOW DATABASES`（COM_QUERY 0x03） |
| `getTables` 用户库 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`%`，types=`TABLE` | **报错** | `1049/42000 database 'INFORMATION_SCHEMA' not found`。期望：返回含 `orders` 的表元数据。复现：同上连接串调用 `getTables` |
| `getTables` information_schema | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，types=`VIEW,SYSTEM TABLE,TABLE` | **报错** | 同上 `1049` |
| `getColumns` 用户表 | catalog=`m7_jdbc_metadata`，schemaPattern=null，tableNamePattern=`orders`，columnNamePattern=`%` | **报错** | 同上 `1049` |
| `getColumns` information_schema.columns | catalog=`information_schema`，schemaPattern=null，tableNamePattern=`columns`，columnNamePattern=`%` | **报错** | 同上 `1049` |

## Connector/J 9.7.0 逐条结果

| 调用 | 参数 | 结果 | 错误 |
| --- | --- | --- | --- |
| `getSchemas()` | 无参 | **报错** | `1049/42000 database 'INFORMATION_SCHEMA' not found`（抓包见 `INFORMATION_SCHEMA.SCHEMATA`） |
| `getCatalogs()` | 无参 | **报错** | 同上（`SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ...`） |
| `getTables` 用户库 | 同 8.4.0 | **报错** | 同上 |
| `getTables` information_schema | 同 8.4.0 | **报错** | 同上 |
| `getColumns` 用户表 | 同 8.4.0 | **报错** | 同上；抓包显示先查 `INFORMATION_SCHEMA.SCHEMATA` 校对规则即失败，**未发出** `COLUMNS` 主查询 |
| `getColumns` information_schema.columns | 同 8.4.0 | **报错** | 同上 |

## 抓包摘要

- 命令类型：元数据路径全部为 **`COM_QUERY` (0x03)**；未见 `COM_STMT_PREPARE` / `EXECUTE` / `CLOSE` / `RESET`（与 `useServerPrepStmts=false` 一致）。
- 连接 1 = 8.4.0，连接 2 = 9.7.0。
- 认证应答字节未写入日志（2 条仅记长度=60 与「认证应答字节，不记录」）。
- 完整 SQL 与调用对应见 `CAPTURE.zh.md` 与 `capture-call-map.json`。

## 原始输出

- `/workspace/ferrolap-m7-jdbc-database-metadata-logs/metadata-8.4.0.run.log`、`metadata-8.4.0-results.json`
- `/workspace/ferrolap-m7-jdbc-database-metadata-logs/metadata-9.7.0.run.log`、`metadata-9.7.0-results.json`
- `/workspace/ferrolap-m7-jdbc-database-metadata-logs/capture-events.jsonl`、`capture-raw.jsonl`、`capture-call-map.json`
- `/workspace/ferrolap-m7-jdbc-database-metadata-logs/ferrolapd.log`、`ferrolap.toml`、`client-checksums.txt`、`binary.sha256`
- 工作树副本：`tests/clients/jdbc_database_metadata/`

## 结论边界

本轮只说明：在 `sslMode=DISABLED`、`useServerPrepStmts` 保持驱动默认（实际 `false`）时，Connector/J **8.4.0** 与 **9.7.0** 的 `DatabaseMetaData.getTables` / `getColumns`（以及 9.7.0 的 `getSchemas` / `getCatalogs`）因服务端不接受大写 `INFORMATION_SCHEMA` 库名而失败；8.4.0 的 `getCatalogs`（`SHOW DATABASES`）与本地空 `getSchemas` 未抛错。

**这不是 DBeaver 验收，DBeaver 未测，不记为通过。** 也不把 Connector/J 或 Go 驱动写成已全部验收通过。本片未改实现。

## 仍未覆盖的缺口

1. **DBeaver**：未下载、未启动，GUI 冒烟未做。
2. `INFORMATION_SCHEMA` 大小写兼容未在本片修复或验收。
3. `getTables`/`getColumns` 成功路径下的结果列与行内容尚未拿到（因报错中断）。
4. Connector/J **26.10.0** 未测。
5. `useServerPrepStmts=true` 下 DatabaseMetaData 路径未测。
6. `getPrimaryKeys` / `getIndexInfo` / `getImportedKeys` 等其他 DatabaseMetaData API 未测。
7. `COM_STMT_RESET`、`ALTER TABLE ADD/DROP COLUMN` 按要求不做。
8. TLS 未覆盖。
