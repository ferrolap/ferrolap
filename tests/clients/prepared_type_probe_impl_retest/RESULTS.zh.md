# M7 预处理参数类型实现 — 客户端重测记录

> 本地重测，只记录。未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`、opensrv pin。未实现 `ALTER TABLE ADD/DROP COLUMN`，未发送 `COM_STMT_RESET`。未把 Go 驱动、Connector/J 或图形客户端写成验收通过。DBeaver 未安装，记为未测。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `98b78b468e85652a5ce2b2fa35c434964db288a9`（`m7-prepared-type-impl`） |
| 重测分支 | `m7-prepared-type-impl-retest` |
| 工作树 | `/workspace/ferrolap-m7-prepared-type-impl-retest` |
| 父提交 | `96ceda08f985016c61652c4187cbc5f3ecaf7607` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-impl-retest-target`（新建，未复用旧二进制） |
| 构建来源 | 本工作树 `98b78b4`，`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；`CARGO_HOME=/opt/ferrolap/cargo-home`；toolchain 1.100.0 |
| `ferrolapd` | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-impl-retest-target/debug/ferrolapd`，sha256 `a3b25c6020c31700c66105f55a45437ae3165c843a93de86321341a2699a34de` |
| 服务端监听 | `127.0.0.1:19050`（HTTP 关闭） |
| 抓包代理 | `127.0.0.1:50629` → 上游 `19050`（上次 57995 未占用，本轮系统分配 50629） |
| Go | go1.27.3，`github.com/go-sql-driver/mysql@v1.9.2`，`GOPROXY=off`，`interpolateParams` 默认 false |
| Connector/J | 8.4.0 / 9.7.0，`useServerPrepStmts=true`，`sslMode=DISABLED`；JDK / jar 校验见 `client-checksums.txt`（与任务给定一致） |
| 建表 | `m7_prep_type.typed`：`id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY, j JSON` |
| 仓库外日志 | `/workspace/ferrolap-m7-prepared-type-impl-retest-logs/`（含 raw 帧、ferrolapd.log） |

## 探测程序

路径：`tests/clients/prepared_type_probe_impl_retest/`

- 沿用 `prepared_type_probe` 的 Go / Connector/J 探测与 `decode_execute_params.py`，并增加 JSON 列与隔离 `NullOnly`
- `go/main.go`：参数绑定 + 结果解码 + JSON
- `jdbc/PreparedTypeProbe.java`：每用例独立连接；`PROBE_INCLUDE_NULL=0` 跳过 setNull
- `jdbc/NullOnly.java`：单独重跑 `setNull(INTEGER)`，并在同连接上 `SELECT 1` 验证连接仍可用

## 1. 参数绑定（带 `?` 的 SELECT）

### 1.1 Go 驱动（默认服务端预处理）

| 用例 | SQL | 客户端绑定 | 抓包类型 | 抛错 | errno/SQLSTATE | 返回 |
| --- | --- | --- | --- | --- | --- | --- |
| NULL | `SELECT id FROM typed WHERE id = ?` | `nil` | `NULL`(0x06)，null bitmap=01，new_params_bound=1 | 否 | — | `ids=[]` |
| 布尔 | `... WHERE b = ?` | `bool true` | `TINY`(0x01) | 否 | — | `ids=[1]` |
| 整数 | `... WHERE i = ?` | `int64 42` | `LONGLONG` | 否 | — | `ids=[1]` |
| 浮点 | `... WHERE f = ?` | `float64 3.5` | `DOUBLE`(0x05) | 否 | — | `ids=[1]` |
| DECIMAL | `... WHERE d = ?` | `string "12.34"` | `STRING`(0xfe) | 否 | — | `ids=[1]` |
| DATE | `... WHERE dt = ?` | `time.Time` | `STRING`(0xfe)（非原生 DATE） | 否 | — | `ids=[1]` |
| DATETIME | `... WHERE ts = ?` | `time.Time` | `STRING`(0xfe)（非原生 DATETIME） | 否 | — | `ids=[1]` |
| 字符串 | `... WHERE s = ?` | `string` | `STRING` | 否 | — | `ids=[1]` |
| UTF-8 字节 | `... WHERE s = ?` | `[]byte("hello")` | `STRING` | 否 | — | `ids=[1]` |
| 非 UTF-8 `0x00FF` | `... WHERE vb = ?` | `[]byte{0x00,0xFF}` | `STRING` | 否 | — | `ids=[1]` |
| JSON | `... WHERE j = ?` | `string {"a":1}` | `STRING` | 否 | — | `ids=[1]` |
| `SELECT ?` INT/字符串/浮点 | `SELECT ?` | int64 / string / float64 | LONGLONG / STRING / DOUBLE | 否 | — | 7 / abc / 1.25 |

### 1.2 Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）

两版非 NULL 矩阵行为一致；正式矩阵 `PROBE_INCLUDE_NULL=0`，NULL 见第 3 节隔离重测。

| 用例 | SQL | 客户端绑定 | 抓包类型 | 抛错 | errno/SQLSTATE | 返回 |
| --- | --- | --- | --- | --- | --- | --- |
| 布尔 | `... WHERE b = ?` | `setBoolean(true)` | `TINY` | 否 | — | `ids=[1]` |
| 整数 | `... WHERE i = ?` | `setLong(42)` | `LONGLONG` | 否 | — | `ids=[1]` |
| 浮点 | `... WHERE f = ?` | `setDouble(3.5)` | `DOUBLE` | 否 | — | `ids=[1]` |
| DECIMAL | `... WHERE d = ?` | `setBigDecimal` | `NEWDECIMAL`(0xf6) | 否 | — | `ids=[1]` |
| DATE | `... WHERE dt = ?` | `setDate` | `DATE`(0x0a) | 否 | — | `ids=[1]` |
| DATETIME | `... WHERE ts = ?` | `setTimestamp` | `TIMESTAMP`(0x07) | 否 | — | `ids=[1]` |
| 字符串 | `... WHERE s = ?` | `setString` | `VAR_STRING` | 否 | — | `ids=[1]` |
| UTF-8 字节 | `... WHERE s = ?` | `setBytes(utf8)` | `VAR_STRING` | 否 | — | `ids=[1]` |
| 非 UTF-8 `0x00FF` | `... WHERE vb = ?` | `setBytes(0x00FF)` | `VAR_STRING` | 否 | — | `ids=[1]` |
| JSON | `... WHERE j = ?` | `setString({"a":1})` | `VAR_STRING` | 否 | — | `ids=[1]` |
| `SELECT ?` INT/字符串/浮点 | `SELECT ?` | setLong / setString / setDouble | LONGLONG / VAR_STRING / DOUBLE | 否 | — | 成功 |

## 2. 结果解码（EXECUTE 二进制行）

均经 Prepare + Execute。三端均成功。

### 2.1 Go

| 用例 | 返回值 | 客户端看到的类型 |
| --- | --- | --- |
| BOOL | `1` | db=TINYINT / go=int64 |
| INT | `42` | BIGINT / int64 |
| FLOAT | `3.5` | DOUBLE / float64 |
| DECIMAL | `12.34`（`[]uint8`） | DECIMAL / []uint8 |
| DATE | `2024-06-15`（`[]uint8`） | DATE / []uint8（DSN 未设 `parseTime`） |
| DATETIME | `2024-06-15 13:45:30.000000` | DATETIME / []uint8 |
| STRING | `hello` | VARCHAR / []uint8 |
| VARBINARY | `0x00FF` | BLOB / []uint8 |
| JSON | `{"a":1}` | JSON / []uint8 |
| NULL 字面量 | `NULL` | INT / nil |
| 多列 | 同上拼接（含 JSON） | 混合 |

### 2.2 Connector/J 8.4.0 / 9.7.0

| 用例 | 返回值 | 客户端看到的类型 |
| --- | --- | --- |
| BOOL | `true` | BIT / Boolean |
| INT | `42` | BIGINT / Long |
| FLOAT | `3.5` | DOUBLE / Double |
| DECIMAL | `12.34` | DECIMAL / BigDecimal |
| DATE | `2024-06-15` | DATE / java.sql.Date |
| DATETIME | `2024-06-15T13:45:30` | DATETIME / LocalDateTime |
| STRING | `hello` | VARCHAR / String |
| VARBINARY | `0x00FF` | BLOB / byte[] |
| JSON | `{"a":1}` | JSON / String |
| NULL 字面量 | `NULL` | INT / null |
| 多列 | 同上 | BIT,BIGINT,DOUBLE,DECIMAL,DATE,DATETIME,VARCHAR,BLOB,JSON |

## 3. Connector/J `setNull(INTEGER)` 隔离重测

| 项 | 8.4.0 | 9.7.0 |
| --- | --- | --- |
| 代理连接号 | **52** | **53** |
| 日志 | 有 `bound setNull(INTEGER)` | 有 `bound setNull(INTEGER)` |
| 客户端结果 | `NULL_OK rows=0`（空行） | `NULL_OK rows=0` |
| 之后连接 | `CONN_ALIVE after_null select1=1` | 同左 |
| 是否 08S01 | **否** | **否** |
| 抓到 PREPARE | 是，`SELECT id FROM typed WHERE id = ?` | 是，同左 |
| 抓到 EXECUTE | **是**，载荷 `170100000000010000000100` | **是**，载荷 `170100000000010000000100` |
| null bitmap / new_params_bound | `01` / `0`（无类型表） | 同左 |

说明：载荷与探测期 8.4.0 一致。实现侧改写后，两端均不再出现 08S01，也不 panic。9.7.0 本次**确实抓到** `COM_STMT_EXECUTE`，与探测期连接仅 open/close、无 EXECUTE 的情况不同；因此本次可以把 9.7.0 NULL 成功与该载荷对应起来，但仍不把客户端写成验收通过。

## 4. JSON

| 端 | 参数绑定 | 结果解码 |
| --- | --- | --- |
| Go | `param_JSON` 成功，`ids=[1]` | `result_JSON` 成功，`{"a":1}`，db=JSON |
| JDBC 8.4.0 | `param_JSON` 成功 | `result_JSON` 成功，java=String |
| JDBC 9.7.0 | `param_JSON` 成功 | `result_JSON` 成功，java=String |

## 5. 是否服务端预处理

见 `CAPTURE.zh.md`。合计 PREPARE=75、EXECUTE=75、CLOSE=75、RESET=**0**。带 `?` 的用例均见 `COM_STMT_PREPARE`(0x16) / `COM_STMT_EXECUTE`(0x17)。认证应答字节未写入 raw 日志。

## 6. DBeaver

未安装，**未测**。未下载、未启动。

## 7. 生产代码

本轮**未改**生产代码。仅新增 `tests/clients/prepared_type_probe_impl_retest/`。

## 8. 记录笔误 / 与原始日志一致性

1. JDBC 正式矩阵日志因 VARBINARY `0x00` 被 `grep` 判为 binary；内容与 `probe-jdbc-*-results.json` / run.log 一致。仓库外另有去 NUL 的 `.log.txt`。
2. Go 的 DATE/DATETIME **参数**仍以 `STRING` 发出，不是原生 DATE/TIMESTAMP；成功不能当作「仅原生类型路径」的单独证明，但实现侧 JDBC 原生 DATE/TIMESTAMP 已成功。
3. Go 结果 DATE/DATETIME 扫成 `[]uint8`，因 DSN 未开 `parseTime`。
4. 布尔结果：Go 见 TINYINT+int64=1；JDBC 见 BIT+Boolean=true。
5. 代理端口本轮为 **50629**（非上次 57995），已记录。
6. 原始 JSON/日志：本目录 `probe-*-results.json`、`probe-*.log`；raw 帧在 `/workspace/ferrolap-m7-prepared-type-impl-retest-logs/`。

这不是客户端验收。
