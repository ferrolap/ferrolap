# M7 服务端预处理参数类型与二进制结果类型探测记录

> 本地探测，只记录。未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`、opensrv pin。未实现 `ALTER TABLE ADD/DROP COLUMN`，未发送 `COM_STMT_RESET`。未把 Go 驱动、Connector/J 或图形客户端写成验收通过。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `3f84a009c1ff4767a475fa4dd7d84a6787200cb9` |
| 探测分支 | `m7-prepared-type-probe` |
| 工作树 | `/workspace/ferrolap-m7-prepared-type-probe` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-probe-target` |
| 构建来源 | 本工作树 `3f84a00`，`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；`CARGO_HOME=/opt/ferrolap/cargo-home`；toolchain 1.100.0 |
| `ferrolapd` | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-probe-target/debug/ferrolapd`，sha256 `cc2dd83707ac51de054190aea87760e04f43ee68c6376b8704a3d007660bd515`。未复用旧二进制 |
| 服务端监听 | `127.0.0.1:19050`（HTTP 关闭） |
| 抓包代理 | `127.0.0.1:57995` → 上游 `19050`，`tests/clients/go_prepared_probe/capture_raw_frames.py` + `capture_proxy.py` |
| Go | go1.27.3，`github.com/go-sql-driver/mysql@v1.9.2`，`GOPROXY=off`，默认 **未** 设 `interpolateParams=true` |
| Connector/J | 8.4.0 / 9.7.0，`useServerPrepStmts=true`，`sslMode=DISABLED`；JDK 与 jar 校验见 `client-checksums.txt` |
| 建表 | `m7_prep_type.typed`：`id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY` |

后端 `ScalarParam` 仍为 Null / Bool / Int64 / Utf8。协议层 `map_param_value`：NULL、Int/UInt、UTF-8 Bytes 接受；DOUBLE/FLOAT、DATE、TIME、DATETIME/TIMESTAMP、非 UTF-8 二进制返回 1235 / 42000。

## 探测程序

路径：`tests/clients/prepared_type_probe/`

- `go/main.go`：Go 参数绑定 + 结果解码
- `jdbc/PreparedTypeProbe.java`：Connector/J 每用例独立连接；`PROBE_INCLUDE_NULL=0` 时跳过 `setNull`（避免打垮 worker）
- `jdbc/NullOnly.java`：单独重跑 `setNull(INTEGER)`
- `decode_execute_params.py`：从 raw 帧解析 PREPARE/EXECUTE，含 EXECUTE 参数类型字节

## 1. 参数绑定（带 `?` 的 SELECT）

### 1.1 Go 驱动（默认服务端预处理）

| 用例 | SQL | 客户端绑定 | 抓包类型字节 | 抛错 | errno/SQLSTATE | 原文要点 | 返回 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| NULL | `SELECT id FROM typed WHERE id = ?` | `nil` | `NULL`(0x06)，null bitmap=01 | 否 | — | — | `ids=[]`（`id = NULL` 未知） |
| 布尔 | `... WHERE b = ?` | `bool true` | `TINY`(0x01) | 是 | 1210 / HY000 | `Boolean = Int64` type_coercion | — |
| 整数 | `... WHERE i = ?` | `int64 42` | `LONGLONG` | 否 | — | — | `ids=[1]` |
| 浮点 | `... WHERE f = ?` | `float64 3.5` | `DOUBLE`(0x05) | 是 | 1235 / 42000 | prepared parameter type DOUBLE/FLOAT is not supported | — |
| DECIMAL | `... WHERE d = ?` | `string "12.34"` | `STRING`(0xfe) | 否 | — | 驱动把十进制文本当字符串发出，非 NEWDECIMAL | `ids=[1]` |
| DATE | `... WHERE dt = ?` | `time.Time` | `STRING`(0xfe) | 否 | — | **未**发原生 DATE；按字符串发出故成功 | `ids=[1]` |
| DATETIME | `... WHERE ts = ?` | `time.Time` | `STRING`(0xfe) | 否 | — | **未**发原生 DATETIME；按字符串发出故成功 | `ids=[1]` |
| 字符串 | `... WHERE s = ?` | `string` | `STRING` | 否 | — | — | `ids=[1]` |
| 二进制 UTF-8 | `... WHERE s = ?` | `[]byte("hello")` | `STRING` | 否 | — | — | `ids=[1]` |
| 二进制非 UTF-8 | `... WHERE vb = ?` | `[]byte{0x00,0xFF}` | `STRING` | 是 | 1235 / 42000 | prepared parameter binary value is not valid UTF-8 | — |
| `SELECT ?` INT | `SELECT ?` | `int64 7` | `LONGLONG` | 否 | — | — | `7`，seen `BIGINT/int64` |
| `SELECT ?` 字符串 | `SELECT ?` | `string` | `STRING` | 否 | — | — | `abc` |
| `SELECT ?` 浮点 | `SELECT ?` | `float64` | `DOUBLE` | 是 | 1235 / 42000 | DOUBLE/FLOAT not supported | — |

### 1.2 Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）

两版行为一致（下表共用）。

| 用例 | SQL | 客户端绑定 | 抓包类型字节 | 抛错 | errno/SQLSTATE | 原文要点 | 返回 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| NULL | `SELECT id FROM typed WHERE id = ?` | `setNull(INTEGER)` | null bitmap=01，类型表空/异常 | 是 | 0 / 08S01 | Communications link failure；opensrv `params.rs:97` **index out of bounds**，`ferrolap-listener-worker` panic | — |
| 布尔 | `... WHERE b = ?` | `setBoolean(true)` | `TINY` | 是 | 1210 / HY000 | `Boolean = Int64` type_coercion | — |
| 整数 | `... WHERE i = ?` | `setLong(42)` | `LONGLONG` | 否 | — | — | `ids=[1]` |
| 浮点 | `... WHERE f = ?` | `setDouble(3.5)` | `DOUBLE` | 是 | 1235 / 42000 | DOUBLE/FLOAT is not supported | — |
| DECIMAL | `... WHERE d = ?` | `setBigDecimal(12.34)` | `NEWDECIMAL`(0xf6) | 否 | — | 走 Bytes/UTF-8 路径 | `ids=[1]` |
| DATE | `... WHERE dt = ?` | `setDate` | `DATE`(0x0a) | 是 | 1235 / 42000 | prepared parameter type DATE is not supported | — |
| DATETIME | `... WHERE ts = ?` | `setTimestamp` | `TIMESTAMP`(0x07) | 是 | 1235 / 42000 | DATETIME/TIMESTAMP is not supported | — |
| 字符串 | `... WHERE s = ?` | `setString` | `VAR_STRING` | 否 | — | — | `ids=[1]` |
| 二进制 UTF-8 | `... WHERE s = ?` | `setBytes(utf8)` | `VAR_STRING` | 否 | — | — | `ids=[1]` |
| 二进制非 UTF-8 | `... WHERE vb = ?` | `setBytes(0x00FF)` | `VAR_STRING` | 是 | 1235 / 42000 | not valid UTF-8 | — |
| `SELECT ?` INT/字符串/浮点 | `SELECT ?` | setLong / setString / setDouble | LONGLONG / VAR_STRING / DOUBLE | 浮点否 | 浮点 1235 | 与上同 | INT/字符串成功 |

**NULL 说明**：正式矩阵先用 `PROBE_INCLUDE_NULL=0` 跑完其余用例；再以 `NullOnly.java` 对 8.4.0、9.7.0 各重跑一次 `setNull`。两次均触发 opensrv panic 与 08S01。未改 opensrv pin。Go 的 `nil` 发出类型 `NULL` 且不 panic。

## 2. 结果解码（EXECUTE 二进制行）

均经 `Prepare` + `Execute`（`WHERE id = ?` 绑 `1`，或无参 `CAST(NULL AS INT)`）。抓包确认结果集首包为列数包，非文本 `COM_QUERY` 拼串。

### 2.1 Go

| 用例 | SQL | 返回值 | 客户端看到的类型 | 二进制行 |
| --- | --- | --- | --- | --- |
| BOOL | `SELECT b ...` | `1` | db=TINYINT / go=int64 | 是 |
| INT | `SELECT i ...` | `42` | BIGINT / int64 | 是 |
| FLOAT | `SELECT f ...` | `3.5` | DOUBLE / float64 | 是 |
| DECIMAL | `SELECT d ...` | `12.34`（`[]uint8`） | DECIMAL / []uint8 | 是 |
| DATE | `SELECT dt ...` | `2024-06-15`（`[]uint8`） | DATE / []uint8（DSN 未设 `parseTime=true`） | 是 |
| DATETIME | `SELECT ts ...` | `2024-06-15 13:45:30.000000` | DATETIME / []uint8 | 是 |
| STRING | `SELECT s ...` | `hello` | VARCHAR / []uint8 | 是 |
| VARBINARY | `SELECT vb ...` | `0x00FF` | BLOB / []uint8 | 是 |
| NULL 字面量 | `SELECT CAST(NULL AS INT)` | `NULL` | INT / nil | 是 |
| 多列 | `SELECT b,i,f,d,dt,ts,s,vb ...` | 同上拼接 | 混合 | 是 |

### 2.2 Connector/J 8.4.0 / 9.7.0

| 用例 | 返回值 | 客户端看到的类型 | 二进制行 |
| --- | --- | --- | --- |
| BOOL | `true` | db=BIT / java.lang.Boolean（单列；多列元数据亦为 BIT） | 是 |
| INT | `42` | BIGINT / Long | 是 |
| FLOAT | `3.5` | DOUBLE / Double | 是 |
| DECIMAL | `12.34` | DECIMAL / BigDecimal | 是 |
| DATE | `2024-06-15` | DATE / java.sql.Date | 是 |
| DATETIME | `2024-06-15T13:45:30` | DATETIME / LocalDateTime | 是 |
| STRING | `hello` | VARCHAR / String | 是 |
| VARBINARY | `0x00FF` | BLOB / byte[] | 是 |
| NULL 字面量 | `NULL` | INT / null | 是 |
| 多列 | 同上 | BIT,BIGINT,DOUBLE,DECIMAL,DATE,DATETIME,VARCHAR,BLOB | 是 |

## 3. 是否服务端预处理

| 客户端 | PREPARE | EXECUTE | CLOSE | RESET | 结论 |
| --- | --- | --- | --- | --- | --- |
| 合计抓包（Go + 两版 JDBC + NULL 隔离） | 69 | 69 | 67 | **0** | 带 `?` / `Prepare` 的 SELECT 均见 `COM_STMT_PREPARE`(0x16) / `EXECUTE`(0x17) / `CLOSE`(0x19)；无 `COM_STMT_RESET`；非准备语句的建表等走 `COM_QUERY` |

认证应答字节未写入 raw 日志。

## 4. 生产代码

本轮**未改**生产代码。仅新增 `tests/clients/prepared_type_probe/` 探测程序与记录。

## 5. 记录笔误 / 偏差

1. JDBC 首轮同连接跑 `setNull` 打垮 worker，后续用例曾级联 08003；已改为每用例独立连接，并隔离重测 NULL。
2. Go 的 DATE/DATETIME **参数**成功，是因为驱动默认发 `STRING`，不是协议原生 DATE/DATETIME 已支持。
3. Go 结果中 DATE/DATETIME 扫成 `[]uint8`，因 DSN 未开 `parseTime`；JDBC 扫成 Date / LocalDateTime。
4. 布尔列结果：Go 见 `TINYINT`+`int64`；JDBC 见 `BIT`+`Boolean`（元数据标签差异，值分别为 1 / true）。
5. `param_NULL`（Go）返回空行是 SQL 三值逻辑，不是绑定失败。
6. 构建与探测过程中 ferrolapd 曾因 opensrv panic 重启；最终二进制仍为本次从 `3f84a00` 编译的 `cc2dd83707ac51de054190aea87760e04f43ee68c6376b8704a3d007660bd515`。

原始 JSON / 日志：本目录 `probe-*-results.json`、`probe-*.log`；仓库外 `/workspace/ferrolap-m7-prepared-type-probe-logs/` 另有 raw 帧与 `ferrolapd.log`。
