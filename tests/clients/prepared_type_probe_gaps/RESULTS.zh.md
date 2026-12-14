# M7-03 缺少类型 — 本地补测记录

> **本地补测，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`、opensrv pin。未实现 `ALTER TABLE ADD/DROP COLUMN`，未发送 `COM_STMT_RESET`。
>
> **这不是客户端验收。** 不要把 Go 驱动、Connector/J、图形客户端写成验收通过。不要把 M7-03 或 M7 写成通过。DBeaver 未安装，记为未测。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `60765430b7380ada3a81c8c0678dd5286b9c03ec`（`m7-acceptance-drop-compact`） |
| 补测分支 | `m7-prepared-type-gaps` |
| 工作树 | `/workspace/ferrolap-m7-prepared-type-gaps` |
| 父提交 | `60765430b7380ada3a81c8c0678dd5286b9c03ec` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-gaps-target`（新建，未复用旧二进制） |
| 构建来源 | 本工作树 `6076543`，`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；`CARGO_HOME=/opt/ferrolap/cargo-home`；toolchain 1.100.0 |
| `ferrolapd` | `/opt/ferrolap/tmp/ferrolap-m7-prepared-type-gaps-target/debug/ferrolapd`，sha256 `f3a3c2dce26c8a00da24f28ff9ad64a37a4b8f5a743ae26015d3fcb6f7945e5c` |
| 服务端监听 | `127.0.0.1:19051`（HTTP 关闭） |
| 抓包代理 | `127.0.0.1:49799` → 上游 `19051` |
| Go | go1.27.3，`github.com/go-sql-driver/mysql@v1.9.2`，`GOPROXY=off`，`interpolateParams` 默认 false |
| Connector/J | 8.4.0 / 9.7.0，`useServerPrepStmts=true`，`sslMode=DISABLED`；JDK / jar 校验见 `client-checksums.txt`（与任务给定一致） |
| 建表 | `m7_prep_type_gaps.typed_gaps`：`id INT, t TINYINT, s SMALLINT, i INT, f FLOAT, c CHAR(8), str STRING`（新表，未改旧 typed 记录） |
| 仓库外日志 | `/workspace/ferrolap-m7-prepared-type-gaps-logs/`（含 raw 帧、ferrolapd.log） |

## 探测程序

路径：`tests/clients/prepared_type_probe_gaps/`

- 沿用 prepared_type_probe_impl_retest 的 Go / Connector/J 探测写法与 decode_execute_params.py，以及 capture_proxy.py、capture_raw_frames.py
- go/main.go：六种缺类型的参数绑定 + 结果解码
- jdbc/PreparedTypeGapsProbe.java：每用例独立连接

## 口径说明（原生绑定 vs 功能成功）

以抓包 COM_STMT_EXECUTE 参数类型字节为准，**不以客户端 API 名称推断原生覆盖**：

| 目标类型 | 原生类型字节 | Go 实际发出 | Connector/J 实际发出 | 是否算原生绑定覆盖 |
| --- | --- | --- | --- | --- |
| TINYINT | TINY 0x01 | int8/int64 均为 **LONGLONG 0x08** | setByte→**TINY 0x01**；setInt→LONG 0x03 | Go：**否**；JDBC setByte：**是** |
| SMALLINT | SHORT 0x02 | int16/int64 均为 **LONGLONG 0x08** | setShort→**SHORT 0x02**；setInt→LONG 0x03 | Go：**否**；JDBC setShort：**是** |
| INT | LONG 0x03 | int32/int64 均为 **LONGLONG 0x08** | setInt→**LONG 0x03**；setLong→LONGLONG 0x08 | Go：**否**；JDBC setInt：**是** |
| FLOAT | FLOAT 0x04 | float32/float64 均为 **DOUBLE 0x05** | setFloat→**FLOAT 0x04**；setDouble→DOUBLE 0x05 | Go：**否**；JDBC setFloat：**是** |
| CHAR | （无单独 CHAR 参数类型字节） | **STRING 0xfe** | **VAR_STRING 0xfd** | 不算 CHAR 原生类型字节已覆盖 |
| STRING | （无单独 STRING 参数类型字节） | **STRING 0xfe** | **VAR_STRING 0xfd** | 不算 STRING 原生类型字节已覆盖 |

功能上：下列参数绑定与结果解码用例在三端均**未抛错**。

## 1. 参数绑定

### 1.1 Go

| 用例 | 客户端绑定 | 抓包类型 | 抛错 | 返回 | 原生覆盖 |
| --- | --- | --- | --- | --- | --- |
| TINYINT int8 | int8 7 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| TINYINT int64 | int64 7 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| SMALLINT int16 | int16 300 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| SMALLINT int64 | int64 300 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| INT int32 | int32 100000 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| INT int64 | int64 100000 | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| FLOAT float32 | float32 1.5 | DOUBLE 0x05 | 否 | ids=[1] | 否 |
| FLOAT float64 | float64 1.5 | DOUBLE 0x05 | 否 | ids=[1] | 否 |
| CHAR | string | STRING 0xfe | 否 | ids=[1] | 否 |
| STRING | string | STRING 0xfe | 否 | ids=[1] | 否 |

### 1.2 Connector/J 8.4.0 与 9.7.0（useServerPrepStmts=true）

两版抓包参数类型字节一致。

| 用例 | 客户端绑定 | 抓包类型 | 抛错 | 返回 | 原生覆盖 |
| --- | --- | --- | --- | --- | --- |
| TINYINT setByte | setByte(7) | TINY 0x01 | 否 | ids=[1] | **是** |
| TINYINT setInt | setInt(7) | LONG 0x03 | 否 | ids=[1] | 否 |
| SMALLINT setShort | setShort(300) | SHORT 0x02 | 否 | ids=[1] | **是** |
| SMALLINT setInt | setInt(300) | LONG 0x03 | 否 | ids=[1] | 否 |
| INT setInt | setInt(100000) | LONG 0x03 | 否 | ids=[1] | **是** |
| INT setLong | setLong(100000) | LONGLONG 0x08 | 否 | ids=[1] | 否 |
| FLOAT setFloat | setFloat(1.5) | FLOAT 0x04 | 否 | ids=[1] | **是** |
| FLOAT setDouble | setDouble(1.5) | DOUBLE 0x05 | 否 | ids=[1] | 否 |
| CHAR setString | setString | VAR_STRING 0xfd | 否 | ids=[1] | 否 |
| STRING setString | setString | VAR_STRING 0xfd | 否 | ids=[1] | 否 |

## 2. 结果解码（EXECUTE 二进制结果行）

抓包确认：结果用例 COM_STMT_EXECUTE 均 binary_resultset=true。

PREPARE 列定义协议类型：t TINY 0x01，s SHORT 0x02，i LONG 0x03，f FLOAT 0x04，c VAR_STRING 0xfd，str VAR_STRING 0xfd。

### 2.1 Go

| 用例 | 抛错 | 协议列类型 | 客户端类型与值 |
| --- | --- | --- | --- |
| TINYINT | 否 | TINY | db=[TINYINT] go=[int64]，7 |
| SMALLINT | 否 | SHORT | db=[SMALLINT] go=[int64]，300 |
| INT | 否 | LONG | db=[INT] go=[int64]，100000 |
| FLOAT | 否 | FLOAT | db=[FLOAT] go=[float32]，1.5 |
| CHAR | 否 | VAR_STRING | db=[VARCHAR] go=[[]uint8]，abcdefgh |
| STRING | 否 | VAR_STRING | db=[VARCHAR] go=[[]uint8]，string-val |
| multi | 否 | 同上 | 六列均解码成功 |

说明：CHAR / STRING 列在协议与 Go DatabaseTypeName 上均表现为 VARCHAR/VAR_STRING；照实记录。

### 2.2 Connector/J 8.4.0 / 9.7.0

两版一致，均无抛错。

| 用例 | 协议列类型 | 客户端类型与值 |
| --- | --- | --- |
| TINYINT | TINY | db=[TINYINT] java=[java.lang.Integer]，7 |
| SMALLINT | SHORT | db=[SMALLINT] java=[java.lang.Integer]，300 |
| INT | LONG | db=[INT] java=[java.lang.Integer]，100000 |
| FLOAT | FLOAT | db=[FLOAT] java=[java.lang.Float]，1.5 |
| CHAR | VAR_STRING | db=[VARCHAR] java=[java.lang.String]，abcdefgh |
| STRING | VAR_STRING | db=[VARCHAR] java=[java.lang.String]，string-val |
| multi | 同上 | 六列均解码成功 |

## 3. 失败项与真实缺陷

- **本轮无失败用例**（三端均未抛错；服务端日志未见 panic；抓包无 ERR 包）。
- **口径缺口（非缺陷）**：Go 无法发出 TINY/SHORT/LONG/FLOAT 原生参数类型字节；CHAR/STRING 无与 VARCHAR 可区分的专用类型字节。按任务要求不算原生绑定已覆盖，但功能绑定/解码已有用例。

## 4. 未改动

未改写 prepared_type_probe/、prepared_type_probe_impl_retest/、docs/test/m7-acceptance.md 或任何生产代码。
