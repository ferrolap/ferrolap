# 决策：M7 服务端预处理的参数类型缺口

> **状态**：已决（架构师裁定）
> **日期**：2026-12-14
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：本地预处理类型探测提交 `6bcee430f66cd21bae9f48739b287f7adb474f13`，分支 `m7-prepared-type-probe`。该提交的父提交是 `3f84a009c1ff4767a475fa4dd7d84a6787200cb9`。构建来源是 `3f84a00`，`ferrolapd` 的 sha256 是 `cc2dd83707ac51de054190aea87760e04f43ee68c6376b8704a3d007660bd515`。探测记录在该提交的 `tests/clients/prepared_type_probe/RESULTS.zh.md` 与 `CAPTURE.zh.md`。NULL 隔离重测另核对了 `/workspace/ferrolap-m7-prepared-type-probe-logs/`。
> **范围**：只裁定 §2.10.5 各类型如何进入 `ScalarParam` / `PreparedParam`、布尔 TINY 参数如何绑定、原生浮点 / 日期时间 / 非 UTF-8 二进制参数的接受边界、全部参数为 NULL 且省略类型表的 `COM_STMT_EXECUTE` 如何避免 panic，以及已成功的二进制结果解码是否还要改。不改生产代码。不改 opensrv pin。不实现 `ALTER TABLE ADD/DROP COLUMN`。不做 `COM_STMT_RESET`。这不是客户端验收。本文写「不改生产代码」，只限定本裁定文档自己的范围，不是跳过后续实现。

## 探测事实

测试计划 M7 第 3 条要求 §2.10.5 每种类型经 `COM_STMT_EXECUTE` 的参数绑定与结果解码各至少 1 条，100% 通过。

`ScalarParam` 和 `PreparedParam` 目前都只有 `Null`、`Bool`、`Int64`、`Utf8`。`map_param_value` 接受 NULL、Int/UInt、UTF-8 Bytes。DOUBLE/FLOAT、DATE、TIME、DATETIME/TIMESTAMP 和非 UTF-8 二进制返回 1235 / 42000。`PreparedParam::Bool` 已经存在，但协议层没有把 TINY 整数映射成它。

客户端是 Go 驱动默认配置，以及 Connector/J 8.4.0、9.7.0 且 `useServerPrepStmts=true`。

参数绑定：

- 布尔：三端都发 TINY `0x01`，值为 1。当前按 `Int64` 绑定，与 BOOLEAN 列比较报 1210 / HY000，`Boolean = Int64`。
- 浮点：三端都发 DOUBLE `0x05`，1235，`prepared parameter type DOUBLE/FLOAT is not supported`。
- DATE、DATETIME：Connector/J 两版分别发 DATE `0x0a` 和 TIMESTAMP `0x07`，都是 1235。Go 的 `time.Time` 发 STRING `0xfe`，所以成功。这不能当作原生 DATE/DATETIME 参数已支持。
- DECIMAL：Go 发 STRING `0xfe`，Connector/J 发 NEWDECIMAL `0xf6`，两者都成功。
- 非 UTF-8 二进制 `0x00FF`：三端都是 1235，`not valid UTF-8`。UTF-8 字节按字符串成功。
- NULL：Go 的 nil 发 NULL `0x06`，null bitmap `01`，成功，返回空行。
- Connector/J 8.4.0 的 `setNull(INTEGER)` 在连接 2 和隔离重测连接 50 都发出 EXECUTE `170100000000010000000100`。null bitmap 为 `01`，`new_params_bound` 为 0，没有类型表。opensrv `mysql/src/params.rs:97` 在检查 null bitmap 之前索引空的 `bound_types`，worker panic，客户端 0 / 08S01。
- Connector/J 9.7.0 隔离重测也是 0 / 08S01，但日志没有 `bound setNull(INTEGER)`，原文是驱动没有收到服务端任何包。抓包没有 9.7.0 的 setNull EXECUTE，也没有 9.7.0 对 `SELECT id FROM typed WHERE id = ?` 的 PREPARE。事件日志里连接 51 只有打开和关闭，没有帧。因此不能把 9.7.0 这次 08S01 归到 opensrv panic。结果 JSON 的 `binary_row_hint` 写了 “capture shows null bitmap”，这对 9.7.0 不成立。提交未改。

结果解码：上述三端对 BOOL、INT、FLOAT、DECIMAL、DATE、DATETIME、STRING、VARBINARY `0x00FF`、NULL 字面量都成功返回二进制行。JSON 本次没有探测。

## 决定

### 1. 各类型如何进入两个参数枚举

`ScalarParam` 和 `PreparedParam` 保持一一对应。会话层 `to_prepared_param` 按变体原样转换。

| §2.10.5 类型 | 协议上看到的参数 | 进入方式 | 是否扩展枚举 |
| --- | --- | --- | --- |
| NULL | NULL `0x06`，或 null bitmap 置位 | 现有 `Null` | 否 |
| BOOLEAN | TINY 整数 0 或 1 | 协议层仍可先得到整数；绑定到 BOOLEAN 期望类型时转为现有 `Bool` | 否 |
| TINYINT / SMALLINT / INT / BIGINT | 整数类型字节 | 现有 `Int64` | 否 |
| FLOAT / DOUBLE | FLOAT `0x04`、DOUBLE `0x05` | 新增 `Float64` | 是 |
| DECIMAL | STRING 或 NEWDECIMAL 的 UTF-8 十进制文本 | 现有 `Utf8`，按期望类型转成 DECIMAL | 否 |
| DATE | DATE `0x0a`；Go 发出的日期字符串 | 原生值新增 `Date`；字符串仍走 `Utf8` | 是，只为原生 DATE |
| DATETIME | DATETIME `0x0c`、TIMESTAMP `0x07`；Go 发出的日期时间字符串 | 原生值新增 `Datetime`；字符串仍走 `Utf8` | 是，只为原生日期时间 |
| CHAR / VARCHAR / STRING | 字符串类型字节，或 UTF-8 字节 | 现有 `Utf8` | 否 |
| VARBINARY | 字节串，包括非 UTF-8 | 非 UTF-8 新增 `Binary`。UTF-8 字节若期望类型是 VARBINARY，也按原始字节绑定 | 是 |
| JSON | UTF-8 JSON 文本 | 现有 `Utf8` | 否 |

TIME 不是 §2.10.5 的产品类型。原生 TIME 参数继续返回 1235 / 42000。无符号整数超出 `Int64` 的现有拒绝保持不变。

`SELECT ?` 没有列期望类型时，整数保持 `Int64`，字符串保持 `Utf8`，不要把 TINY 一律当成布尔。

### 2. 布尔参数以 TINY 整数到达时的绑定

不再把这种参数固定绑成 `Int64`。

占位符的期望类型是 BOOLEAN 时：

- 值为 0，绑定 `Bool(false)`。
- 值为 1，绑定 `Bool(true)`。
- 其他整数值返回 1210 / HY000，不把非 0 非 1 解释成 true。

期望类型不是 BOOLEAN 时，TINY 整数仍是 `Int64`。

这样 `WHERE b = ?` 绑定 `true` 时，不再出现 `Boolean = Int64`。`PreparedParam::Bool` 已能生成布尔标量，缺的是按期望类型把 0/1 转成 `Bool`。

### 3. 原生浮点、日期时间和非 UTF-8 二进制

**FLOAT / DOUBLE。** 接受协议类型 FLOAT 和 DOUBLE，写入新增的 `Float64`。FLOAT 的值按原值扩展为双精度。保留 NaN、±Inf 和 -0.0。绑定后按占位符的期望类型使用；期望类型是浮点列时，不得再返回 1235。

**DATE。** 接受协议类型 DATE `0x0a`，写入新增的 `Date`。非法日历日期拒绝，不改写成其他日期。合法范围沿用 §2.10.5：`1000-01-01` 至 `9999-12-31`。超出范围或非法时返回 1235 / 42000，与日期编码拒绝一致。Go 以 STRING 发出的日期文本继续按 `Utf8` 接受，这是已成功的路径，不要求 Go 改发原生 DATE。

**DATETIME / TIMESTAMP。** 接受协议类型 DATETIME `0x0c` 和 TIMESTAMP `0x07`，写入新增的 `Datetime`，精度到微秒。抓包中的 Connector/J 时间戳是 TIMESTAMP `0x07`。带微秒和不带微秒的载荷都接受。非法日期时间拒绝，返回 1235 / 42000。不在本条决定 `time_zone`，Q-T13 保持开放。Go 以 STRING 发出的日期时间文本继续按 `Utf8` 接受。

**非 UTF-8 二进制。** 字节串不是合法 UTF-8 时，不再返回 1235。写入新增的 `Binary`，保留原始字节，包括 `0x00` 和 `0xFF`。期望类型是 VARBINARY 时，即使字节碰巧是合法 UTF-8，也按原始字节绑定，不先改成文本再转回。期望类型是字符类型且字节不是合法 UTF-8 时，仍返回 1235 / 42000。UTF-8 字节绑定到字符列的现有成功路径保持不变。

载荷长度与声明类型不符时，返回 1210 / HY000，不 panic，连接保持可用。

### 4. 全部参数为 NULL 且省略类型表的 EXECUTE

不改 opensrv pin，也不在 opensrv 里改 `params.rs`。

`on_execute` 收到的 `ParamParser` 已经由 opensrv 建好。panic 发生在遍历参数时，也就是 `map_execute_params` 迭代时。`ParamParser` 的原始字节是 crate 内部字段，本仓库不能从 parser 里把这段载荷取回来再自行解码。因此修复放在 opensrv 读到命令之前。

`drive_connection` 在把连接交给 `AsyncMysqlIntermediary` 之前拥有完整连接。在这里加一层双向帧处理：

- 从服务端发回的 `COM_STMT_PREPARE` 响应记下语句 ID 和参数个数。
- 从客户端发来的 `COM_STMT_EXECUTE` 读取语句 ID、null bitmap 和 `new_params_bound`。
- 当参数个数大于 0、`new_params_bound` 为 0、并且 null bitmap 表明每一个参数都是 NULL 时，在 null bitmap 之后写入 `new_params_bound = 1`，并为每个参数写入两字节类型。类型字节用 NULL `0x06`，unsigned 标志为 0。更新 3 字节包长度，序号不变。
- 改写后的包交给 opensrv。opensrv 会填上 `bound_types`，随后按 null bitmap 产出 NULL，不再索引空的类型表。
- `COM_STMT_CLOSE` 删除该语句的参数个数记录。

Connector/J 8.4.0 的载荷 `170100000000010000000100` 属于这一类：一个参数，null bitmap `01`，`new_params_bound` 为 0。改写后，该 NULL 参数按 SQL NULL 执行。对 `SELECT id FROM typed WHERE id = ?`，结果是空行，与 Go 的 nil 参数相同，不是 08S01，也不 panic。

若 `new_params_bound` 为 0，但并非所有参数都是 NULL，而该语句此前已经绑定过类型，保持原包，沿用已绑定类型。若并非所有参数都是 NULL，且无法得到类型，不得 panic；返回 1210 / HY000，连接保持可用。本条观察到的失败是全部参数为 NULL 的那一种。

Connector/J 9.7.0 隔离重测的 08S01 不能归到这次 opensrv panic。修复上述 8.4.0 已抓到的省略类型表之后，9.7.0 的 NULL 参数仍要单独重测，并抓到它实际发出的 EXECUTE，才能判断是否同一原因。不得把结果 JSON 里 “capture shows null bitmap” 当作 9.7.0 的抓包事实。

### 5. 已成功的二进制结果解码，以及 JSON

已成功的二进制结果解码不需要改动。范围是 BOOL、INT、FLOAT、DECIMAL、DATE、DATETIME、STRING、VARBINARY `0x00FF` 和 NULL 字面量。Go 把 DATE/DATETIME 扫成字节，是因为 DSN 未开 `parseTime`，不是服务端结果编码失败。布尔列结果上，Go 看到 TINYINT，Connector/J 看到 BIT，值分别是 1 和 true，不因此改编码器。

JSON 属于 §2.10.5，协议二进制列是 M7。因此 JSON 的参数绑定和结果解码都属于本条验收，各至少 1 条。本次没有探测 JSON，不能写成已经通过。

JSON 参数若以 UTF-8 文本到达，走现有 `Utf8`，不新增枚举。非 UTF-8 字节不能当作 JSON 文本。JSON 结果解码若现有编码器已按逻辑类型写出 JSON 列类型，不必为这次缺口改结果编码；仍须补一条经 `COM_STMT_EXECUTE` 的二进制结果用例。若该用例失败，再改结果编码。

## 对实现和测试的要求

实现落地时：

- 为 `ScalarParam` 和 `PreparedParam` 增加 `Float64`、`Date`、`Datetime`、`Binary`，并在会话转换中保持对应。
- BOOLEAN 期望类型下，把 TINY 的 0/1 绑成 `Bool`。
- 接受原生 FLOAT/DOUBLE、DATE、DATETIME/TIMESTAMP，以及非 UTF-8 二进制参数，边界按第 3 条。
- 在交给 opensrv 之前，改写全部参数为 NULL 且省略类型表的 `COM_STMT_EXECUTE`。不改 opensrv pin。
- 不改已经成功的二进制结果解码。
- 不实现 `ALTER TABLE ADD/DROP COLUMN`，不做 `COM_STMT_RESET`。

测试至少覆盖：

- 布尔参数 TINY `0x01` 与 BOOLEAN 列比较成功，不再出现 `Boolean = Int64`。值为 0 时绑定 false。
- 原生 DOUBLE 参数不再返回 1235，`WHERE f = ?` 绑定 3.5 能匹配。
- Connector/J 的原生 DATE `0x0a` 和 TIMESTAMP `0x07` 不再返回 1235。Go 以 STRING 发出的日期和日期时间继续成功。
- DECIMAL 的 STRING 和 NEWDECIMAL 继续成功。
- 非 UTF-8 参数 `0x00FF` 与 VARBINARY 列比较成功，返回该二进制值。
- 重放 8.4.0 的 EXECUTE `170100000000010000000100`。不再 panic，NULL 参数按 SQL NULL 执行，`id = NULL` 返回空行。
- 9.7.0 的 NULL 参数单独重测，并保留实际抓包。在抓到 EXECUTE 之前，不把它记成 opensrv panic。
- 已成功的二进制结果解码保持成功。
- 补 JSON 参数绑定和 JSON 二进制结果解码各至少 1 条。
- 不把 Go 驱动、Connector/J 或图形客户端记为验收通过。

## 不做的事

- 不改生产代码。这只限定本裁定文档的范围，后续实现仍要按上面的要求落地。
- 不提交、不推送、不开 PR、不开 CI。
- 不改 opensrv pin。
- 不实现 `ALTER TABLE ADD/DROP COLUMN`。
- 不做 `COM_STMT_RESET`。
- 不把 9.7.0 隔离重测的 08S01 写成已经证实的 opensrv panic。
- 不把本轮探测写成客户端已经验收通过。
