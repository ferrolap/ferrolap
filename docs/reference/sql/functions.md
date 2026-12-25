---
title: MySQL 兼容函数
lang: zh
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# MySQL 兼容函数

> 本文描述的能力状态为「main 上已合入，尚未发布」。

本页按测试计划 §2.10.4 维护首批函数清单（MVP §7.1 与查询引擎设计均指向本页，取代早先写的 `docs/compat/functions.md`）。清单之外的 MySQL 函数没有兼容性承诺。查询使用未知函数时，错误会包含函数名。

| 签名 | 返回值和已知差异 |
| --- | --- |
| `ifnull(value, fallback)` | 返回第一个非 NULL 值。允许日期等类型参与推导，字符串分支优先统一成字符串。其余共同类型由 DataFusion 推导。 |
| `if(condition, yes, no)` | 条件为真时返回 `yes`，零或 NULL 时返回 `no`。支持布尔、数值条件及字符串的数值前缀。分支短路，返回类型与 `ifnull` 使用同样的规则。 |
| `date_format(date, format)` | 字符串。按下方 MySQL 格式解释参数。 |
| `str_to_date(text, format)` | 常量格式仅含日期字段时返回 DATE，仅含时间字段时返回 TIME，两者都有时返回 DATETIME。列提供的动态格式统一返回 DATETIME，纯时间以 1970-01-01 为基准。按 DataFusion 的解析规则匹配，支持英文月份和星期名。格式不匹配返回 NULL。格式匹配后忽略尾部字符。格式不匹配或截断时 MySQL 会产生警告；这里的格式不匹配或截断不会写入 `SHOW WARNINGS`。`SHOW WARNINGS` 在 main 上已合入，尚未发布（#161），会记录未知系统变量 `SET` 产生的警告，以及 `information_schema` 跳过不可达外部目录等查询期间产生的警告，见[连接 Ferrolap](../../user-guide/connect.md#已知差异)。经 MySQL 文本协议，常量格式只含时间字段且直接作为结果列时，例如 `SELECT str_to_date('23:59:59','%T')`，返回 1235 / 42000，消息为 `result column type Time64(µs) has no MySQL text encoding in phase 0`。`CAST(str_to_date('23:59:59','%T') AS CHAR)` 得到 `23:59:59`。日期格式和日期加时间格式的直接查询成功。 |
| `unix_timestamp([date])` | 有符号 64 位整数，单位为秒。无参时取语句开始时间；接受日期、时间戳和 DataFusion 可转换的日期字符串。小数秒返回类型待 Q-T13。 |
| `from_unixtime(seconds [, format])` | 给定秒数时返回 DATETIME，负值返回 NULL。传入格式时返回字符串。第二个参数解释为 MySQL 格式。 |
| `curdate()` | DATE，复用 DataFusion 的 `current_date()`。 |
| `now()` | 语句内一致的时间戳，复用 DataFusion 内置函数。M2 的调用形式为零参数，精度参数见 Q-T13。经 MySQL 文本协议，`SELECT now()` 和 `SELECT now() + INTERVAL 1 DAY` 在作为结果列时失败，返回 1235 / 42000，消息为 `result column type Timestamp(ns) has no MySQL text encoding in phase 0`。`now() = now()`、`unix_timestamp(now())`、`date_format(now(), '%Y-%m-%d')`、`CAST(now() AS CHAR)` 成功。 |
| `datediff(left, right)` | 有符号 64 位天数。取两个日期的日期部分，计算左减右。 |
| `date_add(date, INTERVAL n unit)` | 将间隔加到日期。DATE 加日期单位返回 DATE，加时间单位返回 DATETIME。日期字符串经 DataFusion 转换，返回 DATETIME；MySQL 对字符串输入可返回字符串。 |
| `date_sub(date, INTERVAL n unit)` | 从日期减去间隔，返回类型规则同 `date_add`。 |
| `concat_ws(separator, value, ...)` | 复用 DataFusion。跳过 NULL 值，保留空字符串；分隔符为 NULL 时返回 NULL。 |
| `substring_index(text, delimiter, count)` | 字符串。正数取左侧，负数取右侧，零或空分隔符返回空字符串。分隔符区分大小写。重叠分隔符使用从左开始的非重叠匹配。 |
| `locate(substr, str)` | 32 位整数。返回 `substr` 在 `str` 中第一次出现的位置，从 1 起算，按字符（非字节）计位；未找到时返回 0。`substr` 为空字符串时返回 1。任一参数为 NULL 时返回 NULL。只支持两个参数的形式。 |
| `upper(text)` | 字符串。先把参数转换为字符串，再转换为大写。NULL 返回 NULL。 |
| `lcase(text)` | 字符串。先把参数转换为字符串，再转换为小写。NULL 返回 NULL。 |
| `extract(field FROM value)` | 复用 DataFusion 的 `date_part`。`YEAR` / `MONTH` / `DAY` / `SECOND` 等字段返回 32 位整数，`EPOCH` 返回 64 位浮点。NULL 列值返回 NULL；无类型的 `EXTRACT(YEAR FROM NULL)` 在 DataFusion 55.3.0 下报错。M2 为让 TPC-H 派生查询能执行而提供，不列入首批 15 组兼容承诺。 |
| `substring(text FROM start FOR length)` | 复用 DataFusion 的 `substr`。`FROM` / `FOR` 按字符（非字节）计位，从 1 起算。零或负起点、负长度沿用 DataFusion 55.3.0 行为（如 `FROM 0 FOR 3` 取前 2 个字符，`FROM -2` 返回整串，负长度报错），与 MySQL 是否一致未作结论。M2 为让 TPC-H 派生查询能执行而提供，不列入首批 15 组兼容承诺。 |
| `length(text)` | 32 位整数。按 UTF-8 字节计数，多字节字符按它占用的字节数计算，例如 `length('é')` 为 2，`length('日本語')` 为 9。参数是二进制时返回字节数。其他类型的参数先转换为字符串再计数。NULL 返回 NULL，空字符串返回 0。对字符串的结果与 `octet_length` 相同。M8 按[计数单位裁定](../../design/decisions/2026-12-15-m8-length-counting-unit.md)补入。 |
| `char_length(text)`、`character_length(text)` | 32 位整数。复用 DataFusion 的 `character_length`，按 Unicode 标量值（字符）计数，例如 `char_length('é')` 为 1，`char_length('日本語')` 为 3。NULL 返回 NULL，空字符串返回 0。 |
| `octet_length(text)` | 32 位整数。复用 DataFusion 的 `octet_length`，按 UTF-8 字节计数。NULL 返回 NULL，空字符串返回 0。 |
| `database()` | 当前库名，未选库时返回 NULL。 |
| `version()` | 字符串 `8.0.0-Ferrolap-<crate version>`。 |
| `connection_id()` | 当前 MySQL 协议连接的无符号 64 位 ID。同一连接上多次查询编号不变，不同连接的编号不同。 |
| `last_insert_id()` | 无符号 64 位整数 0。M2 无自增列，仅支持零参数形式。 |

简单间隔单位包括 `MICROSECOND`、`SECOND`、`MINUTE`、`HOUR`、`DAY`、`WEEK`、`MONTH`、`QUARTER`、`YEAR`。复合单位包括 `SECOND_MICROSECOND`、`MINUTE_MICROSECOND`、`MINUTE_SECOND`、`HOUR_MICROSECOND`、`HOUR_SECOND`、`HOUR_MINUTE`、`DAY_MICROSECOND`、`DAY_SECOND`、`DAY_MINUTE`、`DAY_HOUR`、`YEAR_MONTH`。复合数量使用字符串，例如 `INTERVAL '-1 02:03:04.5' DAY_MICROSECOND` 和 `INTERVAL '1-2' YEAR_MONTH`。省略的前导字段补零，前导负号作用于整个间隔。目标月较短时取月末。

`DATE_FORMAT` 和带格式的 `FROM_UNIXTIME` 支持 `%a %b %c %D %d %e %f %H %h %I %i %j %k %l %M %m %p %r %S %s %T %U %u %V %v %W %w %X %x %Y %y %%`。未知格式符输出其字面字符，例如 `%Q` 输出 `Q`。周格式中的 `%U` 和 `%u` 允许第 00 周，`%V` 搭配 `%X` 使用星期日为首日的周年，`%v` 搭配 `%x` 使用 ISO 周年。格式化输出的 `%f` 为六位微秒。解析时带点的 `.%f` 可读取可变位数，单独的 `%f` 读取六位。

## 与 DataFusion 同名函数

MySQL 会话中的首批清单采用 MySQL 语义。以下名字覆盖了 DataFusion 的同名入口。已有相同行为的 `now()` 和 `concat_ws(...)` 直接复用 DataFusion。

| 被覆盖的名字 | DataFusion 原签名 | 可改用的入口 |
| --- | --- | --- |
| `date_format` | `date_format(value, format)`，`to_char` 的别名，格式采用 Chrono 语法 | `to_char(value, format)` |
| `from_unixtime` | `from_unixtime(seconds: Int64 [, timezone: Utf8])`，返回秒级时间戳 | `to_timestamp_seconds(seconds)`。如需给结果指定时区，可用 `arrow_cast(to_timestamp_seconds(seconds), 'Timestamp(Second, Some("UTC"))')`。 |
| `ifnull` | `ifnull(value, fallback)`，`nvl` 的别名 | `nvl(value, fallback)` |
| `length` | `length(text)`，`character_length` 的别名，按字符计数 | 需要按字符计数时，使用 `character_length(text)` 或 `char_length(text)`。覆盖后的 `length` 按 UTF-8 字节计数，与 `octet_length` 相同。 |
| `substring_index` | `substring_index(text, delimiter, count: Int64)`，`substr_index` 的别名 | `substr_index(text, delimiter, count)` |
| `version` | `version()`，返回 DataFusion 版本及平台 | `datafusion_version()` |

`from_unixtime(x, 'UTC')` 的第二参数是格式串。对于有效的 `x`，格式串 `UTC` 直接输出字面字符串 `UTC`。

## Q-T13 待定

- 会话时区依赖 Q-T13，未写期望。M2 的 `now`、`unix_timestamp` 和 `from_unixtime` 沿用 UTC / DataFusion 默认行为。
- DATETIME 精度和范围边界依赖 Q-T13，未写期望。包括 `now(fsp)` 的精度规则、时间戳转换的小数秒返回类型与范围边界。
- 非法日历日期依赖 Q-T13，未写期望。包括 2 月 30 日在 MySQL 宽松和严格模式下的处理，M2 沿用 DataFusion / Arrow 行为。
