# 函数用例

第一批 MySQL 兼容函数的自写回归，对应 M2 验收第 1 条 / P8。每组覆盖正常、NULL、边界、非法参数与类型。期望以 `crates/ferrolap-session/src/mysql_function_tests.rs` 的现有行为为准。

未写期望、留待 Q-T13 的项：会话时区对 `now` / `unix_timestamp` / `from_unixtime` 的影响；`now(fsp)` 精度；时间戳转换的小数秒返回类型与范围边界；非法日历日期（如 2 月 30 日）在 MySQL 宽松/严格模式下的处理。`connection_id()` 在此测嵌入式会话；MySQL 协议连接 ID 对齐计入 M5。

另有 `EXTRACT` 与 `SUBSTRING`（SQL 标准 `FROM` / `FOR` 形式）的自写 `.slt`，用于 M2 验收第 2 条的能力补齐；它们复用 DataFusion 内置 `date_part` / `substr`，不属于 15 组兼容承诺。
