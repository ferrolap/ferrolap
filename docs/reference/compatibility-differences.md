# 兼容性差异清单

## SQL 语义（相对 Doris / StarRocks）

| 语义 | Ferrolap M2 | Doris / StarRocks | 决策 |
| --- | --- | --- | --- |
| `STRING` 作为键列 | 禁止作为排序键或键列。类型非法时返回 1210 / HY000，消息含列名和类型。 | 跟随 Doris 的键列规则；StarRocks 将 `STRING` 视为 `VARCHAR` 的别名。 | Q-T14.1 |
| 非空库的 `DROP DATABASE` 未指定 `FORCE` | 拒绝，返回 1105 / HY000。MVP 无 `RECOVER`，有意避免不可恢复的误删。带 `FORCE` 时逐表删除后再删库。 | Doris / StarRocks 无 `FORCE` 也会删表并进入回收站，可用 `RECOVER` 恢复。 | Q-T14.2 |
| `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` | 接受，但每条语句独立提交；`ROLLBACK` 不撤销已执行的语句。语义相同的写法（`AND NO CHAIN`、`BEGIN`/`COMMIT`/`ROLLBACK` 后的 `WORK`、`TRANSACTION`）同样接受；带事务模式（如 `READ ONLY`）、`AND CHAIN`、`SAVEPOINT` 的形式返回 1235 / 42000。与多语句组合时仍是每条独立提交（#53 / MVP §6.7）。 | `ROLLBACK` 撤销本事务内已执行的语句。 | MVP §6.7；测试计划 §2.10.2 |

除事务语句一行外，以上差异由架构师于 2026-11-21 定稿。详见 [MVP §7.1](../design/phase1-standalone-mvp.md#71-sql-子集)。

## MySQL 协议与显示（2026-11-27 裁定登记）

详见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md)。P4 可按上游行为上线并登记差额，不把这些差额当作 M5 最终交付（`CLIENT_DEPRECATE_EOF` 总是开启是已接受的产品选择，不是待补差额）。本表不将 M5 标为签收。

| 项 | Ferrolap 行为 | 对照 / 说明 | 决策 |
| --- | --- | --- | --- |
| P4 可先按上游上线的差额 | collation 写死 33（不是 45）；暂缺 `CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_MULTI_STATEMENTS`；走上游 `QueryResultWriter` 时字符列 charset 写成 33、decimals 恒为 0；`COM_FIELD_LIST` 固定空 EOF；认证失败 errno 暂时 1698（不经 `map_error_kind`）；未支持命令常被写成 OK，`COM_STMT_SEND_LONG_DATA` 静默追加 | 相对设计目标（问候 collation 45、P6 前补上后三位 capability、ColumnDefinition41 写出 §6.5 的 charset 45 / 63 与 decimals、真正实现 `COM_FIELD_LIST`、错误密码 / 未知用户 1045、未支持命令 1047）的暂态差异。M5 签收前须按裁定补齐。`authenticate` 可以返回 Ok 之前，必须先合入认证失败 1045，以及至少 `COM_CHANGE_USER`、`COM_RESET_CONNECTION`、`COM_PROCESS_KILL` 不得回 OK | 2026-11-27 Q5 |
| FLOAT / DOUBLE 文本 | Rust 最短十进制（`2.0` → `2`） | 不对齐 MySQL / DataFusion 显示；与 mysql CLI 的显示差异 | 2026-11-27 Q9（维持 #50） |
| `SELECT @@max_allowed_packet` | opensrv 对精确匹配拦截并写死 67108864，不走 `on_query` | 避免与系统变量表冲突；登记为已知差异或 compat 项 | 2026-11-27 Q5 |
