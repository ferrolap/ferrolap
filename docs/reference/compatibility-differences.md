# SQL 兼容性差异清单

| 语义 | Ferrolap M2 | Doris / StarRocks | 决策 |
| --- | --- | --- | --- |
| `STRING` 作为键列 | 禁止作为排序键或键列。类型非法时返回 1210 / HY000，消息含列名和类型。 | 跟随 Doris 的键列规则；StarRocks 将 `STRING` 视为 `VARCHAR` 的别名。 | Q-T14.1 |
| 非空库的 `DROP DATABASE` 未指定 `FORCE` | 拒绝，返回 1105 / HY000。MVP 无 `RECOVER`，有意避免不可恢复的误删。带 `FORCE` 时逐表删除后再删库。 | Doris / StarRocks 无 `FORCE` 也会删表并进入回收站，可用 `RECOVER` 恢复。 | Q-T14.2 |
| `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` | 接受，但每条语句独立提交；`ROLLBACK` 不撤销已执行的语句。语义相同的写法（`AND NO CHAIN`、`BEGIN`/`COMMIT`/`ROLLBACK` 后的 `WORK`、`TRANSACTION`）同样接受；带事务模式（如 `READ ONLY`）、`AND CHAIN`、`SAVEPOINT` 的形式返回 1235 / 42000。 | `ROLLBACK` 撤销本事务内已执行的语句。 | MVP §6.7；测试计划 §2.10.2 |

除事务语句一行外，以上差异由架构师于 2026-11-21 定稿。详见 [MVP §7.1](../design/phase1-standalone-mvp.md#71-sql-子集)。
