---
title: 决策：issue #100 M4-01 redb 故障注入替代覆盖与生成模型口径
lang: zh
status: draft
owner: 测试经理
module: testing
doc_version: "1"
product_version: unreleased
milestone: M4
last_updated: 2026-12-25
---

# 决策：issue #100 M4-01 redb 故障注入替代覆盖与生成模型口径

> **状态**：已决（有条件接受）
> **裁定日期**：2026-12-02（北京时间，Asia/Shanghai）
> **书面落地**：[issue #100 评论](https://github.com/ferrolap/ferrolap/issues/100#issuecomment-7385032533)，由 zhangweiwhim 于 2026-12-04 00:33:08 北京时间发布，标题为「书面结论：有条件接受（项目经理确认）」
> **裁定人**：测试经理起草，项目经理确认
> **依据文稿**：测试经理《M4-01 redb 故障注入替代覆盖与生成模型口径裁定》doc_version 1，sha256 `6d4cfb3e1a21ed581bf062ddf41af5dd54e7a24ce834cf47f4d204e196b07a59`
> **整理**：2026-12-25（北京时间，Asia/Shanghai）。本文只收录已有裁定，不新增裁定。
> **范围**：只记录 issue #100 关于 M4-01 的口径，以及据此和 [#113](https://github.com/ferrolap/ferrolap/pull/113) 的生成模型对 M4-01 的改判。本文不表示 M4 里程碑关闭，也不表示软件已发布。

## 结论

1. **M4-01 改为通过。** 依据是 issue #100 的「有条件接受」裁定，以及 [#113](https://github.com/ferrolap/ferrolap/pull/113)「M4：存储一致性生成模型加入 DROP、GC 与进程级 kill 交替」（PR，2026-12-02 17:18:08 北京时间合入 `a360488b61ab6a0ce46ab596092d5517dd61dc4a`）补齐的生成模型。裁定原文第 4 节第 7 款写明：生成模型补齐并在列存 + memory、列存 + local 上通过后，「才允许把 M4-01 从「部分完成」改为「通过」」。issue 评论写明 #113 已按第 4 节补齐生成模型。
2. **`txn.commit()` 内部仍然没有确定性注入，这条限制照实保留。** 裁定条件第 1 条要求回写时写清：相关用例「没有」在 redb 自行 `commit` / `fsync` 过程中做确定性注入；不得把第 1–6 步进程级 kill 写成已经覆盖该内部窗口。该窗口委托给所钉 redb 在 `Durability::Immediate` 下的文档保证。
3. **M4 整体仍是「有保留」。** 裁定原文第 7 节写明「M4 总结论仍为「有保留」，里程碑保持开放」。issue 评论的认可范围写明：不关闭本 issue，不关闭 M4 里程碑，不关闭 #18、Q-T13、Q-T15。

## 裁定内容

**有条件接受。**

接受「MetaStore 边界注入（apply 前失败 / apply 后 `OutcomeUnknown`）+ 提交第 1–6 步及冲突重试的进程级 kill（含调用 `txn.commit()` 之前的钩子）+ 所钉 redb 在 `Durability::Immediate` 下对提交原子性与崩溃恢复的文档保证」，作为测试计划 §2.7「redb 事务提交中」的替代覆盖。不要求 fork redb，也不再把「无法向 `txn.commit()` 内部插桩」单独列为阻止 M4-01 通过的缺口。

条件如下（照录裁定原文第 1 节）：

1. 回写时必须写清覆盖边界：上述用例**没有**在 redb 自行 `commit` / `fsync` 过程中做确定性注入；不得把第 1–6 步进程级 kill 写成已经覆盖该内部窗口。该窗口委托给所钉 redb 的文档保证，不另设「绕着 `commit` 定时杀进程」的必选门槛——该类循环不是确定性注入，不能替代文档保证，也不得当作本条已测证据。
2. MetaStore 边界的两条用例锁住的是提交器 / SQL 在活进程里的语义（且实现用的是内存 `MemMetaStore` 包装器），**不是**「真实进程崩溃后出现 `OutcomeUnknown`」。真实崩溃由进程级 kill + 重启覆盖。`OutcomeUnknown` 后不回读表头仍是存储设计 r3.24 §5.5 的后续项，不纳入本条替代覆盖的缺口，也不在本裁定中改判。
3. 本裁定只关闭「替代覆盖」这一口径问题。共享生成模型仍须按第 4 节补齐 DROP / kill / GC 交替，并在列存 + memory、列存 + local 上通过后，才可将 M4-01 改为通过。每日大规模任务未获批，保持未跑，不判失败。
4. 所钉 redb 以 workspace `Cargo.toml` 的 `redb = { version = "=4.6.0" }` 与 `Cargo.lock`（`version = "4.6.0"`）为准。若升级 redb，须重新核对 `Durability::Immediate` 与 `WriteTransaction::commit` 的文档保证后再沿用本口径。

裁定原文起草时写明「不因此把 M4-01 从「部分完成」改为「通过」」，因为当时生成模型尚未补齐。issue 评论随后写明 #113 已按第 4 节补齐生成模型，因此 M4-01 按上述条件改为通过。

## 生成模型（#113）

#113 是 PR，不是 issue。它扩展了 `operation_sequence_matches_model_on_columnar_memory` / `_local`：固定种子 `0x4d34_01c0`；列存 + memory 256 组；列存 + local 在 Unix 上为 252 组 `MemMetaStore` + `DurableLocalFileSystem`，另 4 组全程 `RedbMetaStore`（同一对象目录与同一 `meta.redb`），在 `BeforeMetaBatch` 握手后由父进程 SIGKILL 子进程并重启。生成序列中的进程级 kill 仅在提交点前；提交点后的多注入点仍由既有 `kill_after_each_commit_step_then_restart` 覆盖。

## 已有回写

- [测试计划](../../test/test-plan.md) doc_version 5.5 §2.7 已按本裁定回写「redb 事务提交中」的替代覆盖，并写明不把「进程杀在 redb 自行 commit/fsync 之中」写成已由上述用例直接覆盖。
- [M4 验收记录](../../test/m4-acceptance.md) doc_version 8 已把 M4-01 记为通过，签收结论仍为「**结论：有保留。本里程碑保持开放，不得当作已关闭。**」
- 上述回写由 [#126](https://github.com/ferrolap/ferrolap/pull/126) 合入（`a20424aa22c041fcedc73f334f247514eb50c6e2`）。issue 评论曾写明该 PR 将把本裁定收入 `docs/design/decisions/`；#126 合入后该目录中尚无本裁定的独立记录，本文补上这一记录。

## 来源

- [issue #100 书面裁定评论](https://github.com/ferrolap/ferrolap/issues/100#issuecomment-7385032533)，2026-12-04 00:33:08 北京时间发布，结论为「有条件接受」。
- 裁定原稿：测试经理《M4-01 redb 故障注入替代覆盖与生成模型口径裁定》doc_version 1。评论中「以下为裁定原文」之后的正文与原稿正文一致（原稿另有 YAML front-matter）。
- [#113](https://github.com/ferrolap/ferrolap/pull/113)：生成模型补齐。
