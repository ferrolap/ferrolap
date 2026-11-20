# M1 核心抽象本地验收

依据 [测试计划 §4.4 的 M1 专项验收](test-plan.md#m1-核心抽象)，在 `96d40a6` 加本 P12 PR 的工作区执行。M1 使用的 `MemMetaStore` 和 memory `ObjectStore` 均仅在进程内保存状态，进程退出后数据消失。

以下测试已随 `cargo test --workspace --locked --offline --all-targets` 运行。表中的测试名可作为对应 crate 的 `cargo test -p <crate> --locked --offline <测试名>` 过滤条件。

| 条目 | 测试计划摘要 | 本地验证 | 结果 | 对应 PR |
| --- | --- | --- | --- | --- |
| 1 | 所有公开 trait 有 rustdoc，文档 lint 零告警 | `cargo check --workspace --all-targets --locked --offline` 和默认、全 feature 两轮 Clippy；17 个 crate 的库根及 `ferrolapd` 入口均启用 `#![deny(missing_docs)]` | 通过，零 `missing_docs` 诊断 | 本 P12 PR |
| 2 | MemEngine 通过 S0 存储一致性套件，PR 规模每个属性至少 256 例 | `ferrolap-storage-api` 的 `conformance::tests` 覆盖写后读一致、快照隔离、提交原子性、abort 不可见、并发提交、版本单调和 `changes_between`；`operation_sequence_matches_model` 配置 256 例；编解码属性测试同样配置 256 例 | 通过；每日 10,000 例规模待获批 | #19、#26 |
| 3 | storage-api、types、catalog、protocol 的依赖图无 DataFusion、Parquet 或具体格式、协议、MetaStore 实现 | `CARGO_NET_OFFLINE=true ./scripts/check-deps.sh` 检查默认和全 feature 依赖图。在两轮内存图中分别加入 storage-api 直接或经 common 到达 `ferrolap-storage-row` 和 `redb` 的边，均触发具体实现依赖报错。模拟可选依赖时仅在全 feature 图加入该边，默认图通过，全 feature 图报错 | 通过，两轮真实依赖图均通过，catalog 的非默认 `mem-store` 可启用，合成负例均按预期拦截 | #10、#15、#16、#27 |
| 4 | 内存 MetaStore 通过 MetaStore 一致性套件 | `ferrolap-catalog` 的 `memory_store_passes_conformance_suite` 运行共享的 `conformance::run_all` | 通过 | #10、#13 |
| 5 | Snapshot / Manifest JSON 往返及前向兼容测试通过 | `ferrolap-storage-api` 的 `file_codec::tests` 检查黄金字节、往返、缺省字段、未知字段、拒绝 v2 和拒绝缺失必填分桶版本；`codec_properties` 集成测试检查往返字节稳定性及未知格式版本 | 通过 | #11、#19、#22 |
| 6 | storage-api 与 MemEngine 替身通过 HSAP 接口契约测试 | `ferrolap-storage-api` 的 `mem_engine_point_lookup_is_bound_and_finds_nothing`、`hsap_tombstone_is_visible_only_in_new_snapshot` 和 `hsap_truncate_at_final_cas_is_not_retryable` 覆盖快照绑定、墓碑可见性和 epoch 冲突 | 通过 | #20、#26 |
| 7 | HSAP 的 catalog 字段可在内存中写入并读回 | `cargo test -p ferrolap-storage-api --locked --offline --test ddl_create_table ddl_round_trips_pk_row_and_unique_hybrid`；通过表 ID 和表名回读完整 `TableMeta`，覆盖 `keys_type`、`primary_key`、`orientation` 和 `clustering_key` | 通过 | #20、#23 |

本地检查使用 `CARGO_BUILD_JOBS=3`。格式、全目标构建和测试、doctest、默认和全 feature 的 Clippy（`-D warnings`）、两种依赖图及 `cargo deny check` 均通过。依赖审计使用可写的本地 advisory DB 副本并离线执行。Cargo 1.100.0 报告根清单中已有的 22 项未使用 workspace 依赖，`cargo deny` 按现有策略报告非禁止依赖的重复版本。
