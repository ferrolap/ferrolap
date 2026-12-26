---
title: Ferrolap 项目约定
lang: zh
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "2"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# Ferrolap 项目约定

> **性质**：本文整理的是与 Wei 的约定。后续如有变更，以 Wei 的书面确认为准。
> **日期**：2026-12-26（北京时间，Asia/Shanghai）
> **范围**：提交与评审、合入前检查、依赖、支出与 CI、文档规则、文档站点，以及暂缓与待决定事项。本文只记录约定，不改变任何代码、依赖清单或工作流配置。
> **相关文档**：[文档目录与写作约定](../contributing/doc-conventions.md)、[ADR 0002：文档站点用 Docusaurus](../adr/0002-docs-site-docusaurus.md)、[阶段 1 第九批并行切片设计](../design/phase1-batch9-slices.md)。

## 1. 提交规范

- Ferrolap 仓库的提交信息、代码注释和 PR（标题与正文）都用中文。
- 其他仓库（例如 opensrv fork）用英文。
- 所有仓库的提交、注释和 PR 中都不出现任何生成工具的名称、署名或共同作者行（例如 `Co-authored-by`）。

## 2. 分支与合并

- 修复只追加新提交，不 amend、不 rebase、不 force-push。
- 分支与 `main` 冲突时，通过把 `main` 合并进分支来解决，同样只追加新提交。
- PR 用 squash 合入 `main`。
- 每个 PR 都要先通过两位只读评审并行评审（代码评审工程师与缺陷管理工程师）。评审结论只有「通过」和「需修改」两种，结论须附问题清单。

## 3. 合入前检查

本地并行执行合入前检查时，最多同时运行两个检查任务，其余排队等待。

### 3.1 完整检查

完整检查包括以下各项：

| 检查项 | 仓库内可查到的命令 |
| --- | --- |
| 格式 | `cargo fmt --check`（见[第一阶段技术方案 §8.3](../design/phase1-standalone-mvp.md)） |
| 构建 | 全目标构建。仓库内文档只写「全目标构建」，未给出命令，此处只列检查项 |
| 全部测试 | `cargo test --workspace --locked --offline --all-targets`（见 [M1 验收记录](../test/m1-acceptance.md)） |
| 文档测试 | 仓库内文档未给出单独命令，此处只列检查项 |
| clippy | `cargo clippy --workspace --all-targets -- -D warnings`（见第一阶段技术方案 §8.3） |
| 全特性 clippy | `cargo clippy --all-features`（见[第八批设计](../design/phase1-batch8-slices.md)） |
| 依赖方向 | `scripts/check-deps.sh`，检查默认与全特性两套依赖图 |
| cargo-deny | `cargo deny check`（见第一阶段技术方案 §8.3） |
| 全特性 cargo-deny | `cargo deny check` 以 `--all-features` 再跑一次（见第一阶段技术方案 §4.4 相关说明） |
| 许可证 | `scripts/check-license.sh`（许可证守卫，见 [M2 验收记录](../test/m2-acceptance.md)） |

上表命令以仓库内文档和脚本的写法为准；本地执行时通常另加 `--locked --offline`。

### 3.2 只合并了 main 的分支

- 原提交已经通过完整检查、之后只合并了 `main` 的分支，只需跑受影响模块的快速检查；快速检查日志须包含 `MODE=QUICK` 和 `PASSED_FULL=<原提交>`，并用 `git show --remerge-diff` 核对合并提交。合入后再对 `main` 跑一次完整检查兜底。
- 只要分支在原提交之后有任何新的非合并提交，就必须重跑完整检查。
- 纯文档 PR 不跑合入后检查（仓库内目前未另行规定纯文档 PR 的合入前检查清单）。

## 4. 已知例外：cargo-deny 与 serde_json

cargo-deny（默认检查及全特性 cargo-deny / DENYALL 均适用）只因 `serde_json` 1.0.154 的 RUSTSEC-2026-0649、RUSTSEC-2026-0650、RUSTSEC-2026-0659 失败，并且 bans、licenses、sources 都 ok 时，算通过。该例外在 Wei 有新决定前有效；其他任何失败一律阻塞。

暂不升级 `serde_json`，也不改 `deny.toml`。

## 5. 构建环境

- **默认构建**（`cargo build`、`cargo check --workspace`）：只需 C 编译器（`cc` / `gcc` 或 `clang`），供依赖图中的 `libz-sys`、`ring`、`zstd-sys` 编译 C 代码及链接；不需要 `g++`、`make` 或 `cmake`。
- **全特性或 `ferrolap-load/kafka` 构建**（`--all-features`、`--features ferrolap-load/kafka`）：除 C 编译器外，还需要 C++ 编译器（`g++` 或 `clang++`/`c++`，内置 `librdkafka` 的 `./configure` 脚本会检查 C++ 编译器）和 `make`，通过 `./configure` 与 `make -C src librdkafka.a` 静态构建内置 `librdkafka`；不需要 `cmake` 或 `pkg-config`（未启用 `cmake-build` 特性）。

## 6. 依赖

- 新增或升级依赖都要先经 Wei 批准。
- 依赖的许可证必须与 Apache-2.0 兼容。
- 具体版本以 `main` 上的 `Cargo.toml`（工作区与各 crate）为准。

### 6.1 已批准的依赖 pin

| 依赖 | 已批准的 pin | `main` 上当前情况（`c059368`） |
| --- | --- | --- |
| `arrow-flight` | `=59.3.3` | `main`（`3e3cdaa`，#250）上已有；`main` 上当前为 `=59.3.3` |
| `datafusion`（由 `ferrolap-load` 引入） | `=55.3.0` | 工作区 `Cargo.toml` 当前为 `=55.3.0`；#254 之后 `ferrolap-load` 已直接依赖 `datafusion =55.3.0`（`crates/ferrolap-load/Cargo.toml` 使用 `datafusion = { workspace = true }`） |
| `aes-gcm` | `=0.11.1` | 工作区 `Cargo.toml` 当前为 `=0.11.1`；#289 之后 `ferrolap-catalog` 已直接用于 Secret 信封加密 |
| `rdkafka`（可选的 `kafka` 特性） | `=0.39.0` | 工作区 `Cargo.toml` 当前为 `=0.39.0`；#288 之后 `ferrolap-load` 的 `kafka` 特性已接入可选依赖 `rdkafka =0.39.0`（`default-features = false, features = ["tokio"]`），`Cargo.lock` 已包含 `rdkafka 0.39.0` 与 `rdkafka-sys 4.11.1+2.16.0`（静态构建内置 `librdkafka`，不启用 `ssl` / `sasl` / `libz` / `zstd` / `cmake-build`） |
| `hyper-rustls`、`rustls`（与 `hyper =1.13.1` 兼容） | 与 `hyper =1.13.1` 兼容的版本 | `main` 上当前为 `hyper-rustls =0.27.11`、`rustls =0.23.49` |
| `apache-avro` | `=0.23.0` | 工作区 `Cargo.toml` 当前为 `=0.23.0` |
| openraft / tonic / prost 一组 | 一组 | `main` 上当前为 `openraft =0.10.2`、`openraft-rt-tokio =0.10.2`、`tonic =0.14.11`、`tonic-prost =0.14.11`、`prost =0.14.6` |
| `hyper` | `=1.13.1` | 工作区 `Cargo.toml` 当前为 `=1.13.1` |

### 6.2 尚未批准的依赖事项

- `serde_json` 升级（`main` 上当前维持 `=1.0.154`）。
- Stream Load 的 gzip/zstd 解压库。

这两项在[第九批设计 §10](../design/phase1-batch9-slices.md) 中分别列为 W-4、W-3，状态为「待 Wei 决定」。

## 7. 支出与 CI

- 任何付费机器、服务、账号或 CI，都要先经 Wei 批准；优先零成本方案。
- 当前不启用 CI，不改 `.github/`。

## 8. 文档规则

- 文档不提及、也不对比其他数据库产品。
- MySQL 协议、客户端兼容性和依赖库可以写名字。

## 9. 文档站点

文档站点从主仓库通过 GitHub Pages 发布，地址是 <https://ferrolap.github.io/ferrolap/>。发布方式见 [ADR 0002](../adr/0002-docs-site-docusaurus.md)。

## 10. 暂缓与待决定

### 10.1 暂缓

以下事项按与 Wei 的约定暂缓：

- #101、#121（需要付费机器）
- #110（2PC）
- `COM_STMT_RESET`
- `DphypJoinReorder`

以上各项统一以「暂缓」为准；[第九批设计 §9](../design/phase1-batch9-slices.md) 的原分类（把 #110、`COM_STMT_RESET`、`DphypJoinReorder` 写为「严格排除」，把 #101 与 #121 写为「显式排除」，涉及付费机器资源）只作参考。

### 10.2 待决定（W-1 到 W-5）

以下条目照录[第九批设计 §10「待 Wei 决定的事项」](../design/phase1-batch9-slices.md)的编号与原文标题。该节写明这些事项「状态均为“待 Wei 决定”」，本文同样记为**待决定**，不表示已经裁定。

| 编号 | 原文标题（第九批设计 §10） | 来源 | 状态 |
| --- | --- | --- | --- |
| W-1 | Stream Load 2PC 与 Issue #110 的边界取舍 | `docs/design/phase1-batch9-slices.md` §10 | 待决定（原文：待 Wei 决定） |
| W-2 | HSAP v1 正式点查 SLO 与 #101 / #121 测试机资源 | `docs/design/phase1-batch9-slices.md` §10 | 待决定（原文：待 Wei 决定） |
| W-3 | Stream Load gzip / zstd 解压库 | `docs/design/phase1-batch9-slices.md` §10 | 待决定（原文：待 Wei 决定） |
| W-4 | `serde_json` 升级 | `docs/design/phase1-batch9-slices.md` §10 | 待决定（原文：待 Wei 决定） |
| W-5 | 部分列 `UPDATE` 是否纳入阶段 1 | `docs/design/phase1-batch9-slices.md` §10 | 待决定（原文：待 Wei 决定） |

各事项的选项与代价以第九批设计 §10 原文为准。
