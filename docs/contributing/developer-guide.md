---
title: 开发者上手说明
lang: zh
status: draft
owner: 架构师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# 开发者上手说明

> **基准**：本文按 `origin/main` `4ec76ee` 的代码、脚本与配置编写，所列命令均在仓库中核对过。
> **读者**：第一次在本仓库中构建、测试或提交改动的开发者。
> **相关文档**：[文档目录与写作约定](doc-conventions.md)（含贡献指南部分）、[项目约定](../process/project-conventions.md)、[架构概览](../architecture/overview.md)。

提交、分支、评审、合入前检查、依赖与 CI 的规则以[项目约定](../process/project-conventions.md)为准；文档目录与写作规则以[文档目录与写作约定](doc-conventions.md)为准。本文只说明怎么做，不重复这些约定的原文。

## 1. 仓库结构

| 路径 | 内容 |
| --- | --- |
| `Cargo.toml`、`Cargo.lock` | 工作区定义与统一的依赖版本 |
| `rust-toolchain.toml` | 固定的 Rust 工具链版本与组件 |
| `rustfmt.toml` | 格式化配置 |
| `deny.toml` | cargo-deny 的许可证、安全公告与依赖策略 |
| `conf/ferrolap.toml` | 示例配置 |
| `crates/` | 19 个工作区 crate，见下表 |
| `scripts/` | `check-deps.sh`（依赖方向检查）、`check-license.sh`（基准数据许可证守卫） |
| `tests/sqllogictest/` | 自写 SQL 回归用例（`.slt`） |
| `tests/clients/` | MySQL 客户端、JDBC、Python 等客户端探测脚本 |
| `benchmarks/` | 基准脚本与自写建表语句；第三方查询文本与数据集在运行时获取 |
| `docs/` | 文档：架构、设计、用户指南、参考、运维、测试、流程与约定 |
| `website/` | 文档站点脚手架（Docusaurus） |
| `.github/workflows/` | `docs-build.yml`，只构建文档站点；按项目约定当前不启用 CI |

各 crate 的职责与依赖方向见[架构概览 §2](../architecture/overview.md)。

| 分组 | Crate |
| --- | --- |
| 基础 | `ferrolap-common`、`ferrolap-types` |
| 元数据与目录 | `ferrolap-catalog`、`ferrolap-meta-local`、`ferrolap-meta-raft` |
| 存储 | `ferrolap-storage-api`、`ferrolap-storage-columnar`、`ferrolap-storage-row` |
| SQL 与查询 | `ferrolap-sql`、`ferrolap-stats`、`ferrolap-optimizer`、`ferrolap-query`、`ferrolap-session` |
| 协议与接入 | `ferrolap-protocol`、`ferrolap-protocol-mysql`、`ferrolap-http`、`ferrolap-load` |
| 进程与测试 | `ferrolap-server`（`ferrolapd`）、`ferrolap-testkit` |

## 2. 构建要求

- **Rust**：`rust-toolchain.toml` 固定 `channel = "1.100.0"`，并包含 `rustfmt` 与 `clippy` 组件；安装了 `rustup` 时会自动使用该版本。`Cargo.toml` 的 `rust-version` 为 `1.94`，即声明的最低支持版本。
- **C 编译器**（默认构建必需）：依赖图中的 `ring`、`zstd-sys`、`libz-sys` 通过 `cc` 编译纯 C 代码，链接也经 C 编译器驱动完成。默认构建不需要 `g++`、`make` 或 `cmake`。
- **C++ 编译器（`g++`）与 `make`**（`--all-features` 或 `--features ferrolap-load/kafka` 构建必需）：启用 Kafka Routine Load 后端后，会引入 `rdkafka 0.39.0` 与 `rdkafka-sys 4.11.1+2.16.0`，通过内置 `librdkafka` 的 `./configure`（检查 C++ 编译器）与 `make -C src librdkafka.a` 静态构建，不需要 `cmake` 或 `pkg-config`。
- **Python 3**：`scripts/check-deps.sh` 与 `scripts/check-license.sh` 内嵌 Python 脚本。
- **cargo-deny**：`cargo deny check` 需要安装 cargo-deny。

## 3. 构建

```bash
cargo build --release --bin ferrolapd
```

开发时可以只检查某个 crate：

```bash
cargo check -p ferrolap-types --locked --offline
```

从源码启动 `ferrolapd` 的步骤见[快速开始](../user-guide/quick-start.md)。

## 4. 测试

### 4.1 全部测试

```bash
cargo test --workspace --locked --offline --all-targets
```

只跑一个 crate 或一个测试目标：

```bash
cargo test -p ferrolap-server --locked --offline --test startup
```

### 4.2 SQL 回归（sqllogictest）

```bash
cargo test --locked --offline -p ferrolap-testkit --test sqllogictest
```

驱动会把 `tests/sqllogictest/` 下的每个 `.slt` 文件分别以进程内内存引擎、进程内列存引擎和 MySQL 协议客户端执行。只跑进程内用例可在命令末尾加 `self_authored_sqllogictests`，只跑协议用例可加 `协议`。用例写法见 [tests/sqllogictest/README.md](../../tests/sqllogictest/README.md)。协议用例需要能监听并连接 `127.0.0.1` 上的临时端口。

### 4.3 需要外部服务的测试

连接本机 MinIO 的 S3 用例标了 `#[ignore]`，默认的 `cargo test` 不会运行它们。要运行时，设置 `FERROLAP_TEST_S3_ENDPOINT`、`FERROLAP_TEST_S3_BUCKET`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`，并加上 `-- --ignored`，例如：

```bash
cargo test -p ferrolap-storage-api --locked --offline -- --ignored s3_minio
```

这些用例分布在 `ferrolap-storage-api`、`ferrolap-storage-columnar` 与 `ferrolap-server` 中。被显式运行但缺少上述环境变量时，用例直接失败，不会静默跳过。其余 S3 测试使用进程内替身，不需要外部服务。

另有按需手动执行的 `#[ignore]` 用例，例如行存热缓存点查的本地采样档：

```bash
cargo test -p ferrolap-storage-row --test s1f5_point_lookup_hot_cache_slo --release -- --ignored --nocapture
```

客户端探测脚本及其所需的客户端版本见 [tests/clients/README.md](../../tests/clients/README.md)。

## 5. 合入前检查

完整检查的项目见[项目约定 §3.1](../process/project-conventions.md)。本地常用命令：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --all-features
cargo test --workspace --locked --offline --all-targets
cargo test --workspace --locked --offline --doc
cargo build --workspace --all-targets --locked --offline
scripts/check-deps.sh
cargo deny check
cargo deny --all-features check
scripts/check-license.sh
```

- `cargo fmt --check` 检查格式。
- `cargo clippy` 的两条命令分别检查默认特性与全特性。
- `cargo test --doc` 运行文档测试。
- `cargo build --workspace --all-targets` 对应完整检查中的全目标构建。
- `scripts/check-deps.sh` 检查默认与全特性两套依赖图的依赖方向。
- `cargo deny --all-features check` 是全特性 cargo-deny；`--all-features` 要写在 `check` 之前。
- 当前 `main` 上，`cargo deny check` 与 `cargo deny --all-features check` 都因 `serde_json` 1.0.154 的 RUSTSEC-2026-0649、RUSTSEC-2026-0650、RUSTSEC-2026-0659 报告 advisories FAILED，bans、licenses、sources 为 ok。advisories 失败需按[项目约定 §4](../process/project-conventions.md)处理。
- `scripts/check-license.sh` 是许可证守卫，`--self-test` 运行它的自检。

本地执行时通常加上 `--locked --offline`。

## 6. 提交与评审

分支、提交说明的语言、追加提交的方式、PR 合入方式与只读评审规则，见[项目约定 §1、§2](../process/project-conventions.md)和[文档目录与写作约定 §8.1](doc-conventions.md)。新增或升级依赖、使用付费资源之前，须按[项目约定 §6、§7](../process/project-conventions.md)先经 Wei 批准。

## 7. 文档贡献

- 文档目录、文件命名、front-matter、中英配对与写作风格见[文档目录与写作约定](doc-conventions.md)。
- 英文配对页与中文页同目录，文件名加 `.en`，例如 `quick-start.md` 与 `quick-start.en.md`。
- 术语以[术语表](../glossary.md)为准。
- 文档不提及、也不对比其他数据库产品，见[项目约定 §8](../process/project-conventions.md)。
- 文档站点的本地构建见 [website/README.md](../../website/README.md)。

## 8. 相关文档

- [文档目录与写作约定](doc-conventions.md)
- [项目约定](../process/project-conventions.md)
- [架构概览](../architecture/overview.md)
- [快速开始](../user-guide/quick-start.md)
- [文档索引](../README.md)
