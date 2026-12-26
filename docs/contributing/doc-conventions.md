# Ferrolap 文档目录与写作约定

> **日期**：2026-11-13，Asia/Shanghai（UTC+8）
> **状态**：项目经理已采纳方向。
> **原则**：PR #1 已有的 `docs/architecture/`、`docs/design/` **保持原地**。本约定在其旁扩展用户文档与工程文档。

---

## 1. 建议的 `docs/` 目录树与 owner

```text
docs/
├── README.md                          # 总索引（已有，扩展）
├── glossary.md                        # 中英术语表（owner：技术文档工程师）
├── contributing/
│   └── doc-conventions.md             # 本文
│
├── architecture/                      # 【保留】架构决策与总览
│   ├── architecture-decisions.md
│   └── overview.md                    # 架构概览（已完成，含 overview.en.md）
│
├── archive/                           # 已取代文档（站点不展示）
│
├── design/                            # 【保留】技术设计
│   ├── phase1-standalone-mvp.md
│   ├── storage-layer.md
│   ├── query-engine.md
│   ├── metadata.md
│   └── protocol.md
│
├── prd/
├── test/
├── ops/
├── user-guide/                        # 对外；配 *.en.md
├── reference/                         # 对外；配 *.en.md
├── migration/                         # 对外；配 *.en.md
└── adr/
```

仓库根另设 `website/`（Docusaurus 3 脚手架）与 `.github/workflows/docs-build.yml`（只构建、不部署；按[项目约定](../process/project-conventions.md)，当前不启用 CI，不改 `.github/`）。不要把 `docs/design` 搬进网站目录。

### 1.1 按目录的 owner（已确认）

front-matter 的 `owner` 字段填写下表「owner」列。一篇跨目录的文档取主责模块。

| 目录 / 文档 | owner |
| --- | --- |
| `docs/architecture/`、`docs/design/phase1-standalone-mvp.md` | 架构师 |
| `docs/design/storage-layer.md`（及存储相关设计） | 存储引擎工程师 |
| `docs/design/query-engine.md`（及查询 / 优化 / 调度） | 查询引擎工程师 |
| `docs/design/metadata.md`、分布式相关设计 | 分布式元数据工程师 |
| `docs/design/protocol.md`、CI、工程基础设施文档 | 协议与工程基础工程师 |
| 导入（Stream Load / FILES / 后续 Routine Load 等） | 数据接入工程师 |
| `docs/prd/` | 产品经理 |
| `docs/test/` | 测试经理（自动化部分：测试开发工程师） |
| 基准方案与 `docs/test/benchmarks.md` | 性能基准工程师 |
| `docs/ops/` | 运维与发布工程师 |
| `docs/user-guide/`、`docs/reference/`、`docs/migration/`、`docs/glossary.md` | 技术文档工程师 |
| `docs/adr/` | 架构师 |
| `docs/archive/` | 原文档 owner；迁移与索引由技术文档工程师维护 |
| `website/`、`.github/workflows/docs-build.yml` | 技术文档工程师（与协议与工程基础工程师协作 CI） |

PR #1 文档合入后的归宿：

| 现有文件 | 合入后位置 | 站点是否展示 |
| --- | --- | --- |
| `docs/architecture/architecture-decisions.md` | 不动 | 可选「设计」分组，或仅仓库内 |
| `docs/design/phase1-standalone-mvp.md` | 不动（本批换为草案 v5） | 可选「设计」分组 |
| `docs/README.md` / 根 `README.md` | 随目录更新 | 站点发布后外链 |

---

## 2. 文件命名

- **kebab-case** 英文文件名 + `.md`。不要用空格或中文文件名。
- 一篇文档一个主题。
- 已取代文档：迁入 `docs/archive/`，文首保留取代横幅与新位置链接；原路径可留仅含链接的跳转页（可选）。
- 图片放 `docs/assets/<area>/`，用相对路径。
- 英文配对：与中文**同目录**，文件名加 `.en`，例如 `quick-start.md` 与 `quick-start.en.md`。中文是默认源，不加 `.zh`。
- ADR：`adr/NNNN-short-title.md`，编号单调递增。
- 不要在 `docs/` 下提交 ClickBench / TPC-H 查询文本或数据集（P4 已关闭：运行时获取）。

---

## 3. Front-matter / 元数据

所有新建 Markdown 在标题前使用 YAML front-matter。PR #1 已有文档目前用引用块写元数据，不强制回溯，但再修订时应补上。

```yaml
---
title: 存储层详细设计
lang: zh                 # zh | en
status: draft            # draft | review | accepted | superseded
owner: 存储引擎工程师    # 使用 §1.1 的角色名，不要只写模块英文
module: storage          # architecture | query-engine | storage | metadata
                         # | protocol | ingestion | ops | testing | benchmark | prd
doc_version: "2"         # 文档自身版本，不是产品版本
product_version: unreleased   # unreleased | v0.1.0 | ...
milestone: M4            # M0–M9 或 phase-0 | phase-1 | ...
last_updated: 2026-12-26
supersedes:
  - design/storage-layer-r1.md
replaces_url:            # status=superseded 时必填
---
```

| 字段 | 规则 |
| --- | --- |
| `status` | `draft` 可讨论；`review` 待评审；`accepted` 为现行规格；`superseded` 必须在正文顶部链接到替代文档 |
| `owner` | 填写 §1.1 的中文角色名，便于按责任人检索 |
| `module` | 与代码模块对齐 |
| `doc_version` | 文档大改时递增 |
| `product_version` | 用户文档在 v0.1.0 发布前一律 `unreleased`，正文标明「面向阶段 0，软件尚未发布」 |
| `milestone` | 主要覆盖的里程碑；跨多个时在正文列出 |
| `last_updated` | `YYYY-MM-DD`，按 Asia/Shanghai 日历日 |
| `lang` | 源语言。英文配对写 `lang: en`，可用 `source: quick-start.md` 指向中文源 |

---

## 4. 版本标注规则

1. **设计文档**：用 `status` + `doc_version` + 日期。吸收评审后升 `doc_version` 并记变更要点。
2. **用户 / 参考 / 运维文档**：发布前标注未发布与适用里程碑。发布后按产品版本走站点版本机制（v0.1.0 起再打开 Docusaurus versioning）。
3. **取代**：旧文迁入 `archive/` 或就地留横幅，不要静默删除。
4. **路线图阶段 vs 里程碑**：阶段 0–4 是产品路线图；M0–M9 是阶段 0 内的工程里程碑。写全称。
5. **已关闭决策**：P1 / P4 / P8 已在 MVP §10.1，不要再写成待确认。其它开放问题（如 P5–P7、P9–P11）须用提示框标明。

---

## 5. 中英策略（已确认）

- **中文是所有文档的主语言**。专有术语首次出现用「中文（English）」，规范名以 [glossary.md](../glossary.md) 为准。
- **必须提供英文**的（对外用户文档）：快速开始、用户手册（`user-guide/`）、SQL 等参考（`reference/`）、迁移指南（`migration/`），以及项目 README 中已有的短双语。术语表本身已是中英对照。
- **不必双语**的：**设计与架构文档保持仅中文**（`architecture/`、`design/`、ADR、PRD、测试计划、内部 runbook）。例外：`architecture/` 下的文档**可以**提供英文版（`*.en.md`），例如面向外部贡献者的[架构概览](../architecture/overview.md)；有英文版时须与中文版同步更新。
- **配对方式**：同目录 `foo.md`（中文源）+ `foo.en.md`（英文）。站点构建时把 `*.en.md` 拷到 Docusaurus 的 `i18n/en/...`。
- 不要把已有的 `docs/design`、`docs/architecture` 拆进 `docs/zh/` 与 `docs/en/` 大树。
- 英文稿的术语必须与 glossary 的英文规范名一致。代码标识符、SQL 关键字、HTTP 路径、配置键保持原文，不翻译。

---

## 6. 文档模板

### 6.1 设计文档

```markdown
---
title: <模块>详细设计
lang: zh
status: draft
owner: <§1.1 角色名>
module: <module>
doc_version: "1"
product_version: unreleased
milestone: <M4 或 phase-1>
last_updated: YYYY-MM-DD
---

# <模块>详细设计

> **上游**：链到架构决策、MVP、术语表、相关 ADR。

## 1. 背景与目标
## 2. 非目标
## 3. 术语
<!-- 只写本模块新增或易混的词，并链到 docs/glossary.md -->
## 4. 接口与数据模型
## 5. 核心流程
## 6. 失败与一致性
## 7. 与相邻模块的边界
## 8. 里程碑与验收
## 9. 已决策 / 待决策
## 10. 参考
```

### 6.2 用户指南页面

```markdown
---
title: <例如：用 Stream Load 导入数据>
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: YYYY-MM-DD
---

# <标题>

前置条件：<版本或里程碑、如何启动 ferrolapd>。

## 你将完成什么
## 步骤
## 验证
## 常见问题
## 相关参考
```

### 6.3 运维 Runbook

```markdown
---
title: <例如：单机部署>
lang: zh
status: draft
owner: 运维与发布工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: YYYY-MM-DD
---

# <标题>

## 适用范围与假设
## 前置检查
## 操作步骤
## 验证（含 /api/health、关键 metrics）
## 回滚
## 告警与应急
```

### 6.4 测试计划

```markdown
---
title: <例如：阶段 0 测试计划>
lang: zh
status: draft
owner: 测试经理
module: testing
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: YYYY-MM-DD
---

# <标题>

## 范围与非范围
## 测试层次（单元 / 存储一致性 / SQL 回归 / 客户端矩阵 / 基准）
## 环境与数据（注明哪些运行时下载）
## 通过准则
## CI 与日常任务的分工
## 风险与缺口
```

---

## 7. 写作风格（短清单）

- 先给结论或步骤，再给理由。把「建议」与「已决策」分开写。
- 术语以 [glossary.md](../glossary.md) 为准；发现新的摇摆，先改 glossary 再改正文。
- **Segment 写法（已冻结）**：每篇文档中 Segment 第一次出现时写「Segment（数据文件）」，后文只写 Segment，不要加「数据文件」前缀，也不要写成「数据文件（Segment）」。不要为了格式统一而给每一次出现都加注解。
- 文档显示名与代码标识符可以不同（见术语表 §0 与 identifier 列），不要为了中文名去改代码字段。
- 不要在用户文档里讨论 crate 名或未发布的内部 trait，除非是贡献者文档。用户文档不要出现 Tablet（内部逻辑视图）。
- 外部事实写明读取日期与来源。
- 许可证：不要把 CC BY-NC-SA 的 ClickBench 查询/数据拷进仓库。

---

## 8. 与项目约定的关系

提交、分支、合入前检查、构建环境、依赖、支出与 CI 以 [Ferrolap 项目约定](../process/project-conventions.md) 为准。本文只约定文档目录与写作。两者不一致时，以项目约定为准。

### 8.1 提交与分支

- Ferrolap 仓库的提交信息、代码注释和 PR（标题与正文）都用中文。其他仓库用英文。
- 提交、注释和 PR 中不出现生成工具的名称、署名或共同作者行（例如 `Co-authored-by`）。
- 修复只追加新提交，不 amend、不 rebase、不 force-push。
- 分支与 `main` 冲突时，把 `main` 合并进分支，同样只追加新提交。
- PR 用 squash 合入 `main`，合入前先通过两位只读评审并行评审（代码评审工程师与缺陷管理工程师）。评审结论只有「通过」和「需修改」两种，结论须附问题清单。

### 8.2 构建环境

默认构建只需 C 编译器（`cc` / `gcc` 或 `clang`），不需要 `g++`、`make` 或 `cmake`。启用 `ferrolap-load/kafka` 特性或 `--all-features` 构建时，还需要 C++ 编译器（`g++` 或 `clang++`/`c++`）与 `make` 以静态编译内置 `librdkafka`，仍不需要 `cmake` 或 `pkg-config`。详见[项目约定 §5](../process/project-conventions.md#5-构建环境)。

Rust 工具链版本以仓库根目录的 `rust-toolchain.toml` 为准。从源码构建 `ferrolapd` 的命令见[快速开始](../user-guide/quick-start.md)：

```bash
cargo build --release --bin ferrolapd
```

### 8.3 合入前检查

本地并行执行合入前检查时，最多同时运行两个检查任务，其余排队等待。完整检查的项目与仓库内可查到的命令见项目约定 §3.1。本地常用命令如下：

```bash
cargo fmt --check
cargo test --workspace --locked --offline --all-targets
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --all-features
cargo deny check
scripts/check-deps.sh
scripts/check-license.sh
```

`scripts/check-deps.sh` 检查默认与全特性两套依赖图。`scripts/check-license.sh` 是许可证守卫。

cargo-deny（默认检查及全特性 cargo-deny / DENYALL 均适用）只因 `serde_json` 1.0.154 的 RUSTSEC-2026-0649、RUSTSEC-2026-0650、RUSTSEC-2026-0659 失败，并且 bans、licenses、sources 都 ok 时，算通过。该例外在 Wei 有新决定前有效；其他任何失败一律阻塞。暂不升级 `serde_json`，也不改 `deny.toml`。

原提交已经通过完整检查、之后只合并了 `main` 的分支，只需跑受影响模块的快速检查；快速检查日志须包含 `MODE=QUICK` 和 `PASSED_FULL=<原提交>`，并用 `git show --remerge-diff` 核对合并提交。只要之后有新的非合并提交，就必须重跑完整检查。合入后再对 `main` 跑一次完整检查兜底。纯文档 PR 不跑合入后检查。

### 8.4 依赖、支出与文档

- 新增或升级依赖都要先经 Wei 批准。依赖许可证必须与 Apache-2.0 兼容。
- 任何付费机器、服务、账号或 CI，都要先经 Wei 批准。当前不启用 CI，不改 `.github/`。
- 文档不提及、也不对比其他数据库产品。MySQL 协议、客户端兼容性和依赖库可以写名字。
