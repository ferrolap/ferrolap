# Ferrolap 基准测试方案

> **状态**：v4.3（在 v4.2 之上：按架构师裁定，非 `avg` 的 DECIMAL 除法按向零截断比较；结果为 DECIMAL 的 `avg` 同样按向零截断比较），阶段 0 不套用 v4.1 已确认的点查门槛；真实数据到手后复评
> **日期**：2026-11-13
> **作者**：性能基准工程师
> **适用范围**：阶段 0（单机 MVP，M0~M9）为主，兼顾阶段 1~4 的演进（含阶段 1 HSAP v1 点查）
> **修订说明**：v4 给出点查 SLO 的初始建议；v4.1 将其改为**已确认的初始门槛**，并明确硬门槛按「单计算节点 + 对象存储」测量，三节点数字只作成长期探索、不挡阶段 1 验收。
> **修订说明**：2026-11-20，按架构师决定同步存储设计引用。
> **修订说明**：2026-12-01，v4.2。按架构师对 M4-03 / TPC-H 派生 q8 DECIMAL 比较的裁定回写 §2.2：DECIMAL 列仍精确比对，不改用 DOUBLE 容差；「精确」指先把参考量化到该结果列的实际 scale（四舍五入），再与 Ferrolap 返回的 DECIMAL 字面量精确相等，不对 Ferrolap 一侧再量化；缓存保留主参考原始打印，量化发生在比对时。主次交叉核对若一侧为浮点、一侧为 DECIMAL，同样先量化再精确比较。本规则不套用到 `avg` 列。本轮 q8 主参考与次参考按该规则一致，不定为 `reference_disputed`。DataFusion 除法向零截断；本查询（q8）不受影响。
> **修订说明**：2026-12-15，v4.3。按架构师对 TPC-H Q8 DECIMAL 除法舍入的裁定回写 §2.2：非 `avg` 的 DECIMAL 除法仍做精确比对，不放宽容差；先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等。结果为 DECIMAL 的 `avg` 同样先向零截断再精确比较；结果为 DOUBLE 的 `avg` 仍走 DOUBLE 容差。「本查询（q8）不受影响」只对应向零截断与四舍五入结果相同的规模；scale 0.5 的 Q8 按向零截断比较。本修订不表示 M8 通过。
> **上游文档**：
> - MVP 草案 v5：`docs/design/phase1-standalone-mvp.md`。HSAP 为正式交付，阶段 1 交付 HSAP v1，并写明“热缓存下单点 get 按在线服务的毫秒级要求，具体 SLO 由性能基准工程师确定”。
> - 存储设计 r3.15：`docs/design/storage-layer.md`（点查接口形状自 r3.8 起）。
> - 架构决策：`docs/architecture/architecture-decisions.md`。查询引擎与 PRD 见 §6.3.1。
>
> 下文“MVP 文档”指 `docs/design/phase1-standalone-mvp.md`；“架构决策文档”指 `docs/architecture/architecture-decisions.md`。HSAP v1 排期与接口以草案 v5 与存储设计为准。`4a2d2bb` 上的架构文档和 MVP v2 曾把 HSAP 写成可选，该表述已过时。
>
> **约定**：文中分析型门槛均为**初始值，M4 复评**；§6.3 的点查 SLO 为**阶段 1 HSAP v1 的初始门槛（已确认），阶段 0 不套用；真实数据到手后复评**。结果表格与 JSON 均为**示例格式**，不含任何真实性能数字。机器、费用和运行环境 **M4 前申请**：环境需求已交运维与发布工程师，由其在 M4 前出方案报项目经理，涉及花钱的项报 Wei 审批。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。**现在仍然不开机器，也不跑会产生费用的基准。** 许可证一节是工程层面的合规做法，不是法律意见；按决策，对外发布前再议是否咨询法务。

---

## 目录

1. [目标与范围](#1-目标与范围)
2. [基准集与跑法](#2-基准集与跑法)（含 §2.6 阶段 1 HSAP v1 点查）
3. [参照系统与公平性](#3-参照系统与公平性)
4. [硬件与环境口径](#4-硬件与环境口径)
5. [指标与结果格式](#5-指标与结果格式)
6. [里程碑基准门槛](#6-里程碑基准门槛)（含 §6.3 阶段 1 HSAP v1 点查 SLO）
7. [CI 回归检测](#7-ci-回归检测)
8. [许可证合规（重点）](#8-许可证合规重点)
9. [与 main 上设计文档的对齐与冲突复核](#9-与-main-上设计文档的对齐与冲突复核)
10. [决策记录、风险与开放问题](#10-决策记录风险与开放问题)
11. [资源清单与运维环境需求](#11-资源清单与运维环境需求)
12. [参考资料](#12-参考资料)

---

## 1. 目标与范围

### 1.1 目标

1. **正确性**：TPC-H 派生测试、SSB、ClickBench 全部查询结果与参考结果一致，这是任何性能数字的前提（结果错误的查询不计入性能统计）。
2. **性能基线**：在固定硬件、固定数据、固定口径下给出 Ferrolap 的绝对耗时，以及相对 DataFusion CLI（同内核参照）的比例，用于里程碑验收和路线决策。
3. **防回归**：每个 PR 和每晚自动检测性能回退，并能把回退定位到提交区间。
4. **可复现**：任何一份结果都能凭结果文件里的环境指纹、版本和配置重跑出来。

### 1.2 范围

| 项 | 阶段 0 | 阶段 1 及以后 |
| --- | --- | --- |
| 基准 | TPC-H 派生 SF1 / SF10（必选），SF100（M8 探索性运行）；ClickBench（`hits`，43 条）；SSB SF10（MVP 文档 §2.1） | 在左列之外：HSAP v1 热缓存点查（单点 get、批量 IN，见 §2.6 / §6.3）；SF100 / SF1000、TPC-DS（阶段 2 自研 CBO 时）、并发吞吐、存算分离冷读 |
| 被测形态 | 单机单进程 `ferrolapd` | 多节点、远端对象存储后端 |
| 存储（按 MVP 文档 §5） | 存储访问库为 object_store 0.13；表格式为 Snapshot → Manifest → Segment（数据文件 v0 = Parquet），表头指针由 MetaStore（redb）CAS 更新；基准使用本地文件系统后端 | S3 等远端后端（阶段 3） |
| 入口 | M4 之前：进程内 `Engine` 内嵌 API（MVP 文档 §7.4）；M5 起：MySQL 协议（9030） | 另加 Arrow Flight SQL（阶段 4） |
| 导入 | Stream Load（8030）、`INSERT ... SELECT * FROM FILES(...)` | Routine Load、服务端攒批写入 |

### 1.3 非目标

- 不产出、也不宣称官方 TPC 结果（见 §8.2）。
- 不做针对基准的特化优化；如出现，结果标 `tuned` 且不计入门槛。
- 阶段 0 不测高并发点查，也不把 §6.3 的 SLO 作为阶段 0 门槛（阶段 0 只预留并契约测试 `point_lookup` 接口，不交付生产行存，见草案 v5 §5.6）。
- 阶段 1 起按 §2.6 测量 HSAP v1 点查，门槛见 §6.3（已确认为阶段 1 的初始门槛，阶段 0 不套用；真实数据到手后复评）。
- 暂不向 ClickBench 官方榜单提交（决策，对外发布前再议）。

## 2. 基准集与跑法

### 2.1 通用流程

```text
fetch（运行时获取，固定版本 / commit / sha256） → generate / decompress → load（计时）
  → 环境准备（重启服务 + drop caches） → 查询（冷 1 次 + 热 N 次）
  → 结果校验 → 指标采集 → 写 result JSON → 上传结果对象存储
```

- 外部材料（ClickBench 仓库、查询文本、数据集、参考结果）一律下载到 `$FERROLAP_BENCH_CACHE`（默认 `~/.cache/ferrolap-bench`），**不在仓库内**，`.gitignore` 排除。
- harness 用同一个客户端进程，经 MySQL 协议向 Ferrolap 发查询，计时为**客户端端到端时间**（从发出 `COM_QUERY` 到收完最后一行）。结果集全部读完，边读边算校验摘要。M4 之前 Ferrolap 只有内嵌 API，这段时期的数字标注 `interface=embedded`，不与 MySQL 协议下的数字混比。
- 每条查询独立计时，记录服务端 query id 以便对照 profile。

### 2.2 TPC-H 派生测试（SF1 / SF10 / SF100）

**数据生成**：只用 **tpchgen-rs**（`tpchgen` / `tpchgen-arrow` 4.0.0，Apache-2.0，MVP 文档 §4.2 已选）。**不使用 TPC 官方工具包。**

| 项 | 规定 |
| --- | --- |
| 版本 | 固定 crate 版本与 `tpcgen-cli` 版本，写入 `benchmarks/versions.toml` |
| 格式 | CSV（`|` 分隔）用作 Stream Load 输入；Parquet 用作 `FILES()`、DataFusion 与独立参考引擎输入；同一 SF 各系统共用同一份文件 |
| 分片 | 按表切成与 vCPU 数相同的文件数 |
| 缓存 | 按 `(generator, version, sf, format)` 缓存，sha256 写入 manifest；CI 不重复生成 |

**查询文本来源（运行时获取，不入库）**：

| 候选来源 | 许可证（已核实） | 形态 | 结论 |
| --- | --- | --- | --- |
| **apache/datafusion `benchmarks/queries/q1.sql`~`q22.sql`** | 仓库 Apache-2.0 | 22 条，参数已代入（例如 Q1 为 `date '1998-09-02'`），方言与 DataFusion 一致 | **主来源（已确认）**：固定 commit 运行时下载（起草时 `main` 为 `3f837ad0db6f0a9e80bdff0864db5b6ad980ce1a`，冻结前再确认） |
| `tpchgen` crate 的 `q_and_a::queries`（4.0.0 发布包中含） | crate 声明 Apache-2.0；源码注释说明 SF1 答案“derived from the TPC-H Tools distribution” | 22 条模板，带 `':1'` 这类占位参数，需自行代入 | **备选（已确认）**：已是依赖，但需自写参数代入逻辑 |

说明：上述来源的查询文本都源自 TPC-H 规范，所以无论选哪个，仓库里都不放文本，对外一律称 “derived from TPC-H”（§8.2）。

**导入**

- Ferrolap 用 **Stream Load**（MVP 文档 §7.2），并发度默认每表 `min(文件数, 8)` 路；另测一次 `FILES()`。
- 计时：从第一个请求发出，到最后一个请求返回 `Success` 且 `SELECT count(*)` 行数校验通过为止。
- 建表 DDL 为**自写**（决策 6，可入库，位于 `benchmarks/tpch/ddl/`）。排序键、分桶列和分桶数按 §3.3 固定。

**查询执行**

| 项 | SF1 | SF10 | SF100（M8 探索性） |
| --- | --- | --- | --- |
| 查询 | Q1~Q22 | 同左 | 同左 |
| 运行次数 | 冷 1 + 热 5 | 冷 1 + 热 5 | 冷 1 + 热 3 |
| 单查询超时 | 300 s | 600 s | 1800 s |
| 整轮超时 | 1 h | 3 h | 12 h |
| 并发 | 1（串行） | 1；另可选 2/4/8 流吞吐测试 | 1 |

- **冷运行**：采用 ClickBench 的“真冷”定义，即每条查询首次运行前**重启服务**并执行 `sync; echo 3 > /proc/sys/vm/drop_caches`，服务就绪后再计时。
- **热运行**：冷运行后连续执行 N 次，取**中位数**，同时保留全部样本。
- **吞吐测试（可选）**：每个流用固定随机种子打乱 Q1~Q22 的顺序（非官方流程），报告总完成时间和 QPS。
- MVP 文档 §7.3 的默认 `query_timeout = "300s"`，在基准配置中按上表覆盖。

**结果校验（不依赖 TPC 官方答案集）**

- **参考结果 = 运行时由引擎算出**：独立参考引擎（与 Ferrolap 内核无关，冻结版本，作为主参考）和 DataFusion CLI 55.2.0（次参考），二者都在同一份 tpchgen Parquet 上执行同一份查询文本。
- 规则：主参考与 DataFusion 一致 → 作为参考结果缓存（不入库）；二者不一致 → 该查询标为 `reference_disputed`，人工裁决，不计入门槛。DataFusion 与 Ferrolap 共享执行内核，不能单独作为参考，否则可能掩盖共同的 bug。
- SF1、SF10、SF100 都按同一方式处理。tpchgen README 声称其输出与参考 dbgen 字节一致，因此 SF1 的参考结果预期与公开的 TPC-H 答案一致，但本方案不以 TPC 答案作为判据。
- 比对规则：
  - 有 `ORDER BY` 的按序比对，排序键并列的组内先排序再比；
  - 结果类型为 DECIMAL 的列仍做精确比对，不得改用 DOUBLE 的相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6 容差。对不是 DECIMAL 除法、也不是 DECIMAL `avg` 的结果列，「精确」指：先把参考值量化到**该结果列的实际 scale**（四舍五入，即 round half-up），再与 Ferrolap 返回的 DECIMAL 字面量要求精确相等；不对 Ferrolap 一侧再量化或四舍五入。缓存仍保留主参考的原始打印，量化发生在比对时，不得把某一固定小数位数冻成新的标准答案。本规则不把「8 位」写成通则（某列实际 scale 为 8 只是该列的事实）。
  - 非 `avg` 的 DECIMAL 除法，包括 Q8 的 `mkt_share`，按 Ferrolap 的 DECIMAL 除法语义比较。DECIMAL 除法在结果列的实际 scale 上向零截断。先把参考的精确值向零截断到**该结果列的实际 scale**，再与 Ferrolap 返回的 DECIMAL 字面量要求精确相等。向零截断指去掉该 scale 之后的数位、符号不变，不是向下取整，也不是四舍五入。不对 Ferrolap 一侧再量化。不得改用 DOUBLE 容差，也不得放宽容差。若该除法结果随后被 CAST 成 DECIMAL，或写入 DECIMAL 列，则以该 CAST 或写入时的四舍五入为准，不再按除法的向零截断比较。
  - DOUBLE 相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6（取宽者）。`avg` 的结果类型若是 FLOAT 或 DOUBLE，按本条 DOUBLE 容差比较。`avg` 的结果类型若是 DECIMAL，先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等；不按四舍五入量化。「按结果列实际 scale 四舍五入量化参考」不套用到 `avg` 类列。
  - 主参考与次参考交叉核对时，若一侧为 FLOAT/DOUBLE、另一侧为 DECIMAL，同样先把浮点一侧量化到该 DECIMAL 列的实际 scale，再精确比较。量化方式与该 DECIMAL 列的比对方式相同：非 `avg` 的 DECIMAL 除法，以及结果为 DECIMAL 的 `avg`，用向零截断；其余 DECIMAL 用四舍五入。不得仅凭浮点容差宣布类型不一致的值相符。若日后某结果列的 scale 大到浮点主参考在该位上可能引入误差，应改用 DECIMAL 主参考或精确有理数，不得自动当成引擎缺陷。两侧都给出精确值或精确有理数时，同样先按该列适用的量化方式量化到该列的实际 scale，再精确比较。
  - DECIMAL 除法向零截断。2026-12-01 所写「本查询（q8）不受影响」，只适用于当时那次比对中向零截断与四舍五入结果相同的规模。scale 0.5 上 Q8 的 `mkt_share` 下一位小数 ≥ 5，向零截断与四舍五入不同，因此 Q8 受该舍入语义影响，按上面的 DECIMAL 除法规则比较，不得放宽容差。原先举例把 q1 `avg_qty` 写成 `Decimal128(19, 6)`；当前 `l_quantity` 为 BIGINT，Q1 的 `avg_qty` 结果类型是 DOUBLE，按 DOUBLE 容差比较。结果为 DECIMAL 的 `avg` 仍不得套用四舍五入量化。
  - 字符串去掉尾部空格（CHAR 语义差异）。
- 结果不一致的查询标为 `wrong_result`，不计入延迟统计，但计入通过率的分母。

### 2.3 SSB（SF10）

**可选工具与许可证（已查实际仓库文件）**

| 工具 / 来源 | 许可证核实结果 | 评价 |
| --- | --- | --- |
| `electrum/ssb-dbgen` | 仓库根目录**没有 LICENSE 文件**，GitHub 未识别许可证；代码从 TPC-H dbgen 派生（含 `TPCH_README`） | 授权不明，且带 TPC 代码渊源，**不推荐** |
| `vadimtk/ssb-dbgen` | 同上：无 LICENSE 文件，TPC dbgen 派生 | 不推荐 |
| `eyalroz/ssb-dbgen` | 无 LICENSE 文件；README 写明基于 TPC-H dbgen | 不推荐 |
| `gregrahn/ssb-kit` | 无 LICENSE 文件 | 不推荐 |
| **从 tpchgen-rs 的 TPC-H 数据转换**（自写转换 SQL / Rust，Apache-2.0） | 自有代码；输入数据来自 Apache-2.0 生成器 | **采用（已确认）** |
| SSB 查询：上游 Apache-2.0 仓库的 **`tools/ssb-tools/ssb-queries/q1.1.sql`~`q4.3.sql`**（另有 `ssb-flat-queries/`） | 文件头为 ASF Apache-2.0 声明，仓库 Apache-2.0 | **采用（已确认）作为 SSB 查询的运行时来源**（固定 commit，起草时 `master` 为 `ee73acc6131e6c6c752eb59e252404590be6ad77`） |

**已确认方案**：数据用“tpchgen-rs → 自写转换”生成，查询运行时从上述仓库的固定 commit 下载；正确性参考以独立参考引擎为主、DataFusion 为次，不一致时人工裁决。

- 转换规则按 SSB 论文（O'Neil 等，*Star Schema Benchmark Rev.3*，2009）：`lineorder` 由 `lineitem ⋈ orders` 反范式化得到；`customer`、`supplier`、`part` 按 SSB 基数规则抽取，并**确定性地**派生 SSB 专有属性（例如 `c_city` = 国家名前 9 个字符 + 0~9、`p_category` = `MFGR#11`~`MFGR#55`、`p_brand1` 每个类别 40 个品牌），保证 Q1.1~Q4.3 的过滤条件有合理的选择率；`dates` 表按日期范围生成。
- 转换脚本自写、入库（Apache-2.0）。转换输出（数据）不入库。
- 局限：数据分布与 ssb-dbgen 不逐字节一致，因此结果**不能与外部公布的 SSB 数字直接比较**（报告模板固定写明，见 §5.3）；但各轮运行用同一份数据，内部比较是公平的。转换规则在 M6 前写好，并用独立参考引擎验证 13 条查询都有非空且选择率合理的结果。
- 跑法与 TPC-H SF10 相同：冷 1 + 热 5，单查询超时 600 s；参考结果用独立参考引擎加 DataFusion 计算。可选跑 SSB flat（宽表）变体。

### 2.4 ClickBench

| 项 | 规定 |
| --- | --- |
| 上游 | ClickBench 官方仓库，**固定 commit**（起草时 `main` 为 `b0b7dd8f11a2a719211cc41d8c7ebbada267df66`，冻结前再确认），运行时 `git clone` 后 checkout 到该 commit |
| 数据 | `hits`，99,997,497 行；用 `hits_compatible/athena_partitioned/hits_{0..99}.parquet`（100 个文件，便于并行导入和抽样）；下载后校验 sha256 |
| DDL | **运行时转换，不入库（已决策）**：胶水脚本在运行时把上游的建表文件转换为 Ferrolap 方言，输出在缓存目录；仓库只保存转换逻辑 |
| 查询 | 运行时读取上游固定 commit 的 `queries.sql`（43 条）。方言差异优先在 Ferrolap 里修；确需改写的，用不含查询文本的通用规则实现 |
| 运行次数 | 每条查询 3 次（与上游一致）：第 1 次真冷，第 2、3 次为热，对外口径取二者较小值；内部回归另跑“热 10 次取中位数” |
| 超时 | 单查询 600 s；失败或超时按上游罚分规则计入汇总 |
| 并发 | 主测试串行；上游驱动的并发 QPS 补充测试在阶段 0 可选 |
| 校验 | 以 ClickBench 上游参考结果和独立参考引擎在同一 Parquet 上的结果为参考，规则同 §2.2；`LIMIT` 且无全序的查询只比对行数和可判定部分 |
| 输出 | 本项目的 JSON；另产出上游格式（`Load time:`、`Data size:`、43 行 `[t1, t2, t3],`），只供内部使用（暂不提交榜单） |

### 2.5 PR 冒烟子集（供 §7 使用）

| 子集 | 内容 | 目标耗时 |
| --- | --- | --- |
| `tpch-smoke` | SF1，Q1、Q3、Q5、Q6、Q9、Q13、Q18、Q21，热 5 次 | ≤ 6 min（数据走缓存） |
| `clickbench-smoke` | `hits_0..9.parquet`（约 10% 数据），约 12 条代表性查询，热 5 次 | ≤ 6 min |
| `load-smoke` | SF1 `lineitem` Stream Load 一次 | ≤ 2 min |

抽样清单只记录**查询编号**（如 `clickbench#Q3`），不复制查询文本。

### 2.6 阶段 1 HSAP v1 点查（已确认的初始门槛，阶段 0 不套用）

本节只描述**怎么测**。门槛数字见 §6.3（**阶段 1 HSAP v1 的初始门槛，已确认；阶段 0 不套用；真实数据到手后复评**）。阶段 0 不跑本节。硬门槛按「单计算节点 + 对象存储」测量，不强制三节点；三节点数字只作成长期探索，不挡阶段 1 验收。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。**现在仍然不开机器，也不跑会产生费用的基准。**

#### 2.6.1 定义

| 术语 | 本方案中的含义 |
| --- | --- |
| **单点 get** | 对 Unique / PRIMARY KEY 表，覆盖**全部主键列**的等值查找，返回至多一行。对外 SQL 形态为 `SELECT <投影> FROM t WHERE pk = ?`（复合主键则为全部主键列的 `AND` 等值）。查询必须走出 PointLookup 计划（草案 v5 §5.6：算子执行时短路调用 `TableHandle::point_lookup`，不得走 scan + filter，也不得从协议层绕过规划器）。验收时 `EXPLAIN` 必须能看出 PointLookup（或等价短路算子），不能是 TableScan。存储接口是 `PointLookup::lookup(keys, snapshot, projection)`（存储设计，形状自 r3.8 起，现行稿 r3.15：`docs/design/storage-layer.md`），单点即 `keys` 中只有一行。 |
| **批量 IN** | 同一接口一次传入多个主键：SQL 为 `SELECT <投影> FROM t WHERE pk IN (?, …)`。草案 v5 明确把“单点等值和批量 IN”都放在 HSAP v1。本方案的门槛测 **IN 100** 与 **IN 1000**（键数固定，无重复键）。 |
| **热缓存** | **服务不重启**；行存自带的 serving 缓存（行缓存和/或块缓存，草案 v5：不把阶段 3 的通用 foyer 块缓存整体提前）已对工作集完成暖机；测量窗口内本地缓存命中率 ≥ 99%，**不走远端对象存储 GET**。对象存储仍是事实来源，但热路径只读本地缓存。 |
| **不是热缓存的情况** | ① 结果缓存 / SQL cache / query cache 命中（必须关闭，测的是引擎内 PointLookup 路径，不是结果缓存）；② 冷启动或刚 `drop_caches` 后、serving 缓存未暖机；③ 工作集未命中、需要远端 GET。后两种可另跑，只作探索性参考（§6.3.4），**不是 v1 硬门槛**。 |

默认投影为 `SELECT *`（窄行主键表，见下）。点查走 MySQL 协议的 **Prepared Statement**（草案 v5 已有 `execute_prepared`）。计时仍是客户端端到端（从发出执行到收完最后一行），本机回环。

#### 2.6.2 数据、键与行宽

- **表**：自写 DDL（可入库），`PRIMARY KEY`，阶段 1 默认 `orientation=row`（草案 v5）。排序 / 分桶键与主键一致。
- **主口径（门槛用）**：**窄行**。建议用 TPC-H `orders` 列集（`o_orderkey` 为 BIGINT 主键，约 9 个非键列，行宽通常小于 256 B）。数据由 tpchgen-rs 生成后转换，或自写确定性生成器；**不使用 TPC 官方工具包**。查询文本是自写的参数化语句，可以入库。
- **表规模**：门槛表为 **1,000 万行**（在 32 GiB 机器上可以把工作集放进 serving 缓存）。**1 亿行**作为加测，只记录，不作为 v1 硬门槛（32 GiB 未必能缓存全表）。
- **工作集**：从已有主键中固定随机种子抽 **100 万**个不同键；测量请求的 ≥ 99% 落在工作集内（均匀或 Zipf，两种都跑，门槛以均匀为准）。
- **加测（只记录）**：**宽行**（约 1 KB / 行，接近常见 YCSB 行宽），只记录，不单独设更严或更松的硬门槛，除非复评时另定。

#### 2.6.3 测量方法

```text
load → 关闭结果缓存 / query cache
  → 不重启服务，用工作集键预热 serving 缓存（直到命中率稳定 ≥ 99%）
  → 正式测量（至少 2 分钟，且至少 10 万次成功请求）
  → 校验正确性 → 写 result JSON（含缓存命中率、远端 GET 次数、EXPLAIN 摘要）
```

| 项 | 规定 |
| --- | --- |
| 预热 | 服务保持运行；禁止在预热后、测量前 `drop_caches` 或重启。预热请求不计入百分位。 |
| 并发（门槛点） | **32 个客户端**（标准机 16 vCPU，约 2 个客户端 / vCPU）。另记录 16 与 64。不把 500 路饱和当作 v1 硬门槛。 |
| 百分位 | 报告 p50 / p95 / p99 / p999；门槛看 p50、p99，p999 为辅助硬门槛。样本为全部成功请求的端到端延迟。 |
| QPS | 在 32 路并发且满足 p99 的前提下记录持续吞吐；v1 只作软目标，见 §6.3。 |
| 超时 | 热路径单次请求超时 **100 ms**；超时计入失败，不进入延迟百分位。 |
| 正确性 | 已存在的键必须返回与当前语句快照一致的一行；不存在的键返回空（`found` 为假），不算错误。结果错误标 `wrong_result`，不计入延迟，计入错误率分母。 |
| 错误率 | `(error + timeout + wrong_result) / 发出请求数`。 |
| 缓存与 IO | 记录 serving 缓存命中率、测量窗口内的远端对象存储 GET 次数（热路径目标为 0）和本机读字节。命中率 < 99% 或出现远端 GET 的轮次不得作为热路径门槛判定。 |
| 隔离 | 点查 SLO 在**没有**大型分析查询抢占的条件下测量。查询引擎草案 QE-6 的混合负载（后台大查询时点查 p99 增幅 < 2 倍）另行验收，不并入本 SLO。 |

---

## 3. 参照系统与公平性

### 3.1 参照系统与版本锁定（已决策）

| 系统 | 角色 | 版本 |
| --- | --- | --- |
| DataFusion CLI | 同内核参照（衡量存储、协议、会话层的额外开销）+ 次参考结果 | 冻结在 55.2.0，依赖为 55.3.0 |
| 独立参考引擎 | 主参考结果引擎 | 冻结时锁定 |

- 参照系统版本在里程碑验收期间冻结。升级是显式变更：重新跑基线，并在结果库中开新的基线序列。
- **参照系统的性能数据只放在里程碑报告附录，仅内部使用**，不作为门槛，也不对外发布。
- 版本、下载 URL、sha256 集中放在 `benchmarks/versions.toml`。

### 3.2 部署口径

| 项 | Ferrolap |
| --- | --- |
| 安装 | `cargo build --profile bench`（`release` + `lto="thin"` + `codegen-units=1`；`target-cpu=x86-64-v3`） |
| 进程 | 单进程 `ferrolapd` |
| 存储 | 本地后端，`storage root = <data_dir>/storage`（Snapshot / Manifest / Segment），MetaStore 为 `<data_dir>/meta/ferrolap.redb`（MVP 文档 §5.6） |
| 内存上限 | `query.memory_limit = "70%"`（MVP 文档 §7.3 默认值） |
| 并行度 | `cpu_threads` = vCPU 数 |
| 结果缓存 | 无 |
| 数据盘 | 固定一块盘、同一文件系统 |

### 3.3 公平性原则

1. **同硬件**：同一台机器、同一块盘；不同轮次之间确认没有残留进程，并 drop caches。
2. **同数据**：用同一份生成或下载的文件；排序键、分桶列和分桶数（默认 = vCPU 数）固定；类型映射表随结果一起发布。
3. **同接口**：全部经 MySQL 协议、同一个 harness 客户端、本机回环，结果集全部拉取。
4. **两种配置分开报告**：
   - **默认配置（default）**：推荐部署，加上 §3.2 的统一项；不加 hint，不手工收集统计信息。**门槛以 default 为准。**
   - **调优配置（tuned）**：只能用公开配置项（例如调分桶、开关特定优化）。所有调优项逐条写入结果 JSON。
5. **不针对基准特化**：不允许按查询文本匹配的规则或 hint。
6. **失败透明**：报错、超时、结果错误都如实记录，汇总表单列通过率。
7. **统计信息要写明**：阶段 0 的 Ferrolap 没有 CBO 统计，报告中注明。
8. **存储口径**：Ferrolap 的 Snapshot 保留期默认 24 h（`snapshot_retention`，MVP 文档 §5.4/§7.3）。测存储大小前要让孤儿文件 GC 完成，并分开报告“当前快照可达的数据量”和“目录总量”（§5.1）。

## 4. 硬件与环境口径

> **机器和费用 M4 前申请，现在不采购。** 下列规格是口径建议，不是下单清单。环境需求（§11.2）已交运维与发布工程师，由其**在 M4 前出方案报项目经理**；涉及花钱的项**报 Wei 审批**。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。**现在仍然不开机器，也不跑会产生费用的基准。** 最终机型、OS 镜像、runner 部署方式和结果存储方案以运维方案和 Wei 提供的机器为准。

### 4.1 推荐机型

| 用途 | 推荐（AWS 示例） | 规格 | 说明 |
| --- | --- | --- | --- |
| **标准测试机（ClickBench 惯例）** | `c6a.4xlarge` + 500 GB `gp2` | 16 vCPU（AMD EPYC 第 3 代）/ 32 GiB | 与 ClickBench 公开结果同机型；用于 SF1 / SF10 / SSB / ClickBench 的里程碑验收 |
| 大规模单机 | `m6a.8xlarge` + 1 TB `gp3`（固定 IOPS 与吞吐） | 32 vCPU / 128 GiB | SF100 探索性运行 |
| 回归专用固定机 | 裸金属或长期独占的同一台云主机（Dedicated Host），形态由运维定 | 建议 16 核 32 线程 / 64~128 GiB / 本地 NVMe ×2 | PR 冒烟、nightly；**始终是同一台物理机** |
| 阶段 1 多节点 | 3 × `c6a.4xlarge` + 1 × `c6a.2xlarge`（客户端），同可用区 placement group | — | 阶段 1 再申请（既有项，不是本轮新增） |
| 国内云等价配置 | AMD 计算型 16 vCPU / 32 GiB + 500 GB 云盘 | — | 规格族以下单时为准；结果不与 AWS 混比 |

### 4.2 系统设置

- OS：Ubuntu 24.04 LTS；内核版本记录到 patch 级；ext4，挂载参数 `noatime`。
- CPU：可控时 governor 设为 `performance`，关闭深度 C-state；记录 SMT/Turbo 状态。
- 内存：THP 统一为 `madvise`；不开 swap，`vm.swappiness=1`；记录 NUMA 拓扑。
- 磁盘：NVMe 调度器设为 `none`；记录预读、盘型号；机器入网时跑一次 `fio` 基线并存档。
- 允许 harness 执行 `drop_caches` 和重启被测服务（需要受限的 sudo 权限）。
- 被测服务放在独立的 cgroup v2，并绑定固定核集合；CI agent 进程不与被测服务共用这些核。

### 4.3 环境指纹

每次运行采集以下内容写入结果 JSON 的 `environment` 字段，并对稳定部分计算 `fingerprint`（sha256）：

| 类别 | 内容 |
| --- | --- |
| 硬件 | 云厂商 / 机型 / 实例 ID 或主机名、`lscpu`（型号、核数、频率、缓存、avx2/avx512）、microcode、内存与 NUMA、盘型号与类型、`fio` 基线 ID |
| 系统 | OS、内核、glibc、文件系统与挂载参数、I/O 调度器、THP、governor、swappiness、ulimit |
| Ferrolap | git commit、是否 dirty、`rustc -Vv`、cargo profile、`RUSTFLAGS`、分配器、`Cargo.lock` sha256、配置 sha256、存储后端（local / memory / s3） |
| 外部材料 | ClickBench commit、TPC-H / SSB 查询来源 commit、tpchgen 版本、数据集 sha256 |

**指纹不同的结果不进入同一条基线序列。**

## 5. 指标与结果格式

### 5.1 指标定义

| 指标 | 定义 | 采集方式 |
| --- | --- | --- |
| 冷延迟 | 每条查询真冷运行一次的端到端时间 | harness（单调时钟） |
| 热延迟 | 热运行样本的中位数（ClickBench 对外口径为第 2、3 次中较小者） | 同上，保留全部样本 |
| 几何平均 | `exp(mean(ln(t_i + 0.01 s)))`，含 10 ms 平移（与 ClickBench 一致）；冷、热分别计算 | 汇总脚本 |
| **相对比例 R** | `R = GM(Ferrolap) / GM(DataFusion CLI)`，GM 为上式的几何平均；不使用逐查询最优口径；只在两边都通过的查询集合上计算，未通过的查询单列 | 汇总脚本 |
| 总时间 | 全部查询热延迟之和（冷另计） | 汇总脚本 |
| 通过率 | 结果正确的查询数 / 查询总数 | 校验模块 |
| 导入时间与速度 | 墙钟时间；行/秒、MB/s（按输入文件字节数） | harness |
| 存储大小 | GC 完成后 `<data_dir>/storage` 的总字节数，拆分为 Segment（Parquet 数据文件）、Manifest、Snapshot 三部分，加上 `meta/ferrolap.redb`；另报“当前快照可达字节数”。压缩比 = 原始 CSV 字节 / 存储字节 | `du -sb` |
| 内存峰值 | 被测服务进程的峰值 RSS，含整轮和每查询 | cgroup v2 `memory.peak`（每查询前 reset）；辅以 VmHWM |
| CPU 利用 | 每查询的 CPU 时间 / (墙钟 × vCPU)，平均值与 p95 | cgroup `cpu.stat` 差值，100 ms 采样 |
| I/O | 每查询读字节数 | cgroup `io.stat` |
| 稳定性 | 热样本变异系数 CV | 汇总脚本 |
| 点查延迟百分位（阶段 1） | 热缓存下单点 get / 批量 IN 的 p50、p95、p99、p999（客户端端到端） | harness；样本为成功请求，超时与错误单独计数 |
| 点查 QPS / 错误率 | 规定并发下的持续吞吐；`(error + timeout + wrong_result) / 请求数` | harness |
| 点查缓存命中 | serving 缓存命中率；测量窗口远端对象存储 GET 次数 | 服务端指标 + 存储后端计数 |

### 5.2 结果 JSON schema（示例格式）

每次运行一个文件，`run_id = <date>-<benchmark>-<system>-<short_sha>-<fingerprint 前 8 位>`。

```json
{
  "schema_version": "1.1",
  "run_id": "2026-11-20-tpch-sf10-ferrolap-abc1234-1f2e3d4c",
  "benchmark": {
    "name": "tpch",
    "scale_factor": 10,
    "variant": "derived-from-tpc-h",
    "query_set": "q1-q22",
    "query_source": { "repo": "apache/datafusion", "path": "benchmarks/queries", "commit": "<sha>" },
    "generator": { "name": "tpchgen-rs", "version": "4.0.0" },
    "reference": { "primary": "<主参考引擎> <版本>", "secondary": "datafusion-cli 55.2.0" },
    "dataset_sha256": "<...>"
  },
  "system": {
    "name": "ferrolap",
    "version": "0.1.0-dev",
    "git_commit": "<40 位 sha>",
    "interface": "mysql",
    "storage_backend": "local",
    "config_mode": "default",
    "config_sha256": "<...>",
    "tuning": []
  },
  "environment": {
    "fingerprint": "<sha256>",
    "machine": { "provider": "aws", "instance_type": "c6a.4xlarge", "vcpu": 16, "memory_gib": 32,
                 "disk": { "type": "gp2", "size_gb": 500 } },
    "os": { "distro": "Ubuntu 24.04", "kernel": "<uname -r>", "thp": "madvise" },
    "build": { "rustc": "<rustc -V>", "profile": "bench", "rustflags": "-C target-cpu=x86-64-v3" }
  },
  "settings": { "cold_runs": 1, "hot_runs": 5, "query_timeout_s": 600, "concurrency": 1,
                "cold_mode": "true_cold_restart" },
  "load": {
    "method": "stream_load",
    "wall_time_s": null, "rows": null, "input_bytes": null,
    "rows_per_s": null, "mb_per_s": null,
    "storage": { "total_bytes": null, "segment_bytes": null, "manifest_bytes": null,
                 "snapshot_bytes": null, "metastore_bytes": null, "reachable_bytes": null },
    "compression_ratio": null, "peak_rss_bytes": null
  },
  "queries": [
    {
      "id": "q1",
      "status": "ok",
      "result_check": { "method": "reference_engines", "passed": true, "rows": null, "digest": "<sha256>" },
      "cold_s": null,
      "hot_s": [null, null, null, null, null],
      "hot_median_s": null,
      "peak_rss_bytes": null,
      "cpu_util_avg": null,
      "read_bytes": null,
      "server_query_id": "<...>"
    }
  ],
  "summary": {
    "pass_rate": null,
    "cold_geomean_s": null, "hot_geomean_s": null,
    "cold_total_s": null, "hot_total_s": null,
    "max_peak_rss_bytes": null
  },
  "started_at": "2026-11-20T02:00:00+08:00",
  "finished_at": null,
  "notes": "示例格式；null 处由运行时填写"
}
```

- `status` 取值：`ok` / `wrong_result` / `reference_disputed` / `timeout` / `error` / `skipped`。
- 结果文件只含查询编号，不含查询文本或数据。
- 汇总文件 `summary-<date>-<benchmark>.json` 引用若干 `run_id`，并给出 R。

### 5.3 汇总表（示例格式，数值均为占位符）

**TPC-H SF10（derived from TPC-H，非官方结果）· c6a.4xlarge · default · 热延迟中位数（秒）**

| 查询 | Ferrolap `<sha>` | DataFusion CLI 55.2.0 | Ferrolap/DataFusion | 正确 |
| --- | --- | --- | --- | --- |
| Q1 | `<t>` | `<t>` | `<r>` | ✅/❌ |
| … | … | … | … | … |
| Q22 | `<t>` | `<t>` | `<r>` | ✅/❌ |
| **几何平均（热）** | `<t>` | `<t>` | **R `<r>`** | — |
| **几何平均（冷）** | `<t>` | `<t>` | `<r>` | — |
| **总时间（热）** | `<t>` | `<t>` | — | — |
| **通过率** | `<n>/22` | `<n>/22` | — | — |

**导入与存储（示例格式）**

| 系统 | 导入方式 | 导入时间 (s) | 行/秒 | MB/s | 存储总量 (GiB) | 其中 Segment / Manifest+Snapshot / MetaStore | 压缩比 | 导入峰值 RSS (GiB) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Ferrolap | Stream Load | `<v>` | `<v>` | `<v>` | `<v>` | `<v>` / `<v>` / `<v>` | `<v>` | `<v>` |
| Ferrolap | FILES() | `<v>` | `<v>` | `<v>` | `<v>` | `<v>` / `<v>` / `<v>` | `<v>` | `<v>` |

**SSB 报告模板固定注记**：“SSB 数据由 tpchgen-rs 生成的 TPC-H 派生数据经自写脚本转换，查询取自上游 Apache-2.0 仓库的固定 commit；数据分布与 ssb-dbgen 不同，**本结果不可与外部公布的 SSB 数字直接对比**。正确性参考：独立参考引擎（主）、DataFusion（次），不一致项人工裁决。”

附录（仅内部）：参照系统同口径数据。报告页脚固定附环境指纹、版本、配置模式、外部材料 commit 和 §8.2 的免责声明。

## 6. 里程碑基准门槛

依据 MVP 文档 §9 的 M0~M9 与验收标准。标“（MVP 文档）”的是该文档已写明的验收项；其余数值均为**初始值，M4 复评**（M4 拿到真实数据后由项目经理复评，可上调或下调）。

`R` 按 §5.1 定义，在 default 配置、标准测试机上计算。例如 `R ≤ 1.3` 表示 Ferrolap 的几何平均不超过 DataFusion CLI 的 1.3 倍。

### 6.1 阶段 0（单机 MVP）

| 里程碑 | 正确性门槛 | 性能门槛（初始值，M4 复评） | 入口 | 备注 |
| --- | --- | --- | --- | --- |
| M0 工程骨架 | — | — | — | harness 与结果存储可同步搭建 |
| M1 核心抽象 | — | — | — | — |
| M2 SQL 与查询（内存） | TPC-H 派生 22 条（SF0.01）通过（MVP 文档） | 仅记录；SF0.01 下单条 < 1 s（防明显病态计划） | embedded | 查询文本运行时获取，临时 `.slt` 不入库（§9） |
| M3 MetaStore 持久化 | — | 仅记录：并发 CAS 提交吞吐 | embedded | — |
| M4 列存表格式 v0 + 存储后端 | TPC-H 派生 SF1 正确（MVP 文档）→ 22/22 | ① SF1 热几何平均 ≤ 1.3 × DataFusion CLI 读同一份 Parquet；② 建立首个 nightly 基线；③ **PR 冒烟从此开始阻塞合入**；④ **复评本表全部门槛** | embedded | 本地后端为准；MinIO（S3 语义）后端只记录 |
| M5 MySQL 协议 v1 | 经 MySQL 协议 SF1 22/22 | ① 协议开销：MySQL 与 embedded 的热几何平均差 ≤ 10%（大结果集查询单列）；② 1000 个空闲连接时内存 < 200 MB（MVP 文档） | mysql | 此后全部走 MySQL 协议 |
| M6 导入 | 可导入 TPC-H 派生 SF10（MVP 文档），行数 100% 一致 | ① 记录 Stream Load 导入速度与存储总量，建立基线；② 10 GB CSV 导入时 RSS 不随文件大小线性增长（MVP 文档），峰值 ≤ 4 GiB；SSB 转换脚本就绪 | mysql/http | — |
| M7 兼容性补齐 | 无新增 | 相对 M6 基线，SF1 热几何平均回退 ≤ 5% | mysql | — |
| M8 基准与发布 | TPC-H 派生 SF10、SSB SF10、ClickBench 43 条全部正确并产出基线（MVP 文档） | ① 相对性能门槛在 M4 复评时另定；② 性能回归任务连续 7 天稳定（MVP 文档），A/A 测试下 CV ≤ 5% | mysql | **SF100 探索性运行一次**：通过率 ≥ 20/22，数字仅记录 |
| M9（可选）Iceberg 只读 | 若启用：SF1 Iceberg 表 22/22 | 仅记录 | mysql | 已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md` |

### 6.2 阶段 1~4（方向性，初始值，M4 复评）

| 阶段 | 新增基准 | 门槛 |
| --- | --- | --- |
| 阶段 1 分布式 MPP | TPC-H 派生 SF100 三节点；1→3 节点扩展性；4/8 流吞吐；**HSAP v1 热缓存点查（§2.6）** | 分析型：22/22 正确；1→3 节点加速比 ≥ 2.2。**点查 SLO 见 §6.3（已确认的初始门槛；硬门槛按单计算节点 + 对象存储；三节点点查只作成长期探索，不挡阶段 1 验收）；阶段 0 不套用，也不因此增加资源申请** |
| 阶段 2 实时更新与自研存储 | TPC-DS 派生 SF100；Primary Key 表混合负载 | TPC-DS 通过率 ≥ 95%；Segment v1 存储 ≤ 0.8 × v0 |
| 阶段 3 存算分离 | S3 后端冷读（无缓存 / 有缓存） | 有缓存热读相对本地后端 ≤ 1.2 倍；冷读 ≤ 1.5 倍 |
| 阶段 4 MV 与湖仓 | MV 改写命中率、刷新延迟 | 另行制定 |

### 6.3 阶段 1 HSAP v1 点查 SLO（已确认为初始门槛，阶段 0 不套用；真实数据到手后复评）

> **阶段 1 HSAP v1 的初始门槛，已由项目经理确认；阶段 0 不套用；真实数据到手后复评。** 对象存储优先不变。硬门槛按「单计算节点 + 对象存储」测量，不强制三节点；三节点数字只作成长期探索，不挡阶段 1 验收。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。**现在仍然不开机器，也不跑会产生费用的基准。**

#### 6.3.1 文档里的 HSAP v1 是什么（读到的，以及还缺什么）

| 来源 | 状态 | 读到的要点 |
| --- | --- | --- |
| `main` `4a2d2bb`（设计文档；HEAD `ef07012` 未改这些文件）的架构文档与 MVP v2 | 已入库 | 决策 2：行存点查只作**可选**能力，不进 MVP，接口预留；路线图把可选 HSAP 行存放在阶段 3 或更晚。`TableHandle::point_lookup` 预留，MVP 恒为 `None`。阶段 0 不测高并发点查。 |
| 草案 v5 `docs/design/phase1-standalone-mvp.md` | 现行总体方案 | 项目经理 2026-11-13 拍板：HSAP 改为正式交付。阶段 0 只做可测试接口与主键元数据，不交付生产行存。**阶段 1 交付 HSAP v1**：`ferrolap-storage-row`；Unique / PRIMARY KEY；单点等值与**批量 IN** 的 `point_lookup`；查询侧 PointLookup 计划；按 PK 的 UPSERT / DELETE（只读点查不算完整 v1）；行存事实来源是对象存储上的不可变文件 + 同一套 Snapshot / TableHead / `Committer`，计算节点本地只有 serving 缓存，禁止把本地 LSM / RocksDB 当事实来源；“热缓存下单点 get 按在线服务的毫秒级要求，**具体 SLO 由性能基准工程师确定**”。阶段 2 才是行列混存（HSAP v2）。 |
| 存储设计 r3.15（`docs/design/storage-layer.md`；点查形状自 r3.8 起） | 与草案 v5 一并作为现阶段依据 | `PointLookup::lookup(keys, snapshot, projection) -> (RecordBatch, found mask)` 已给出形状，天然覆盖批量键。 |
| 查询引擎设计（`docs/design/query-engine.md`） | 配套 | 阶段 1 把 PointLookup 语句分到 `point_query` 调度组；QE-6 混合负载要求后台大查询时点查 p99 增幅 < 2 倍（对照为无调度组）。这是引擎公平性目标，不是本 SLO。 |
| PRD（`docs/prd/prd.md`） | 产品需求 | HSAP 排期以草案 v5 / 存储设计 r3.15 为准。 |

**仍待设计补全、但不影响本条已确认门槛本身的内容**：serving 缓存的具体层次（只行缓存、只块缓存，还是二者都有）与失效规则；暖机 API / 命中率指标是否在阶段 1 提供；Prepared Statement 在阶段 1 是否为点查必达（本门槛的测量路径按启用 Prepared Statement 计）；IN 批量按一次 `lookup(keys)` 计时（接口形状支持前者）。部署形态已确认，见 §6.3.2。

状态更新（2026-12-26）：上述内容相关的实现已在 main 上合入：行存 serving 缓存，由 #220 合入；行存缓存指标接入 `/metrics`，由 #244 合入；HSAP v1 热缓存点查基准与回归套件，由 #253 合入。三者当前状态均为「main 上已合入，尚未发布」。设计文档本身仍待补全。
状态更新（2026-12-26）：Prepared Statement 计时与 IN 批量计时：#253 的存储层回归 `crates/ferrolap-storage-row/tests/s1f5_point_lookup_hot_cache_slo.rs` 直接调用 `PointLookup::lookup`，对单点、IN 100 与 IN 1000 请求逐次计时，IN 批量按一次 `lookup(keys)` 计时已实现，「main 上已合入，尚未发布」。Prepared Statement 计时未实现：#253 的 SQL 端到端回归 `crates/ferrolap-session/tests/s1f5_hsap_point_lookup_e2e.rs` 经 `execute_sql` 执行文本 SQL，main 上没有经 Prepared Statement 测量点查延迟的基准，「规划中」。

#### 6.3.2 适用条件（门槛必须同时满足）

- **部署形态（已确认）**：硬门槛按「**单计算节点 + 对象存储**」测量，不强制三节点。三节点点查数字只作成长期探索，**不挡阶段 1 验收**。
- **机型**：与 §4.1 标准测试机口径对齐，即 `c6a.4xlarge`（16 vCPU / 32 GiB）或最便宜的等效方案。等 Wei 提供机器后再落地；现在不开机器，也不跑会产生费用的基准。
- **存储**：对象存储为事实来源（MinIO 或真实 S3 语义后端均可，结果中注明）；本地只有 serving 缓存。
- **并发**：32 客户端，本机回环，MySQL 协议 + Prepared Statement。
- **数据**：1,000 万行窄行 PK 表，工作集 100 万键，请求 ≥ 99% 落在工作集。
- **缓存**：服务不重启，暖机后测量；serving 缓存命中率 ≥ 99%；窗口内远端 GET = 0；**关闭结果缓存**。
- **正确性**：通过率 100%（工作集内键）。错误率（含超时、结果错误）≤ 0.01%。热路径超时 100 ms。

#### 6.3.3 已确认的初始门槛

| 负载 | p50 | p99（毫秒级硬要求） | p999 | 说明 |
| --- | --- | --- | --- | --- |
| **热缓存单点 get** `WHERE pk = ?` | **≤ 2 ms** | **≤ 10 ms** | **≤ 30 ms** | 阶段 1 的主门槛 |
| **热缓存批量 IN 100** | ≤ 8 ms | **≤ 40 ms** | ≤ 80 ms | HSAP v1 范围内，作为 v1 门槛 |
| **热缓存批量 IN 1000** | ≤ 30 ms | **≤ 150 ms** | ≤ 300 ms | HSAP v1 范围内，作为 v1 门槛；单次返回约千行，含协议传输 |

软目标（记录，v1 不单独因未达到而否决，但需在报告中写明）：32 路并发且 p99 达标时，单点 get 持续 QPS ≥ 10,000（按 32 / 2 ms 量级的 Little 定律，这是 p50 达标时的自然吞吐，不是另外加码）。

#### 6.3.4 冷缓存 / 缓存未命中（探索性，不是 v1 硬门槛）

对象存储优先下，未命中路径必须做远端 GET，延迟随后端和地域变化，不能与热路径混报。

| 负载 | 探索性参考（p99） | 条件 |
| --- | --- | --- |
| 单点 get，serving 缓存未命中 | 记录；参考 ≤ 100 ms | 重启或故意绕过缓存；允许远端 GET；结果中必须带对象存储类型与 GET 时延分布 |
| IN 100，缓存未命中 | 记录；参考 ≤ 300 ms | 同上 |

这两档只用于发现病态（例如每次点查都全表扫描、或没有文件级裁剪导致上百次 GET），不作为阶段 1 发布门禁。

#### 6.3.5 数字如何推导，为什么取这一档

门槛按草案 v5 的定性要求（在线服务可用的**毫秒级**）和标准机条件推导。凡是冷缓存、分析查询、结果缓存命中或原始 KV（绕过 SQL）的数字，都不用来支撑本 SLO。

**为什么单点取 p99 ≤ 10 ms、p50 ≤ 2 ms，而不是 5 ms 或 20 ms：**

- 草案 v5 的定性要求是“在线服务可用的**毫秒级**”。p99 到 20 ms 就偏向“几十毫秒”，作为 HSAP v1 主门槛偏松。
- p99 ≤ 5 ms 对第一代实现过紧：事实来源在对象存储、标准机内存只有 32 GiB，且缺少同口径的实测依据。
- 10 ms 仍明确是毫秒级，并为第一代实现、对象存储事实来源和 32 GiB 内存留出余量。p50 ≤ 2 ms 在 32 路、缓存命中的条件下作为中位数是可追求的，但并不宣称亚毫秒。
- p999 ≤ 30 ms、错误率 ≤ 0.01%、超时 100 ms，用来卡住长尾和稳定性，避免只卷 p50。

**为什么 IN 100 / IN 1000 取 40 ms / 150 ms（p99）：**

- 若 IN 100 只是按单点线性放大就过松。批量路径应按一次 `lookup(keys)` 摊薄每键开销，同时仍要传输最多 100 或 1000 行。
- 因此 IN 100 取 **4 × 单点 p99 = 40 ms**（p50 取 4 × 2 ms = 8 ms）：比“100 次单点串行”紧得多，又比“每键成本不变”宽松，给协议序列化留余地。
- IN 1000 取 **15 × 单点 p99 = 150 ms**：行数 ×10 但按亚线性增长（索引与 RPC 摊薄，传输占更大比例）。没有公开 IN 1000 数字，这一档把握更低，复评时优先调整。

#### 6.3.6 与阶段 0、资源申请的关系

- 这些 SLO 是**阶段 1 HSAP v1 的初始门槛**，**阶段 0 / M0–M9 不套用**；真实数据到手后复评。
- 硬门槛按「单计算节点 + 对象存储」测量；三节点点查只作成长期探索，不挡阶段 1 验收。
- **不因此增加资源申请，现在仍然不开机器，也不跑会产生费用的基准。** 机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。

## 7. CI 回归检测

### 7.1 任务分层

| 任务 | 触发 | 内容 | 机器 | 是否阻塞合入 |
| --- | --- | --- | --- | --- |
| `bench-smoke` | PR 改动 `crates/`、`Cargo.lock`、`benchmarks/`；或维护者打 `run-bench` 标签 | §2.5 冒烟子集；base 与 head 在同一台机器、同一个 job 内交替运行（ABAB，各 5 次） | 回归专用固定机 | **M4 起阻塞**（M4 前只告警） |
| `bench-nightly` | 每天 02:00（UTC+8） | TPC-H 派生 SF1 + SF10 全量、ClickBench 全量、导入测试；热 10 次 | 回归专用固定机 | 回归时自动开 GitHub Issue |
| `bench-weekly` | 每周六 | 参照系统基线重跑；SSB SF10 | 固定机 + 按需云主机 | — |
| `bench-release` | 里程碑、发版前手动触发 | 标准测试机上全量 default + tuned；M8 加 SF100 探索性运行 | 按需云主机 | 门槛验收 |
| `bench-bisect` | nightly 判定回归后自动触发 | 在提交区间内二分，只跑回归的查询 | 固定机 | — |

MVP 文档 §8.1 的节奏是“每日 SF1；每周和发版前 SF10、ClickBench”。本方案建议在固定机到位后把 SF10 和 ClickBench 提到 nightly，到位前沿用 MVP 文档的节奏。

### 7.2 固定机器 vs 云 runner

- **GitHub 托管 runner 不用于性能判定**（宿主共享、CPU 不固定），只跑 SF0.01 的正确性冒烟。
- **云主机**适合里程碑的一次性测量：同一份报告里的所有结果必须在同一个实例上测完；不用于跨天比较。
- **回归专用固定机**：长期使用同一台物理机，按 §4.2 设置，被测进程绑核；每次任务前检查机器空闲。
- 仓库目前是私有仓库；如将来公开，`bench-smoke` 只能由维护者打标签触发，禁止 fork 来的 PR 在自托管机器上自动运行。

### 7.3 统计方法与阈值（已决策：10% / 15% / 5%）

1. **噪声标定（A/A 测试）**：固定机入网、或环境指纹变化后，用同一 commit 连跑 20 轮，得到每条查询的 CV；CV > 5% 的查询先排查原因，再纳入门禁。
2. **样本**：PR 每条查询热运行 5 次（ABAB 交替），nightly 10 次，取中位数。
3. **单查询判定**，以下三条同时满足才判回归：
   - 中位数变慢 **> 10% 告警，> 15% 失败**；
   - Mann-Whitney U 检验 p < 0.01（或 bootstrap 中位数比值的 99% 置信区间下限 > 1.0）；
   - 绝对变化 > 5 ms。
4. **整体判定**：热几何平均（含 10 ms 平移）变慢 **> 5% 失败**，> 3% 告警。
5. 变快 > 10% 的查询标绿，并提示是否需要更新基线。
6. 峰值 RSS 增加 > 10%、存储总量增加 > 5% 时告警。

### 7.4 结果存储、告警与看板（已决策）

- **结果库先放对象存储**（S3 兼容桶，具体产品、桶名、生命周期策略和访问凭据由运维定），只追加写入 §5.2 的 JSON，路径按 `benchmark/system/fingerprint/date/` 组织。结果只含查询编号和数值。
- **告警先用 GitHub Issue**：nightly 回归时自动开 issue（标签 `perf-regression`），附提交区间、bisect 结果、环境指纹和复现命令；同一回归不重复开。PR 冒烟通过 check 状态和 job summary 展示。
- **看板 M4 再定**（已决策）。此前每次运行由汇总脚本生成一份 Markdown 报告（含 §5.3 的汇总表、回归列表、环境指纹），作为 CI 构件留存并同步写入结果对象存储；告警走 GitHub Issue。

### 7.5 基线管理

- **基线 = `main` 最近 5 次 nightly 绿色运行的逐查询中位数**（滚动），每个环境指纹单独一条序列。
- PR 冒烟以同 job 内现跑的 base commit 作为直接对照，滚动基线只作参考。
- 已知且接受的回退：在 PR 中加 `perf-accepted` 标签，经维护者批准，原因写入结果库的 `baseline_events`。
- 指纹变化（换机器、内核、编译器或参照系统版本）时关闭旧序列，做 A/A 标定后开新序列。

## 8. 许可证合规（重点）

总原则（与架构文档“项目经理补充决定 5”和本次决策 6 一致）：
- **查询文本一律运行时获取，不入库**；
- **自写的建表语句、转换脚本和胶水脚本可以入库**（Apache-2.0）；
- 第三方的 DDL、查询、脚本、参考答案和数据只在运行时进入缓存目录，不随仓库、发行包、镜像或公开构件分发。

### 8.1 ClickBench（CC BY-NC-SA 4.0）

- 已核实：ClickBench 仓库的 `LICENSE` 是 Creative Commons Attribution-NonCommercial-ShareAlike 4.0，与 Apache-2.0 不兼容；其 `create.sql`、`queries.sql`、`benchmark.sh` 等文件和改编内容都不能进入本仓库。
- 做法：
  1. `benchmarks/clickbench/fetch.sh`（自写）按 `benchmarks/versions.toml` 中的固定 commit 执行 clone 和 checkout，校验 sha256，放到 `$FERROLAP_BENCH_CACHE/clickbench/<sha>/`。
  2. 直接读取缓存中的 `queries.sql`；`hits` 的 Ferrolap 建表语句在运行时由上游建表文件转换生成，不入库（已决策；这是决策“自写建表语句可入库”的例外，因为列定义来自 CC BY-NC-SA 文件）。
  3. 需要方言改写时，只用通用规则（例如函数名映射）；不保存包含上游文本的 patch。
  4. 冒烟抽样只记录查询编号。
  5. CI 加一道“许可证守卫”：按上游文件 sha256 和特征字符串扫描仓库，命中即失败；`.gitignore` 排除缓存目录。
- 数据集从 ClickBench 官方数据集地址运行时下载，不再分发。
- 内部报告注明“基于 ClickBench（链接 + commit）”。
- **暂不提交官方榜单、暂不咨询法务；对外发布前再议**（决策 7）。

### 8.2 TPC-H 派生测试与 SSB

- **不使用 TPC 官方工具包**（决策 5）：数据由 tpchgen-rs（Apache-2.0）生成；正确性以独立参考引擎 / DataFusion 计算的参考结果为准，不使用 TPC 答案集。
- 查询文本运行时获取：TPC-H 从 apache/datafusion `benchmarks/queries/` 的固定 commit 获取；SSB 从上游 Apache-2.0 仓库 `tools/ssb-tools/ssb-queries/` 的固定 commit 获取（§2.2、§2.3）。
- 需要知道的来源情况（已核实）：
  - 带 `tpch/dbgen/` 目录（含 queries、answers）的第三方扩展使用的是 **TPC EULA v2.2**，因此不把它作为查询或答案来源；
  - `tpchgen` crate 4.0.0 的发布包里含 `q_and_a/queries.rs` 和 `answers_sf1.rs`，后者注明派生自 TPC-H Tools；若使用，同样视为运行时获取的 TPC 派生材料，不复制到仓库；
  - 各 ssb-dbgen 仓库都没有 LICENSE 文件，且派生自 TPC dbgen，不使用。
- 所有查询文本源头都是 TPC-H 规范，所以**对外只能称 “derived from TPC-H”**，并附免责声明：*“本结果基于 TPC-H 规范派生的测试，不是官方 TPC-H 结果，未经审计，不能与已发布的 TPC-H 结果比较。”* 不使用 QphH 等 TPC 指标名称。SSB 结果注明“基于 SSB 规范，数据由 TPC-H 派生数据转换”。内部报告用同样的措辞。
- 自写入库的内容：TPC-H / SSB 的 Ferrolap 建表语句，SSB 转换脚本，参数化的胶水脚本。

### 8.3 对外发布

- **对外发布任何基准结果都须经 Wei 审批**（决策 13）。发布前再议是否请法务确认 ClickBench NC 条款和 TPC 措辞（决策 7）。
- 参照系统的数据只在内部报告附录中使用，不对外。

## 9. 与 main 上设计文档的对齐与冲突复核

复核对象：`main` 分支 commit **`4a2d2bba05622fd289feca564c73d23b7825a0ee`**（2026-11-13 21:01 UTC+8，“docs: add architecture comparison and phase-1 MVP design (v2) (#1)”，PR #1 的 squash 合入），文件 `docs/design/phase1-standalone-mvp.md`。行号为该 commit 下的行号。修订原则：自写的 TPC-H/SSB 建表语句可入库；ClickBench `hits` 建表语句运行时转换、不入库；查询文本一律运行时获取；回归阈值 10% / 15% / 5%，PR 冒烟从 M4 起阻塞合入。

### 9.1 C1~C6 复核结果

| # | 原问题 | main 上状态 | 位置（`4a2d2bb`） | 说明 / 建议改法 |
| --- | --- | --- | --- | --- |
| C1 | M2 的 `.slt` 含 TPC-H 22 条查询 | **已修** | 第 616 行 | 现为“TPC-H 22 条查询由测试工具在运行时获取或生成 `.slt`，放在 `.gitignore` 目录、不入库；仓库内的 `.slt` 只放自写用例” |
| C2 | §8.2 TPC-H / SSB 表述 | **部分已修：TPC-H 已修，SSB 仍存在** | 第 595 行（TPC-H，已修）；**第 596 行（SSB）** | 第 596 行原文：“**SSB**：数据用 `ssb-dbgen` 生成，或由 TPC-H 数据转换而来，不用 `tpchgen`。许可证待基准工程师确认。查询文本同样不入库，运行时获取。” 问题：ssb-dbgen 已确认不用（各仓库无 LICENSE、派生自 TPC dbgen）；“不用 tpchgen”与已定方案矛盾；许可证已确认；查询来源没写。建议改为：“**SSB**：数据由自写脚本把 `tpchgen` 生成的 TPC-H 派生数据转换为 SSB（不用 `ssb-dbgen`：其各仓库无 LICENSE 文件，且派生自 TPC dbgen）；转换脚本与自写建表语句可入库。查询运行时从上游 Apache-2.0 仓库 `tools/ssb-tools/ssb-queries/` 固定 commit 获取，不入库。正确性参考独立参考引擎为主、DataFusion 为次，不一致人工裁决；报告注明不可与外部 SSB 数字直接对比。” |
| C3 | P4 仍在待决策表 | **已修（已关闭）** | 第 651 行（§10.1 已决策） | 现为“TPC-H 与 ClickBench 的查询文本不入库，基准在运行时获取”。可顺带补上 SSB（见 C2），不单列 |
| C4 | DataFusion `.slt` 导入可能带入 ClickBench/TPC-H 内容 | **已修** | 第 586 行 | 现为“挑选与 SQL 语义相关的子集（排除 TPC-H/ClickBench 相关用例）” |
| C5 | M8 交付物只写 ClickBench 运行时下载 | **仍存在** | **第 622 行** | 原文：“`benchmarks/` 脚本（ClickBench 运行时下载）”。建议改为：“`benchmarks/` 脚本、自写的 TPC-H/SSB 建表语句与 SSB 转换脚本（TPC-H/SSB/ClickBench 的查询文本、ClickBench `hits` 建表语句与数据集均在运行时获取或生成，不入库）” |
| C6 | 回归阈值与决策不一致 | **仍存在** | **第 590 行** | 原文：“单条查询变慢超过 15% 或总耗时变慢超过 5% 时报警”。建议改为：“单条查询变慢超过 10% 告警、超过 15% 判失败；热几何平均变慢超过 5% 判失败（需同时满足显著性检验和绝对变化 > 5 ms，见基准测试方案）；PR 冒烟从 M4 起阻塞合入” |

### 9.2 新发现

| # | 位置（`4a2d2bb`） | 原文 | 问题 | 建议改法 |
| --- | --- | --- | --- | --- |
| N1 | 第 106 行（§3.1 目录布局） | “`benchmarks/                   # 只放脚本；第三方数据集/查询运行时下载（§8.2）`” | 与“自写 TPC-H/SSB 建表语句可入库”不一致（会被理解为不能放 DDL），也没说 `hits` 建表语句例外 | 改为：“`benchmarks/  # 脚本、自写 TPC-H/SSB 建表语句；第三方查询文本、ClickBench 建表语句与数据集运行时获取（§8.2）`” |

### 9.3 无冲突（复核确认）

- 第 594 行（§8.2 ClickBench）：“它的 DDL、查询和数据**都不拷进本仓库**……本仓库只保存适配脚本（例如把 DDL 转成 Ferrolap 方言的转换逻辑）”，与“`hits` 建表语句运行时转换”一致。
- 第 589 行（§8.1 基准节奏）：“每日 SF1；每周和发版前 SF10、ClickBench”。不冲突；本方案建议固定机到位后把 SF10 和 ClickBench 提到 nightly（§7.1），可在 M4 时再同步。
- 第 232 行（tpchgen 4.0.0，Apache-2.0）：无冲突；crate 内的 `q_and_a` 仅作为依赖获取的备选查询来源，不复制进仓库。
- 架构决策文档（项目经理补充决定 5、阶段 0 路线图）：查询文本不入库，存储为 object_store 0.13.x + Snapshot → Manifest → Segment，与本方案一致。

## 10. 决策记录、风险与开放问题

### 10.1 已决策（项目经理，2026-11-13）

| # | 事项 | 结论 |
| --- | --- | --- |
| D1 | 门槛数值 | 提议值作为初始值采纳，M4 拿到真实数据后复评 |
| D2 | 门槛分母 | 以 DataFusion CLI 的几何平均为分母，不用逐查询最优 |
| D3 | 版本 | 参照系统版本在里程碑验收期间冻结 |
| D4 | 机器与费用 | M4 前申请，现在不采购；环境需求已交运维与发布工程师，其在 M4 前出方案报项目经理，花钱项报 Wei 审批 |
| D5 | TPC-H 工具 | 不用 TPC 官方工具包；数据用 tpchgen-rs；正确性以独立参考引擎 / DataFusion 参考结果为准 |
| D6 | 入库范围 | 自写建表语句可入库；查询文本一律运行时获取 |
| D7 | ClickBench 榜单 / 法务 | 暂不提交、暂不找法务，对外发布前再议 |
| D8 | 回归阈值 | 10% 告警 / 15% 失败 / 几何平均 5% 失败；PR 冒烟从 M4 起阻塞合入 |
| D9 | SF100 | 留在 M8 探索性运行 |
| D10 | 参照系统 | 参照系统数据放里程碑报告附录，仅内部使用 |
| D11 | 结果与告警 | 结果先放对象存储（具体由运维定）；告警先用 GitHub Issue；看板 M4 再定，此前每次运行生成 Markdown 报告 |
| D12 | 对外发布 | 由 Wei 审批 |
| D13 | ClickBench `hits` 建表语句 | 运行时转换，不入库 |
| D14 | TPC-H 查询来源 | 主来源 apache/datafusion `benchmarks/queries/` 固定 commit；tpchgen `q_and_a` 模板为备选 |
| D15 | SSB | tpchgen 数据转换 + 上游 Apache-2.0 仓库固定 commit 查询；报告注明不可与外部 SSB 数字直接对比；正确性参考独立参考引擎主、DataFusion 次，不一致人工裁决 |
| D16 | 阶段 1 HSAP v1 热缓存点查 SLO | **已确认**为阶段 1 的初始门槛，阶段 0 不套用；真实数据到手后复评（见 §6.3）。热缓存（关结果缓存、服务不重启、本地 serving 缓存命中率 ≥ 99%、不走远端对象存储 GET）、32 客户端、1,000 万行窄行 PK 表：单点 get p50 ≤ 2 ms、p99 ≤ 10 ms、p999 ≤ 30 ms，错误率 ≤ 0.01%；IN 100：p50 ≤ 8 ms、p99 ≤ 40 ms；IN 1000：p50 ≤ 30 ms、p99 ≤ 150 ms。缓存未命中只作探索性参考，不是 v1 硬门槛。QPS ≥ 10,000 只作软目标 |
| D17 | 点查硬门槛的测量部署 | **已确认**：先按「单计算节点 + 对象存储」测，不强制三节点。三节点数字只作成长期探索，不挡阶段 1 验收。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。现在仍然不开机器，也不跑会产生费用的基准 |

### 10.2 风险

| 风险 | 影响 | 缓解 |
| --- | --- | --- |
| 回归机噪声 | 误报或漏报 | 固定机 + 绑核 + A/A 标定 + ABAB 交替 + 显著性检验 |
| 参考结果没有官方答案 | 两个参考引擎可能同时出错 | 两个引擎交叉核对；不一致时人工裁决；DataFusion 不单独作为参考 |
| SSB 转换数据与 ssb-dbgen 分布不同 | 与外部 SSB 数字不可比 | 只做内部比较；报告注明；转换规则按论文并用独立参考引擎验证选择率 |
| ClickBench NC 条款边界不清 | 对外发布时存在法律风险 | 仓库零拷贝；对外发布前再议、经 Wei 审批 |
| 上游 `.slt` 导入带入第三方基准内容 | 许可证污染 | MVP 文档已写明排除 TPC-H/ClickBench 用例；另加导入清单 + 许可证守卫 |
| 阶段 0 无 CBO 统计 | 多表 Join 的 R 偏大 | default 和 tuned 分开报告；M4 复评门槛 |
| 本地后端的 fsync 与快照保留影响导入时间和存储大小 | 导入与存储数字含持久化开销 | 存储分项报告，测量前 GC 完成；导入计时包含持久化 |
| DataFusion 每 4 周跟进大版本（MVP 文档 §10.1 Q7） | 性能突变 | 升级 PR 必须跑 nightly 级全量；结果标注 DataFusion 版本 |
| 机器 M4 前才申请 | M4 基线时间紧 | 运维在 M4 前出方案；建议 M3 期间完成审批，M4 开发中段到位 |

### 10.3 仍开放 / 待跟进

1. MVP 文档中仍存在的 C2、C5、C6 和新发现的 N1（§9.1、§9.2）由架构师修订，修订时间待定。
2. 运维与发布工程师的环境方案（机型、托管、对象存储、Secrets）与费用审批：M4 前由运维报项目经理、花钱项报 Wei（跟进项，非待决策）。
3. M4 门槛复评（D1）与看板形式（D11）在 M4 时处理。阶段 1 点查初始门槛（D16 / D17）同样在真实数据到手后复评。
4. HSAP 排期与接口以 MVP 草案 v5（`docs/design/phase1-standalone-mvp.md`）和存储设计 r3.15（`docs/design/storage-layer.md`）为准。`4a2d2bb` 上「HSAP 可选、不进 MVP」的表述已过时。

## 11. 资源清单与运维环境需求

### 11.1 资源清单（**M4 前申请**，现在不采购；以运维方案为准，花钱项报 Wei 审批）

阶段 1 多节点（表中第 5 项）仍按原计划“阶段 1 再申请”，**不是**为 §6.3 点查 SLO 新增的采购项。点查硬门槛不依赖三节点机器。机型与 `c6a.4xlarge` 对齐只作为口径；等 Wei 提供机器后再按最便宜的等效方案落地，不要下单。**现在仍然不开机器，也不跑会产生费用的基准。**

价格为 AWS us-east-1 按需价的粗略估算，需按当期价格核实。

| # | 资源 | 规格 / 数量 | 用途 | 估算 |
| --- | --- | --- | --- | --- |
| 1 | 回归专用固定机 | 1 台，M4 开发中段到位：16C/32T、64~128 GiB、2× NVMe ≥ 1.9 TB；或长期独占的 `c6a.4xlarge` | PR 冒烟、nightly、bisect | 云主机全月约 450 USD |
| 2 | 第二台固定机（同型号） | 1 台，M8 前到位 | 参照系统 weekly 基线、bisect 分流 | 同上 |
| 3 | 标准测试机（按需） | `c6a.4xlarge` + 500 GB gp2 | 里程碑与发版验收 | 每次约 6~10 小时 |
| 4 | 大规模机（按需） | `m6a.8xlarge` + 1 TB gp3 | M8 的 SF100 探索性运行 | 约 1.4 USD/小时 |
| 5 | 阶段 1 多节点 | 3 × `c6a.4xlarge` + 1 × `c6a.2xlarge` | 分布式基准 | 阶段 1 再申请 |
| 6 | 对象存储：数据缓存 | 约 500 GB | tpchgen 输出、ClickBench 数据、参考结果 | 每月约 10~25 USD |
| 7 | 对象存储：结果库 | 小于 10 GB/年 | 结果 JSON | 可忽略 |
| 8 | CI 权限 | 自托管 runner、Secrets、`run-bench` / `perf-accepted` / `perf-regression` 标签 | CI 集成 | — |
| 9 | 人力 | 性能基准工程 0.5 人 | — | — |

### 11.2 给运维与发布工程师的环境需求要点（已发出，运维在 M4 前出方案）

1. **机器规格**：回归固定机 1 台（M4 中段）+ 同型号 1 台（M8 前），建议 16C/32T、64~128 GiB、2 块本地 NVMe（≥ 1.9 TB），始终是同一台物理机；按需机型为 `c6a.4xlarge` + 500 GB gp2（验收）和 `m6a.8xlarge` + 1 TB gp3（SF100）。
2. **OS / 内核参数**：Ubuntu 24.04 LTS，内核版本固定且升级要提前通知（升级会重置基线）；ext4 `noatime`；THP `madvise`；无 swap，`vm.swappiness=1`；governor `performance`、关闭深度 C-state（可控时）；NVMe 调度器 `none`；启用 cgroup v2。
3. **权限**：CI 用户可以执行 `sync; echo 3 > /proc/sys/vm/drop_caches`，可以启停被测服务（受限 sudo）；可以创建 cgroup 并绑核；机器上不跑其他负载。
4. **存储**：数据盘与系统盘分开；为 SF100 数据和各参照系统的数据目录预留至少 1.5 TB 可用空间；入网时跑一次 `fio` 基线并存档。
5. **runner**：GitHub Actions 自托管 runner，独立标签（如 `bench-fixed-01`）；同一时间只跑一个基准 job；只允许 `main` 分支和维护者打标签的 PR 触发；需要 Docker（参考引擎和客户端），以及 Rust 工具链 1.100.0 的缓存。
6. **结果对象存储**：S3 兼容桶两个前缀（或两个桶）：`bench-cache/`（数据缓存，可设生命周期）和 `bench-results/`（结果 JSON，只追加，开启版本化，不过期）；runner 对 results 只有追加写权限。
7. **Secrets**：对象存储访问凭据（最小权限）；用于自动开 Issue 的 GitHub token（`issues: write`，限本仓库）；按需云主机的启停凭据（如使用）。不需要 TPC 相关凭据（已决定不用 TPC 官方工具包）。
8. **网络**：固定机需要访问 github.com、crates.io、ClickBench 数据集地址和对象存储；多节点阶段需要同可用区低延迟网络，并记录 iperf3 基线。

## 12. 参考资料

- Ferrolap main（`4a2d2bb`）：https://github.com/ferrolap/ferrolap/tree/4a2d2bba05622fd289feca564c73d23b7825a0ee （MVP 文档 `docs/design/phase1-standalone-mvp.md`、架构文档 `docs/architecture/architecture-decisions.md`；来源 PR #1）
- ClickBench 官方仓库（方法论见 README；`LICENSE` 为 CC BY-NC-SA 4.0）与 `hits_compatible` 数据集；具体地址记在 `benchmarks/versions.toml`。
- tpcgen-rs / tpchgen（Apache-2.0）：https://github.com/datafusion-contrib/tpcgen-rs ；crate：https://crates.io/crates/tpchgen
- DataFusion TPC-H 查询：https://github.com/apache/datafusion/tree/main/benchmarks/queries
- ssb-dbgen（均无 LICENSE 文件）：https://github.com/electrum/ssb-dbgen 、https://github.com/eyalroz/ssb-dbgen 、https://github.com/vadimtk/ssb-dbgen
- SSB 规范：O'Neil et al., *Star Schema Benchmark, Revision 3*（2009）
- TPC-H 与 TPC Fair Use Policy：https://www.tpc.org/tpch/
