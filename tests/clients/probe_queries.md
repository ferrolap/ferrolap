---
title: M5 / P9 MySQL 协议探测清单
lang: zh
status: draft
owner: 测试经理
module: testing
doc_version: "2"
product_version: unreleased
milestone: M5
last_updated: 2026-11-27
---

# M5 / P9 MySQL 协议探测清单

> **面向阶段 0，软件尚未发布。** 协议与工程基础工程师 2026-11-27 评审已采纳，按现口径落地。
>
> - **status**: draft（协议与工程基础工程师 2026-11-27 确认可按现口径落地；正式冻结仍在 P9 前完成实网核对之后）
> - **owner**: 测试经理
> - **评审人**: 协议与工程基础工程师
> - **日期 / last_updated**: 2026-11-27（Asia/Shanghai）
>
> **逐字 SQL 的来源（请先读）**：下文 Connector/J / PyMySQL 的逐字初始化 SQL，目前来自拟冻结版本的**官方源码**与**已落地的 SystemVariables 默认值**，**不是**实网抓包。本环境没有 JDK、Docker 和官方 `libmysqlclient`，此次未做实网抓包，也未为抓包安装或拉镜像。**P9 在本地镜像和冻结驱动就绪后，仍应用一次实网抓包核对条件分支，再把最终文本写进清单。** mysqlclient 的逐字文本取决于所链 `libmysqlclient`，本次不能凭包装层源码写死，须等 8.4.13.1（若做 AuthSwitch §3，则还有 9.7.4.1）上的实网抓包后再冻结。
>
> **依据**（不编造能力）：
> - 架构师《M5 协议定案》（2026-11-27，下称「裁决」）。准出门禁与环境口径以它为准，照抄不改意。
> - 《Ferrolap 第一阶段技术方案：单机 MVP》§6.1–§6.7、§9 M5（下称「MVP §6 / §9」）。
> - 测试计划（本文写入时升至 5.1，预定入库 `docs/test/test-plan.md`）§2.6、§2.10.1–§2.10.2、§4.4 M5。Batch 2 锁定的其它决策不在此改写。
> - 协议与工程基础工程师 2026-11-27 评审意见（已全部吸收）。
> - 仓库内已有 `.slt` 只作旁证。经协议的 `SHOW PROCESSLIST` 按 PQ-CM-07 的协议列形状验收，进程内 `.slt` 沿用会话层列。
>
> **术语**：以 `glossary.md` 为准。本文中的 **P9** 一律指 M5 工作包 P9（探测清单、真实客户端冒烟、以及同包内的 9.x 实测记录与 1000 空闲连接测量，见 M5 工作包计划），**不是** MVP §10.2 里关于高频小写入 / 数据 Compaction 的待决策项 P9。
>
> 预定入库路径：`tests/clients/probe_queries.md`。客户端精确版本见同目录 [`versions.md`](./versions.md)（正式落地）。

## 1. 准出门禁口径（按裁决 Q6，不改意）

1. 清单仍由测试经理在 M5 前起草，交协议与工程基础工程师评审。
2. **清单落地前，单个协议 PR 只以单元测试和 `mysql_async` 集成为准出，不把真实 CLI / JDBC / PyMySQL / mysqlclient 探测 100% 成功绑在某一个 PR 上。**
3. **真实 CLI / JDBC / PyMySQL / mysqlclient 探测 100% 成功是 M5 / P9 总验收门禁。**
4. 经协议跑的 `.slt` 允许用已 pin 的 `mysql_async` 0.37.1 作为协议跑法（裁决 Q6.3 授权 P4 集成测试提前引用该测试依赖），不要求在某一个协议编码 PR 里跑真实 CLI。
5. 函数清单路径仍由技术文档工程师确定，不在本文件范围内。

### 1.1 「100% 成功」按 PQ-id 计，以及分母规则

正文 §5–§10 共 **36** 个 PQ 编号（PQ-HS-01–13、PQ-CLI-01–04、PQ-JDBC-01–04、PQ-PY-01–02、PQ-MC-01–02、PQ-CM-01–11）。**100% 按 PQ-id 计**，一号一项，不把同一条目下的多条语句拆成多个分母。

下列状态 **不计入当前分母**：

| 不计入的情况 | 本清单中的例子 | 说明 |
| --- | --- | --- |
| M7 | §11 的 PQ-M7-01–03 | 不在 36 个正文编号的门禁计算里 |
| 资源门禁 / 非探测语句 | PQ-RES-01；PQ-HS-06（进程级拒绝启动，与探测 100% 并列，但不是客户端探测语句） | HS-06 仍须在 M5 装配后验收，只是不算进「真实客户端探测」分母 |
| 待实测 | PQ-HS-09（及依赖它的 CLI 9.x / 链 9.7.4.1 的 mysqlclient 路径） | 不得预写能连 / 不能连；结论写出前不计入 |
| 待确认（在写入精确期望之前） | PQ-MC-02 | 须等链接 8.4.13.1（及若做 §3，则 9.7.4.1）的实网抓包后再冻结逐字 SQL，写入精确期望后才进入分母 |
| 非门禁对照 | Connector/J 26.10.0（见 §7，不另占门禁 PQ-id） | 不替代 9.7.0，不计入分母 |

登记为已知差异、但仍按「已设计的断言」判定通过 / 失败的条目（例如 PQ-CM-04 的独立提交、PQ-CM-09 的最短十进制、`@@max_allowed_packet` 拦截与取值一致）**计入分母**：断言通过算成功，不把已知差异本身当成失败。

因此，在 PQ-MC-02 写上精确期望并完成 §3 结论之前，客户端探测 100% 的当前分母为 **36 − 1（HS-06）− 1（HS-09）− 1（MC-02）= 33**。握手、错误码 1045、collation 45、capability、salt、`COM_FIELD_LIST` 不能把空 EOF 当最终交付、未支持命令不得回 OK，与裁决一致，保持为 M5 签收必须项并计入（其中 P4 可先登记的差异，在签收前补齐后按门禁断言）。

## 2. 测试环境

- **默认：E0 本地 + 本地 E3 公共镜像**（裁决 Q6.2、Q3.3）。
- 批准前 **不得** 为此打开会花钱的托管 CI / 云主机，也不得采购或开通云资源。
- 公共镜像只允许在本地（或将来 Wei 提供的自托管 runner，且不得打开会超额计费的预算）拉取与运行。已核实的镜像标签见 [`versions.md`](./versions.md)。
- JDBC / PyMySQL / mysqlclient-python 以本地安装冻结的精确版本运行（Maven / pip），不必再找未核实的专用镜像。关闭 TLS 与 JDBC 的 `sslMode=DISABLED` 对齐：PyMySQL 用 `ssl_disabled=True`，mysqlclient 用 `ssl_mode="DISABLED"`，详见 `versions.md`。JDBC 在推荐冻结的 JDK 25 LTS 线上跑 8.4.0 / 9.7.0 门禁，以及 26.10.0 非门禁对照（具体发行版与补丁见 `versions.md`，实际安装后记入；不要混用各出处补丁号）。
- 本次不为抓包或补 digest 拉取镜像、不安装 JDK / 官方 `libmysqlclient`。
- 1000 个空闲连接的正式机型测量（裁决 Q7）属于 P9 工作包中的资源门禁，**不是**本文件的探测语句；机器未到位时只允许在 E0 先跑并标记为非正式机型，不能代替正式签收数字。该项不阻塞 P4–P8 合入。

## 3. MySQL 9.x 能否只靠 AuthSwitch 连上（必须实测，不得预写结论）

裁决 Q3.3 / Q3 末段：

- **必须实测，不得预写结论。** 本文不给出「能连 / 不能连」的判断，也不把 9.x 连通性写成已通过或已失败。
- 到时由 **协议与工程基础工程师主测**，测试经理协助。
- 环境：E0 本地，使用 E3 公共镜像（CLI 9.x / libmysqlclient 系）；不启用会花钱的托管 CI。
- 结论再写入：MVP §10.2 P5、`docs/test/m5-acceptance.md`（或等同验收记录）、`user-guide/connect.md`。
- 若实测失败、需要提前做 `caching_sha2_password`（不依赖 TLS 的 RSA 交换）：先回来单独授权新 crate（例如 `rsa`）或打开 opensrv `tls`；**未授权前不得实现该路径，也不得为此打开 `tls`。**
- 本条同时覆盖 MVP §10.2 P6 里「AuthSwitch 是否可用」的实测，与 P5 的 9.x 连通性实测一并做，不再另开产品选型。

建议实测步骤（只规定怎么测，不预设结果）：

1. 使用冻结的 CLI 9.7.4.1，以及另外准备的、链接 **9.7.4.1** `libmysqlclient` 的 mysqlclient 2.3.2 构建（只并入本实测，连通性结论出来之前不计入 100%；门禁路径的 mysqlclient 只链 8.4.13.1）。在 E0 对已装配的 `ferrolapd` 发起连接；服务端问候默认插件为 `mysql_native_password`，客户端默认插件按该发行版实际行为（常见为 `caching_sha2_password`，以实测时客户端为准）。
2. 记录：是否发出 / 收到 AuthSwitch、最终是否认证成功、errno / SQLSTATE、客户端完整报错、客户端与 `libmysqlclient` 的 SONAME / 版本指纹、是否动态加载了 `mysql_native_password`。
3. 用同一套正确密码、错误密码、未知用户各走一遍，确认失败路径仍是 1045 / 28000 且文案不泄露用户是否存在。
4. 将原始记录交给协议工程师写入上述三处文档。在结论写入之前，本清单相关条目保持「待实测」。

## 4. 条目格式与状态

每条包含：编号、目的、语句或协议动作、适用客户端、预期结果、失败含义、来源、状态。

状态取值：

| 状态 | 含义 |
| --- | --- |
| M5/P9 门禁 | 清单评审通过后，计入真实客户端探测 100% 成功 |
| 待实测 | 9.x AuthSwitch 连通性等，不得预写结论 |
| 待确认（写入精确期望之前） | 尚不能写死逐字文本或取值，不编造；写入精确期望前不计入 100% 分母 |
| M7 | 不纳入 M5/P9 总门禁（例如 DBeaver / `information_schema` / 服务端预处理） |
| P4 可登记差异 | 允许在 P4 按上游行为上线并登记；M5 签收前必须按裁决补齐，补齐后纳入门禁 |
| 非门禁对照 | 例如 Connector/J 26.10.0；记录结果，不计入分母 |

客户端缩写：CLI 8.4（8.4.13.1）、CLI 9.x（9.7.4.1，待实测）、JDBC 8.x（8.4.0）、JDBC 9.x（9.7.0）、JDBC 26.10（非门禁对照）、PyMySQL 1.2.4、mysqlclient 2.3.2（门禁只链 8.4.13.1）、`mysql_async`（仅单个协议 PR 的集成准出，不替代真实客户端总门禁）。

---

## 5. 握手与认证

### PQ-HS-01 问候默认插件固定为 `mysql_native_password`

- **目的**：确认阶段 0 只提供一种认证插件，且不按用户配置变化默认插件。
- **语句或协议动作**：读取 Server Greeting 中的默认认证插件名。
- **适用客户端**：全部（可用单元 / `mysql_async` 先测，真实客户端在 P9 复核）。
- **预期结果**：默认插件为 `mysql_native_password`。
- **失败含义**：8.x/9.x 客户端可能无法按产品选择走 AuthSwitch，或出现按用户变化的插件行为。
- **来源**：裁决 Q3.1；MVP §6.2。
- **状态**：M5/P9 门禁。

### PQ-HS-02 对所有用户（含未知用户）统一 AuthSwitch 后再校验

- **目的**：客户端默认 `caching_sha2_password` 时，服务端按上游规则发出 AuthSwitch，切到 `mysql_native_password` 再统一校验；避免按用户枚举插件。
- **语句或协议动作**：以客户端默认插件发起握手（正确用户 + 正确密码；以及未知用户）。观察是否出现 AuthSwitch，以及最终 OK / ERR。
- **适用客户端**：CLI 8.4、JDBC 8.x / 9.x、PyMySQL、mysqlclient 门禁路径（链接 8.4.13.1 的 `libmysqlclient`）。CLI 9.x 与链接 9.7.4.1 的 mysqlclient 构建见 §3 与 PQ-HS-09，不在本条预设「能连」，也不计入 100%。
- **预期结果**：先按上游规则 AuthSwitch，再统一校验；正确密码的已知用户认证成功。未知用户也走同一插件，失败见 PQ-HS-04。
- **失败含义**：必测 8.x 客户端无法连接，或可借插件差异枚举用户是否存在。
- **来源**：裁决 Q3.1–Q3.2；MVP §6.2。
- **状态**：M5/P9 门禁（仅 8.x 及非 9.x 待实测路径）。

### PQ-HS-03 错误密码一律 1045 / 28000，且文案不泄露用户是否存在

- **目的**：认证失败码与反枚举。
- **语句或协议动作**：已知用户 + 错误密码发起握手（须经过 AuthSwitch 后再校验）。
- **适用客户端**：全部计入门禁的客户端（9.x 若尚未得出连通性结论，本条在能完成握手尝试的前提下执行；连不上则记入 §3 实测，不在此预先判失败原因）。
- **预期结果**：`AccessDenied`，errno **1045**，SQLSTATE **28000**。错误文案不得泄露用户是否存在。P4 认证恒失败时允许暂时是 1698 并登记差异；**在 `authenticate` 可以返回 Ok 之前必须改为 1045**，且须经 fork（或等价补丁）合入。
- **失败含义**：客户端无法按 MySQL 语义处理拒绝；或存在用户枚举。
- **来源**：裁决 Q2.3、Q5.5；MVP §6.6。
- **状态**：M5/P9 门禁（P4 可登记差异，签收前必须是 1045）。

### PQ-HS-04 未知用户同样 1045 / 28000，不得按用户枚举插件

- **目的**：与错误密码同一失败出口。
- **语句或协议动作**：不存在的用户名发起握手。
- **适用客户端**：同 PQ-HS-03。
- **预期结果**：仍先按统一规则 AuthSwitch，再失败；errno 1045 / SQLSTATE 28000；文案不得泄露用户是否存在。
- **失败含义**：可枚举用户，或失败码不符合设计。
- **来源**：裁决 Q2.3、Q3.1；MVP §6.6。
- **状态**：M5/P9 门禁。

### PQ-HS-05 空密码账户须由客户端按空密码证明通过

- **目的**：空密码不是「跳过认证」。
- **语句或协议动作**：对 `password_sha1` 为空的账户，分别用空密码与非空密码尝试连接。
- **适用客户端**：全部计入门禁的客户端。
- **预期结果**：只有客户端按空密码证明通过才成功；非空密码失败为 1045 / 28000。启动约束见 PQ-HS-06（任一账户含隐式 root，`password_sha1` 为空且监听非回环时拒绝启动）。本条在允许启动的回环监听环境下执行。
- **失败含义**：空密码账户被跳过校验，或合法空密码无法登录。
- **来源**：裁决 Q2.3（对 §7.3 / Q-T12「只写了 root」的收紧）。
- **状态**：M5/P9 门禁。

### PQ-HS-06 空密码且监听非回环时拒绝启动

- **目的**：装配后的启动检查（Q-T12 收紧后：任一空密码账户，含缺省隐式 root）。
- **语句或协议动作**：配置空密码账户且 `listen` 非回环，启动 `ferrolapd`。不在此条做连接探测。
- **适用客户端**：不适用（进程级）。在 M5 装配后验收，可与客户端矩阵分开执行。
- **预期结果**：拒绝启动并给出明确错误。
- **失败含义**：空密码暴露在非回环监听上。
- **来源**：裁决 Q2.3；测试计划 Q-T12 / §4.4 M5 第 8 条。
- **状态**：M5 进程级验收（与探测 100% 并列，但不算客户端探测语句）。

### PQ-HS-07 阶段 0 不支持 TLS，不声明 `CLIENT_SSL`

- **目的**：避免客户端误走 TLS。
- **语句或协议动作**：读取握手 capability。各门禁客户端关闭 TLS：JDBC `sslMode=DISABLED`；PyMySQL `ssl_disabled=True`；mysqlclient `ssl_mode="DISABLED"`（详见 `versions.md`）。
- **适用客户端**：全部门禁客户端；JDBC 必须带 `sslMode=DISABLED`（MVP §6.1）。
- **预期结果**：服务端不声明 `CLIENT_SSL`。未授权前不得为实现 9.x / `caching_sha2_password` 而打开 opensrv `tls`。
- **失败含义**：客户端可能因强制 TLS 连不上，或错误宣称支持 TLS。
- **来源**：裁决 Q1、Q3.3；MVP §6.1；测试计划 §2.10.1。
- **状态**：M5/P9 门禁。

### PQ-HS-08 `server_version` 默认为 `8.0.33-ferrolap`，可配置，不拼产品版本号

- **目的**：握手版本串与产品版本分离。
- **语句或协议动作**：读取 Greeting 中的 server version；需要时再查 `SELECT @@version_comment`（见 PQ-CLI-01）。
- **适用客户端**：全部。
- **预期结果**：默认 `8.0.33-ferrolap`，可配置。不要把产品版本绑在握手版本串的默认值上；产品版本放在 `@@version_comment`（或等同 Ferrolap 变量）。
- **失败含义**：客户端按版本串做兼容分支时行为漂移，或与已决策口径不一致。
- **来源**：裁决「server_version 默认值」；测试计划 §2.6、§2.10.2。MVP 个别段落若仍写 `8.0.33-ferrolap-<版本号>`，以裁决为准。
- **状态**：M5/P9 门禁。

### PQ-HS-09 MySQL 9.x 只靠 AuthSwitch 的连通性

- **目的**：给 P5 提供实测证据。
- **语句或协议动作**：见 §3。
- **适用客户端**：CLI 9.7.4.1，以及另外准备的、链接 9.7.4.1 `libmysqlclient` 的 mysqlclient 2.3.2 构建（只并入本实测，结论出来之前不计入 100%）。
- **预期结果**：**不得预写。** 只记录实测过程与原始输出。
- **失败含义**：在结论写出之前，不把「连不上」或「能连」写入本清单的期望，也不据此在未授权的情况下实现 `caching_sha2_password`。
- **来源**：裁决 Q3.3。
- **状态**：待实测。

### PQ-HS-10 `CLIENT_CONNECT_WITH_DB` 指定不存在的库

- **目的**：握手带初始库的错误路径。
- **语句或协议动作**：连接参数指定一个不存在的 database。
- **适用客户端**：支持连接时选库的客户端（CLI `-D` / JDBC `databaseName` / PyMySQL `database` / mysqlclient `db` 等）。
- **预期结果**：`DatabaseNotFound`，1049 / 42000。
- **失败含义**：选库失败码不符合设计，或被静默忽略。
- **来源**：测试计划 §4.4 M5「用例设计思路」；MVP §6.6。
- **状态**：M5/P9 门禁。

### PQ-HS-11 问候 collation 为 `utf8mb4_general_ci`（id 45）

- **目的**：M5 签收前补齐与设计一致的 collation。
- **语句或协议动作**：读取 Greeting 的 charset/collation id。
- **适用客户端**：全部。
- **预期结果**：id **45**（`utf8mb4_general_ci`）。P4 可按上游 33 上线并登记差异；**M5 签收前必须改为 45**（需 fork，无 shim 旋钮）。
- **失败含义**：客户端会话字符集与设计不符；签收时仍为 33 则未完成必须项。
- **来源**：裁决 Q5.1；MVP §6.1。
- **状态**：P4 可登记差异；M5 签收前纳入 M5/P9 门禁。

### PQ-HS-12 握手 capability（M5 签收）

- **目的**：确认设计要求的 capability，且不声明 `CLIENT_SSL`。
- **语句或协议动作**：读取 Handshake capability flags。
- **适用客户端**：全部（可用单元先测）。
- **预期结果**（M5 签收）：至少含 `CLIENT_PROTOCOL_41`、`CLIENT_SECURE_CONNECTION`、`CLIENT_PLUGIN_AUTH`、`CLIENT_CONNECT_WITH_DB`、`CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`；P6 实现多语句时还必须声明 `CLIENT_MULTI_STATEMENTS` 与 `CLIENT_MULTI_RESULTS`。裁决接受上游「总是 `CLIENT_DEPRECATE_EOF`」，以此关闭 §10.2 P6 对该位的产品悬念。P4 可暂缺 `CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_MULTI_STATEMENTS` 并登记差异，**P6 之前必须补上后三位**。
- **失败含义**：多结果集 / 事务标志 / 多语句客户端行为异常，或与签收必须项不符。
- **来源**：裁决 Q4.3、Q5.2；MVP §6.1、§6.3。
- **状态**：P4 可登记差异；补齐后纳入 M5/P9 门禁。

### PQ-HS-13 每连接随机 salt

- **目的**：避免固定 scramble。
- **语句或协议动作**：连续建立两条新连接，比较 Greeting 中的 salt/scramble。
- **适用客户端**：可用单元 / `mysql_async`；真实客户端抽查。
- **预期结果**：每连接随机。P4 就必须覆盖 `salt()`（上游默认是固定字节）。
- **失败含义**：认证可被重放或与固定 salt 实现耦合。
- **来源**：裁决 Q3.2。
- **状态**：M5/P9 门禁（P4 即应具备）。

---

## 6. `mysql` CLI 典型探测

来源：MVP §6.7「`mysql` CLI」行。不补充未经出处的 CLI 内部语句。

### PQ-CLI-01 `select @@version_comment limit 1`

- **目的**：覆盖 mysql CLI 连接后的典型探测，并放置产品版本。
- **语句或协议动作**：`select @@version_comment limit 1`
- **适用客户端**：CLI 8.4（门禁）；CLI 9.x 在 §3 连通性结论允许继续探测后再跑，不预设连通性。
- **预期结果**：语句成功，返回一行。具体文案以配置 / 产品变量为准，本文不编造字符串；按裁决，产品版本放在 `@@version_comment`（或等同 Ferrolap 变量），不要绑在握手版本串默认值上。
- **失败含义**：CLI 可能在连接后的第一条探测上失败，交互会话不可用。
- **来源**：MVP §6.7；裁决「server_version 默认值」。
- **状态**：M5/P9 门禁（CLI 8.4）；CLI 9.x 取决于待实测。

### PQ-CLI-02 `SELECT DATABASE()`

- **目的**：确认当前库探测可用。
- **语句或协议动作**：`SELECT DATABASE()`
- **适用客户端**：同 PQ-CLI-01。
- **预期结果**：语句成功。**未选库时返回 NULL，已选库时返回当前库名。** 与 MySQL 及现有实现一致（`Utf8(None)`）。协议探测按这个语义即可，不必等 `.slt` 先补上本函数用例。
- **失败含义**：CLI / 驱动在选库后无法确认当前库，或未选库时不是 NULL。
- **来源**：MVP §6.7；协议工程师 2026-11-27 评审确认。
- **状态**：M5/P9 门禁。

### PQ-CLI-03 `SHOW DATABASES` / `SHOW TABLES`

- **目的**：覆盖 CLI 典型 SHOW 探测。
- **语句或协议动作**：`SHOW DATABASES`；在已 `USE` 的库上 `SHOW TABLES`。
- **适用客户端**：同 PQ-CLI-01；其它门禁客户端也应能执行这两条（设计将其列为 CLI 典型探测，不是 CLI 独占协议能力）。
- **预期结果**：语句成功。结果集随当前 catalog 而变，不在本清单写死行内容；正确性以当时 catalog 与已有 `.slt` 语义为准。
- **失败含义**：基本导航语句失败，客户端无法列举库表。
- **来源**：MVP §6.7。
- **状态**：M5/P9 门禁。

### PQ-CLI-04 `USE` 之后的 `COM_FIELD_LIST`

- **目的**：mysql CLI 在 USE 后会发 `COM_FIELD_LIST`；空列表主要影响补全，但不能当作最终交付。
- **语句或协议动作**：协议命令 `COM_FIELD_LIST`（不是普通 SQL）。可用 CLI `USE` 触发，再用协议级测试确认实现。
- **适用客户端**：CLI（触发）；协议层测试辅助。
- **预期结果**：P4 可按上游空 EOF 上线并登记差异；**M5 签收前必须真正实现**，不能把空 EOF 当作最终交付。
- **失败含义**：补全不可用；若签收时仍为空 EOF，则必须项未完成。
- **来源**：裁决 Q5.4；MVP §6.3。
- **状态**：P4 可登记差异；M5 签收前纳入 M5/P9 门禁。

---

## 7. Connector/J 典型探测

来源：MVP §6.7；精确文本按协议工程师 2026-11-27 评审，取自拟冻结版本官方源码（`loadServerVariables` 查询拼接）与已落地 SystemVariables 默认值，**不是**实网抓包。`server_version` 为 `8.0.33-ferrolap` 时，Connector/J **8.4.0 与 9.7.0 查询文本相同**；**26.10.0 拼接相同**，但 26.10.0 只作**非门禁对照**，不替代 9.7.0，不计入 100% 分母。P9 在本地镜像和冻结驱动就绪后，仍应用一次实网抓包核对条件分支，再把最终文本写进清单。

JDBC 连接必须 `sslMode=DISABLED`（PQ-HS-07）。`useServerPrepStmts=true` 的预处理语句是 **M7**，不纳入本门禁。

### PQ-JDBC-01 连接期系统变量批量探测（loadServerVariables）

- **目的**：让 Connector/J 完成连接初始化所需的变量读取。
- **语句或协议动作**：握手后第一条是 `loadServerVariables`。精确文本以可选的版本注释开头：`/* <getDriverVersion()> */`（`paranoid=true` 或 version 为空时注释为空），随后是下面这条（**注意 `SELECT` 和第一个 `@@` 之间是两个空格**；各列都有 `AS` 别名）。匹配时允许前面的 `/* ... */`，不要只写 `@@character_set_*` 这种省略写法。

```sql
SELECT  @@session.auto_increment_increment AS auto_increment_increment, @@character_set_client AS character_set_client, @@character_set_connection AS character_set_connection, @@character_set_results AS character_set_results, @@character_set_server AS character_set_server, @@collation_server AS collation_server, @@collation_connection AS collation_connection, @@init_connect AS init_connect, @@interactive_timeout AS interactive_timeout, @@license AS license, @@lower_case_table_names AS lower_case_table_names, @@max_allowed_packet AS max_allowed_packet, @@net_write_timeout AS net_write_timeout, @@performance_schema AS performance_schema, @@sql_mode AS sql_mode, @@system_time_zone AS system_time_zone, @@time_zone AS time_zone, @@transaction_isolation AS transaction_isolation, @@wait_timeout AS wait_timeout
```

  因为版本是 8.0.33，不会带 `@@language` 或 `query_cache_*`，隔离级别列是 `@@transaction_isolation` 而不是 `@@tx_isolation`。
- **适用客户端**：JDBC 8.4.0、JDBC 9.7.0（门禁）。JDBC 26.10.0 用同一条查询作非门禁对照。
- **预期结果**：语句成功，走 `VarProvider` 系统变量表，连接不被驱动断开。门禁取值按已落地的 SystemVariables 默认值，不另编：

  | 列（别名） | 期望值 |
  | --- | --- |
  | auto_increment_increment | 1 |
  | character_set_client / character_set_connection / character_set_results / character_set_server | utf8mb4 |
  | collation_server / collation_connection | utf8mb4_general_ci |
  | init_connect | 空 |
  | interactive_timeout | 28800 |
  | license | Apache-2.0 |
  | lower_case_table_names | 0 |
  | max_allowed_packet | 67108864 |
  | net_write_timeout | 60 |
  | performance_schema | 1 |
  | sql_mode | ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION |
  | system_time_zone | UTC |
  | time_zone | SYSTEM |
  | transaction_isolation | REPEATABLE-READ |
  | wait_timeout | 28800 |

  **关于 `@@max_allowed_packet` 拦截（已知差异 / compat）**：上游 opensrv 对**精确匹配** `SELECT @@max_allowed_packet` 会拦截并写死 67108864，不走 `on_query`。本条 JDBC 批量 `SELECT` **不是**这个精确字符串，**不会**触发同一拦截，会走 VarProvider。默认值也是 67108864，所以即便有客户端碰到拦截，读到的数字仍一致；但清单仍须写明拦截存在，避免误以为走了系统变量表。以后若 fork 去掉拦截，取值可以不变。
- **失败含义**：JDBC 在 `Connection` 建立后的初始化查询失败，或返回值与已落地默认值不符。
- **来源**：协议工程师 2026-11-27 评审（官方源码拼接 + 已落地默认值）；裁决 Q5 末段（精确 `SELECT @@max_allowed_packet` 拦截）；MVP §6.7。
- **状态**：M5/P9 门禁（8.4.0 / 9.7.0）。26.10.0 为非门禁对照。最终文本仍待 P9 实网抓包核对条件分支。

### PQ-JDBC-02 `SET NAMES utf8mb4`

- **目的**：服务器必须接受该语句（可显式补发）。
- **语句或协议动作**：`SET NAMES utf8mb4`
- **适用客户端**：JDBC 8.4.0 / 9.7.0（门禁）；26.10.0 对照。
- **预期结果**：接受。另断言 `@@character_set_client` / `@@character_set_connection` / `@@character_set_results` 读回 `utf8mb4`；不带 `COLLATE` 时，`@@collation_connection` 应落到默认的 `utf8mb4_general_ci`（与签收问候 id 45 一致）。结果集转码的更细行为不要扩进 P9 门禁。
- **默认连接是否发出**：**不一定**。`characterEncoding` / `connectionCollation` 默认都是空，`configurePostHandshake(false)` 只在字符集或 collation 与服务器返回值不一致时才发送。当前默认 `character_set_*` 已是 utf8mb4，因此可能被跳过。门禁要求服务器必须接受这条语句（测试可显式补发），**不要**要求默认 `getConnection()` 一定发出它。
- **失败含义**：显式发出时被拒绝，或读回的字符集 / collation 与上列断言不符。
- **来源**：MVP §6.7；协议工程师 2026-11-27 评审。
- **状态**：M5/P9 门禁（须接受并满足读回断言；不把「默认连接发出」当作必要条件）。

### PQ-JDBC-03 `SET character_set_results = NULL`

- **目的**：覆盖默认连接在当前 VarProvider 默认值下通常会发出的设置，并断言读回。
- **语句或协议动作**：`SET character_set_results = NULL`
- **适用客户端**：JDBC 8.4.0 / 9.7.0（门禁）。
- **预期结果**：接受。另断言该变量读回 NULL。默认 `character_set_results` 是 utf8mb4，不是 NULL；`characterSetResults` 属性默认为空，故默认连接接下来通常会发出本句。结果集转码的更细行为不要扩进 P9 门禁。
- **失败含义**：JDBC 初始化链在此断开，或读回不是 NULL。
- **来源**：MVP §6.7；协议工程师 2026-11-27 评审。
- **状态**：M5/P9 门禁。

### PQ-JDBC-04 `SET autocommit=1`

- **目的**：覆盖默认连接在 `init_connect` 为空时，JDBC 为满足规范强制把 autocommit 置为 1 的行为。
- **语句或协议动作**：`SET autocommit=1`
- **适用客户端**：JDBC 8.4.0 / 9.7.0（门禁）。
- **预期结果**：接受。按评审：`init_connect` 默认为空字符串时，默认连接通常会发出本句。
- **失败含义**：驱动认为无法设置 autocommit，或默认路径因本句失败而断连。
- **来源**：MVP §6.7；协议工程师 2026-11-27 评审。
- **状态**：M5/P9 门禁。

补充（默认连接不会因此失败，不另开 PQ-id）：`forceConnectionTimeZoneToSession` 默认为 false，默认不会发 `SET SESSION time_zone`。`jdbcCompliantTruncation` 默认为 true，但默认 `sql_mode` 已包含 `STRICT_TRANS_TABLES`，因此默认不会再发 `SET sql_mode`。`license` 检查在 GPL 版 Connector/J 里是空操作，Apache-2.0 不会卡住连接。

---

## 8. PyMySQL 1.2.4 典型探测

来源：MVP §6.7；精确文本按协议工程师 2026-11-27 评审取自 PyMySQL 1.2.4 官方源码，不是实网抓包。门禁路径是**默认 `connect()`**（默认 charset 空 → utf8mb4，collation 为空，`autocommit=False`）。关闭 TLS：`ssl_disabled=True`。未设置 `sql_mode` / `init_command` 时没有其它初始化 SQL。P9 仍应用实网抓包核对条件分支。

### PQ-PY-01 `SET NAMES utf8mb4`

- **目的**：覆盖默认连接在认证成功后总会发出的字符集设置。
- **语句或协议动作**：`SET NAMES utf8mb4`（源码是 `f"SET NAMES {charset}"`，不加引号，也不带 `COLLATE`）。
- **适用客户端**：PyMySQL 1.2.4。
- **预期结果**：接受。另断言 `@@character_set_client` / `@@character_set_connection` / `@@character_set_results` 读回 `utf8mb4`；不带 `COLLATE` 时，`@@collation_connection` 应落到默认的 `utf8mb4_general_ci`（与签收问候 id 45 一致）。结果集转码的更细行为不要扩进 P9 门禁。
- **失败含义**：`pymysql.connect()` 在握手后的初始化 SQL 失败，或读回断言不符。
- **来源**：MVP §6.7；协议工程师 2026-11-27 评审（1.2.4 源码）。
- **状态**：M5/P9 门禁。最终文本待 P9 实网抓包核对。

### PQ-PY-02 `SET AUTOCOMMIT = 0`

- **目的**：覆盖默认 `autocommit=False` 在服务器已是 autocommit 时发出的设置。
- **语句或协议动作**：`SET AUTOCOMMIT = 0`（`escape_bool` 是 `str(int(value))`）。
- **适用客户端**：PyMySQL 1.2.4，默认 `connect()`。
- **预期结果**：若问候包 OK 带有 `SERVER_STATUS_AUTOCOMMIT`（应对齐 MySQL，且默认 autocommit=1），认证成功并完成 `SET NAMES` 之后会发出本句，服务器须接受。`autocommit=True` 且服务器已是 autocommit 时，这条不会发出——那不是默认门禁路径。
- **失败含义**：默认连接因本句失败而不可用。
- **来源**：协议工程师 2026-11-27 评审（1.2.4 源码）。
- **状态**：M5/P9 门禁（默认 `connect()` 路径）。最终是否发出，待 P9 实网抓包按条件分支核对。

---

## 9. mysqlclient 2.3.2

测试计划 Q-T07 已将其纳入 M5 必测。P9 **门禁路径只测链接 8.4.13.1 的 `libmysqlclient`**。另外准备一套链接 **9.7.4.1** 的构建，只并入 AuthSwitch §3 实测，在连通性结论出来之前不计入 100%。用官方镜像 / 开发库编译，记录 SONAME 与版本指纹。阶段 0 门禁不要走 MariaDB C Connector。关闭 TLS：`ssl_mode="DISABLED"`。

### PQ-MC-01 经 libmysqlclient 完成握手与认证

- **目的**：确认门禁路径的 mysqlclient 能连上。
- **语句或协议动作**：使用冻结的 mysqlclient 2.3.2，链接 8.4.13.1 的 `libmysqlclient`，`ssl_mode="DISABLED"`，按空密码或配置用户连接。
- **适用客户端**：mysqlclient 2.3.2 + libmysqlclient 8.4.13.1。
- **预期结果**：经 AuthSwitch（若客户端默认插件不是 `mysql_native_password`）认证成功。链接 9.7.4.1 的构建并入 §3，不得预写结论，不计入本条 100%。
- **失败含义**：Q-T07 纳入的必测客户端在门禁路径上不可用。
- **来源**：测试计划 Q-T07、§2.10.1；裁决 Q3、Q6；协议工程师 2026-11-27 评审（第 9 项）。
- **状态**：M5/P9 门禁（仅 8.4.13.1 库路径）。

### PQ-MC-02 连接后初始化 SQL

- **目的**：补齐该驱动在指定 `libmysqlclient` 上实际发出的探测语句。
- **语句或协议动作**：**本次不能凭包装层源码写死。** 包装层本身几乎不写死 SQL：charset 为空时先取 `character_set_name()`，再调用 `mysql_set_character_set()`；只有传入 collation 时才会再发 `SET NAMES {charset} COLLATE {collation}`。autocommit 默认 False，若服务器是 autocommit=1，会走 C API `mysql_autocommit(0)`。因此逐字文本取决于所链 `libmysqlclient`，必须在 **8.4.13.1**（以及若做 AuthSwitch §3，则 **9.7.4.1**）上实网抓包后再冻结。本环境此次不做抓包。
- **适用客户端**：mysqlclient 2.3.2（门禁：8.4.13.1；§3：9.7.4.1）。
- **预期结果**：待实网抓包后写入精确期望；在此之前本条不计入 100% 分母。
- **失败含义**：若漏掉真实初始化语句，P9 可能在「自写探测通过、驱动 connect 失败」上出现假绿。
- **来源**：协议工程师 2026-11-27 评审（第 2 节 mysqlclient 段、第 9 项）。
- **状态**：待确认（写入精确期望之前）。

---

## 10. 连接后共用协议行为（非某个驱动私有探测，但 P9 冒烟应覆盖）

测试计划 §2.6 的固定剧本是：「连接 → 回放探测语句 → 建表 → 导入少量数据 → 查询每种类型 → 错误路径 → 断开」。建表 / 导入 / 类型矩阵的 SQL 以已有 `.slt` 与测试计划 §2.10.5 为准，本清单不另编一套 DDL。下面只收录设计、裁决或本次评审已写清、且会在真实客户端上出现的协议行为。

### PQ-CM-01 `COM_INIT_DB` / `COM_PING` / `COM_QUIT`

- **目的**：基本命令可用，连接可被干净关闭。
- **语句或协议动作**：`COM_INIT_DB`（或 SQL `USE`）、`COM_PING`、`COM_QUIT`。
- **适用客户端**：全部门禁客户端（各驱动以自己的 ping / close / select-db API 触发）。
- **预期结果**：成功；`COM_QUIT` 与对端掉线均须调用 `close_session`。
- **失败含义**：会话泄漏或选库 / 探活失败。
- **来源**：MVP §6.3；裁决 Q12。
- **状态**：M5/P9 门禁。

### PQ-CM-02 查询执行中断开连接，查询须被取消

- **目的**：断连与 `close_session` 对齐测试计划 M5「查询执行中断开连接 → 查询被取消」。
- **语句或协议动作**：发出一条仍在执行的查询，然后让客户端断连（非 `COM_QUIT` 的对端掉线也要覆盖）。
- **适用客户端**：至少 CLI 与一种驱动；可用协议级测试辅助。
- **预期结果**：取消该连接上已接纳、仍在执行的语句（走已有 `CancellationToken`），不要故意跑完；连接任务退出时必须调用 `close_session`。漏调导致进程行泄漏视为实现缺陷。
- **失败含义**：查询在客户端已消失后继续占用资源，或会话行泄漏。
- **来源**：裁决 Q12；测试计划 §4.4 M5 用例设计思路。
- **状态**：M5/P9 门禁。

### PQ-CM-03 多语句与多结果集（P6 落地后）

- **目的**：COM_QUERY 多语句按设计拆分执行。
- **语句或协议动作**：在已声明 `CLIENT_MULTI_STATEMENTS` 的连接上发送带分号的多语句；另测「客户端未声明 `MULTI_STATEMENTS` 却发来带分号的多语句」。中途失败用例：前面成功、后面失败。
- **适用客户端**：在**默认连接 flags** 下会发出多语句、因而必须跑本条的，是 **CLI 8.4**，以及 **mysqlclient 2.3.2**（`multi_statements` 默认为 True，会带上 `CLIENT_MULTI_STATEMENTS`）。**JDBC 默认 `allowMultiQueries=false`，PyMySQL 1.2.4 默认 `CAPABILITIES` 含 `MULTI_RESULTS` 但不含 `MULTI_STATEMENTS`，这两条默认连接不会宣告多语句。** 它们只在显式打开后作成对照，不计入「默认 flags 就会发出」的门禁。
- **预期结果**：协议层拆开，对 `QueryBackend` 多次 `execute`，按顺序写出多个结果集。中途失败时，已成功的结果仍发给客户端，随后跟 ERR，停止后续语句。未声明却发来多语句：拒绝并报错，不得静默只跑第一条，也不得全部执行。与事务语句组合时仍是「每条语句独立提交」（见 PQ-CM-04）。P4 尚未实现多语句时，会话层对整段多语句返回 Unsupported 可接受，不作为单个 P4 PR 门禁。
- **失败含义**：多结果集错位，或未声明时静默执行造成意外写入。
- **来源**：裁决 Q4；MVP §6.3；协议工程师 2026-11-27 评审（第 5 项）。
- **状态**：P6 落地后纳入 M5/P9 门禁（默认 flags 路径：CLI 8.4 与 mysqlclient 2.3.2）。

### PQ-CM-04 `BEGIN` / `COMMIT` / `ROLLBACK`（按已知差异断言）

- **目的**：事务语句可被接受，但语义与 InnoDB 不同。
- **语句或协议动作**：`BEGIN` / `COMMIT` / `ROLLBACK`（及设计提到的 `BEGIN; INSERT; COMMIT;` 组合，在 P6 多语句可用之后、且仅在默认会宣告多语句的客户端上作为多语句用例）。
- **适用客户端**：全部门禁客户端。
- **预期结果**：接受，但每条语句独立提交；`ROLLBACK` 不撤销已执行语句。须登记为已知差异（#53 / §6.7）。本条按该断言计入分母：断言通过算成功，不把「与 InnoDB 不同」当成失败。
- **失败含义**：语句被拒绝导致驱动不可用，或实现改成了未登记的语义。
- **来源**：裁决 Q4.4；MVP §6.7；测试计划 §2.10.2。
- **状态**：M5/P9 门禁（按已知差异断言，计入分母）。

### PQ-CM-05 未知 MySQL 形态 `SET` 接受并 warning；`datafusion.*` 不得走该路径

- **目的**：区分客户端探测用的未知系统变量与 DataFusion 配置泄漏。
- **语句或协议动作**：
  1. 一条 MySQL 形态的未知系统变量 `SET`（具体变量名须避开设计已列出的变量，测试时选定一个未实现名即可），随后 `SHOW WARNINGS`。
  2. 变量名以 `datafusion.` 开头的 `SET`（包括 `datafusion.execution.*` 等前缀，不论写成一段还是多段标识符）。
- **适用客户端**：全部门禁客户端（第 2 项也可用 `.slt` / `mysql_async`）。
- **预期结果**：第 1 项接受并给 warning。「未知 `SET` 接受并给 warning」只覆盖 MySQL 形态的未知系统变量。第 2 项纳入 **M5 验收**：会话不接受任何 `datafusion.` 前缀的 `SET`，返回 `Unsupported`（1235 / 42000），不得走「未知 `SET` 接受并 warning」，不要用 1064（除非该语句按 MySQL 方言已经解析失败），不要把已识别的 `datafusion.*` 当成 `InvalidArgument` 1210。测试计划已在 4.2 作克制补丁对齐。
- **失败含义**：BI / 驱动因未知变量被拒绝；或内部配置被当成产品 API，上游用例假绿。
- **来源**：第 1 项：MVP §6.7、测试计划 §2.10.2。第 2 项：2026-11-27 对该项的单独裁定及 MVP 草案 v5 §6.7；协议工程师 2026-11-27 评审（第 8 项）确认一并纳入 M5 验收。
- **状态**：第 1、2 项均为 M5/P9 门禁。

### PQ-CM-06 未支持命令不得回 OK

- **目的**：避免客户端以为切换、重置或预处理已成功。
- **语句或协议动作**：至少 `COM_CHANGE_USER`、`COM_RESET_CONNECTION`；其余设计点名的未支持命令与未识别命令；以及 M7 之前的 `COM_STMT_*`。
- **适用客户端**：协议级测试为主；能发出这些命令的真实客户端作抽查。
- **预期结果**：未支持和未识别命令返回 1047 / 08S01。M7 前，`COM_STMT_PREPARE`、`COM_STMT_EXECUTE`、`COM_STMT_SEND_LONG_DATA`、`COM_STMT_RESET` 都返回该错误，含未知语句 ID，之后仍可发送 `COM_PING`。`COM_STMT_CLOSE` 按协议无响应。`LOAD DATA LOCAL INFILE` 不支持（MVP §6.3）。
- **失败含义**：客户端误认为会话已切换、已重置或预处理已就绪。
- **来源**：裁决 Q5 原则段与 Q5.6；MVP §6.3；协议工程师 2026-11-27 评审（第 6 项）。
- **状态**：M5 签收必须项（协议层）；纳入 P9 抽查，不把「每个 GUI 都能发出全部 COM_*」当作客户端探测 100% 的前提。

### PQ-CM-07 `SHOW [FULL] PROCESSLIST` 与 `KILL`

- **目的**　验证 Q13 的协议连接可见性、取消与关闭。
- **语句或协议动作**　两条已认证连接分别执行列表查询和被观察语句，覆盖 `KILL QUERY`、裸 `KILL`、`KILL CONNECTION`、`KILL MUTATION`，并通过原始协议包覆盖 `COM_PROCESS_INFO`、`COM_PROCESS_KILL`。
- **适用客户端**　CLI 及至少一种门禁驱动。
- **列表断言**　固定返回 `Id, User, Host, db, Command, Time, State, Info`，按无符号 `Id` 升序，`Id` 等于握手编号与 `CONNECTION_ID()`。`User` 为认证用户名，`Host` 为对端 `ip:port`（IPv6 用 `[addr]:port`），未选库的 `db` 为 NULL。`Command` 为 `Query` 或 `Sleep`，含准入等待及观察语句自身。`Time` 为进入当前状态后向下取整的秒数，`State` 恒为空字符串。`Info` 在空闲时为 NULL，普通列表只返回前 100 字符（以多字节 SQL 验证），`FULL` 返回全文。进程内 `.slt` 沿用会话层列。
- **终止断言**　目标收到 1317 / 70100（`Query execution was interrupted`），多语句请求停止执行。跨连接 `KILL QUERY` 保留目标连接，自身和空闲连接执行 `KILL QUERY` 成功且连接仍可用。裸 `KILL` 和 `KILL CONNECTION` 关闭目标连接，关闭自身时先收到 OK。未知、已关闭及超出 u32 的编号回 1094 / HY000（`Unknown thread id: <id>`）。`KILL MUTATION` 回 1235 / 42000。
- **协议命令断言**　`COM_PROCESS_INFO` 与普通 `SHOW PROCESSLIST` 结果相同。`COM_PROCESS_KILL` 与 `KILL CONNECTION` 语义一致，未知编号返回 1094 / HY000，发送方可继续使用连接。
- **来源**　Q13、MVP §6.3、测试计划 §4.4 M5 第 7 条。
- **状态**　M5/P9 门禁。

### PQ-CM-08 DATETIME 文本格式

- **目的**：避免始终输出 6 位小数秒。
- **语句或协议动作**：查询微秒为零与非零的 DATETIME 列（具体建表 / 插入语句用已有类型用例，不在此另编）。
- **适用客户端**：全部门禁客户端（文本协议）。
- **预期结果**：仅当微秒部分非零时追加 6 位（`YYYY-MM-DD HH:MM:SS` 或 `YYYY-MM-DD HH:MM:SS.ffffff`）。不要始终输出 6 位。阶段 0 没有列级 FSP，不按会话变量截断。
- **失败含义**：客户端解析时间失败，或与已决策口径不符。
- **来源**：裁决 Q8（确认 #50）。
- **状态**：M5/P9 门禁（类型映射验收的一部分，随类型用例执行）。

### PQ-CM-09 FLOAT / DOUBLE 文本

- **目的**：记录与 mysql CLI 的显示差异，避免被当成意外失败。
- **语句或协议动作**：查询能体现最短十进制的浮点值（设计所举 `2.0` → `2`，与已确认口径一致）。
- **适用客户端**：全部门禁客户端。
- **预期结果**：维持 Rust 最短十进制（`2.0` → `2`）。不对齐 MySQL / DataFusion 显示。与 mysql CLI 的显示差异登记为已知差异。本条按该断言计入分母。
- **失败含义**：若测试按 MySQL CLI 显示去比，会出现假红；若实现改成对齐 MySQL，则偏离已确认口径。
- **来源**：裁决 Q9。
- **状态**：M5/P9 门禁（按已登记差异断言，计入分母）。

### PQ-CM-10 非法 DATE 年份须拒绝

- **目的**：超出 MySQL DATE 合法范围时不得饱和、不得按 ISO 写出。
- **语句或协议动作**：编码到非法年份的 DATE（含四位但小于 1000 的年份，例如 `0001-01-01`）。具体构造方式用类型用例，不另编协议包。
- **适用客户端**：全部门禁客户端。
- **预期结果**：该语句失败，返回 `Unsupported`（1235 / 42000）。合法范围对齐 MySQL DATE：`1000-01-01` 至 `9999-12-31`。
- **失败含义**：客户端收到非法日期或错误被静默饱和。
- **来源**：裁决 Q11。
- **状态**：M5/P9 门禁（类型映射验收的一部分）。

### PQ-CM-11 JSON / `CHAR(n)` / `VARCHAR(n)` 的逻辑类型须传到编码器

- **目的**：避免 M5 类型映射仍把 JSON 报成 STRING（#50 现状不能作为最终行为）。
- **语句或协议动作**：查询 JSON / `CHAR(n)` / `VARCHAR(n)` 列，检查 ColumnDefinition41 的类型与 charset（字符列 45，VARBINARY 为 charset 63）以及 decimals。
- **适用客户端**：全部门禁客户端；协议级列定义检查更直接。
- **预期结果**：`LogicalType` 放在 `QueryOutput::Rows` 的 Arrow schema 字段元数据里（约定稳定键，例如 `ferrolap.logical_type`），前端调用已有的 `column_for_field_as`。P4 若走上游 `QueryResultWriter`，字符列可能写成 33、decimals 恒 0，可先登记差异；**M5 类型映射验收前必须让 charset 45 / 63 与 decimals 真正出现在 ColumnDefinition41 上**。
- **失败含义**：JDBC / BI 把 JSON 或定长字符列映射错。
- **来源**：裁决 Q5.3、Q10；MVP §6.5。
- **状态**：P4 可登记差异；M5 类型表验收前纳入门禁。

---

## 11. 不纳入 M5 / P9 总门禁的条目

这些编号不在 §5–§10 的 36 个 PQ-id 里，也不进入客户端探测 100% 分母。

| 编号 | 项 | 说明 | 来源 | 状态 |
| --- | --- | --- | --- | --- |
| PQ-M7-01 | DBeaver / BI：`SHOW VARIABLES LIKE`、`SHOW FULL COLUMNS`、`SHOW WARNINGS`、`SELECT CONNECTION_ID()`、`information_schema.*` | 设计明确放在 M7。`SHOW WARNINGS` 在 M5 用例思路里会跟在未知 `SET` 之后，可作为 M5 辅助断言，但不把完整 BI 清单绑进 P9 100%。 | MVP §6.7、§9 M7；测试计划 §2.10.1 | M7 |
| PQ-M7-02 | Connector/J `useServerPrepStmts=true`；Go `go-sql-driver/mysql` 默认服务端预处理 | M7 实现 `COM_STMT_*` 与二进制行协议。M5 签收前这些命令须回 1047（见 PQ-CM-06）。 | MVP §6.3、§6.7、§9 M7 | M7 |
| PQ-M7-03 | `information_schema` 完整验收 | 测试计划：按 M7 验收，M2 起可先做部分。 | 测试计划 G-12 | M7 |
| PQ-RES-01 | 1000 个空闲连接 RSS < 200MB | P9 工作包中的资源硬门禁，测量口径见裁决 Q7。不是探测语句。正式机型未到位时 E0 结果不能代替签收数字；测不了则记入验收记录，不阻塞 P4–P8 合入。 | 裁决 Q7；MVP §9 M5 | 资源门禁，非本清单 100% 计算 |

---

## 12. 评审已关闭的问题，以及仍待实网抓包 / 待补写的项

协议工程师 2026-11-27 评审已关闭原 §12 中关于冻结版本（含 26.10.0 对照）、`SELECT DATABASE()`、`SHOW PROCESSLIST` 列格式、`SET NAMES` / `SET character_set_results` 断言范围、默认多语句客户端、`COM_STMT_*` 用 1047、`@@max_allowed_packet` 拦截、`datafusion.*` SET 纳入 M5、以及 mysqlclient 库链接方案的问题。下列仍待完成，本次不编造、不抓包、不拉镜像：

1. P9 在本地镜像和冻结驱动就绪后，对 Connector/J 8.4.0 / 9.7.0 / 26.10.0 与 PyMySQL 1.2.4 做一次实网抓包，核对条件分支（例如默认 `getConnection()` 是否跳过 `SET NAMES`、PyMySQL 是否因 `SERVER_STATUS_AUTOCOMMIT` 发出 `SET AUTOCOMMIT = 0`），再把最终文本写进清单。
2. 在链接 8.4.13.1 的 mysqlclient 2.3.2 上实网抓包，冻结 PQ-MC-02 的逐字 SQL；若做 §3，再对 9.7.4.1 构建抓一次。写入精确期望后，PQ-MC-02 进入 100% 分母。
3. `mysql:8.4.13.1` / `mysql:9.7.4.1` 的镜像 digest，以及 mysqlclient 两套构建的 SONAME / 版本指纹，等首次本地拉取或编译后补写（见 `versions.md`）。
4. MySQL 9.x / 链 9.7.4.1 的 mysqlclient 能否只靠 AuthSwitch 连上：必须实测，不得预写结论。

---

## 13. 与裁决原文的关系

- **照抄并作为门禁纪律的**：Q6 的清单分工、单个协议 PR 只以单元和 `mysql_async` 集成为准出、真实客户端探测是 M5/P9 总门禁、环境默认 E0 + 本地 E3 公共镜像、9.x AuthSwitch 必须实测且不得预写结论。
- **写入探测 / 协议动作，并保持与裁决一致的**：握手插件与 AuthSwitch、错误码 1045、collation 45、capability、salt、`COM_FIELD_LIST` 不能把空 EOF 当最终交付、断连取消、多语句、未支持命令不得回 OK（M5 签收时 `COM_STMT_*` 统一 1047）、DATETIME / 浮点 / DATE 范围、逻辑类型与 ColumnDefinition。
- **主动未写入实现细节（避免越权）**：`password_sha1` 的 `*HEX` 编码、`Credential` 字段扩展、`Principal` 只保留用户名、opensrv 的 pin / fork 仓库名、`scripts/check-deps.sh` 与 `cargo deny`、分配器与 RSS 指纹算法。
- **主动未给出的结论**：MySQL 9.x 能否只靠 AuthSwitch 连上。
- **DataFusion `SET`**：已按评审纳入 M5 验收（PQ-CM-05 第 2 项），并在测试计划 5.1 对齐；其产品裁定原文不在本份协议裁决 Q1–Q12 里。

## 14. 修订记录

| 日期（Asia/Shanghai） | 版本 | 说明 |
| --- | --- | --- |
| 2026-11-27 | 1 | 测试经理按架构师 M5 协议定案起草，提交评审 |
| 2026-11-27 | 2 | 采纳协议与工程基础工程师 2026-11-27 评审：写入源码级逐字 SQL（非实网抓包）与已落地默认值；明确 100% 按 PQ-id 计及分母规则；关闭已确认项；保留抓包核对与 mysqlclient 逐字冻结为后续工作 |
