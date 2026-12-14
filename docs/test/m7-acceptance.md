---
title: M7 验收要点
lang: zh
status: review
owner: 测试经理
module: testing
doc_version: "1"
product_version: unreleased
milestone: m7
last_updated: 2026-12-14
---

# M7 兼容性补齐验收

验收依据为测试计划 [§4.4 M7](test-plan.md#m7-兼容性补齐)、§2.10.1 与 §2.10.5，性能门槛见[基准方案](benchmarks.md) §6.1 M7。写法参照 [M5 验收记录](m5-acceptance.md) 与 [M4 验收记录](m4-acceptance.md) 的状态定义。

本文首版基线为本地分支 `m7-alter-column-impl` 的 `01b74f2fb47ac2fe10c1c2fd1a799cf5d09bfeb3`。其父提交 `a8a5a609ad86a08550c2cee207365f08a22ac9dc` 之后只改了 `docs/user-guide/connect.md` 一行，实现与 `a8a5a60` 相同。本次修订的基线为本地分支 `m7-alter-parquet-e2e` 的 `76476525394802b4213463856d891b046514ffb9`，它在首版记录 `6179ecc` 之后新增 `crates/ferrolap-server/tests/m7_alter_parquet.rs`，并在 `ferrolap-server` 的测试依赖中加入工作区已固定的 `parquet`（`=59.3.3`，不是 pin 变更），没有改生产代码。本次再修订的基线为本地分支 `m7-alter-drop-compact` 的 `b4bd52a184d6268ab8eb90449c08f47d27726699`，它在上一版记录 `e09f02d` 之后只在 `crates/ferrolap-server/tests/m7_alter_parquet.rs` 与 `crates/ferrolap-session/src/alter_column_tests.rs` 各新增一条删除列后不重加再经 Compaction 的用例，没有改生产代码或验收记录。本次再修订的基线为本地分支 `m7-prepared-type-gaps` 的 `9931e8e65118d95c79e34d56261197bbb84d9006`，它在上一版记录 `6076543` 之后只新增 `tests/clients/prepared_type_probe_gaps/`，即 M7-03 所缺六种类型的本地补测记录，没有改生产代码或验收记录。本次再修订的基线为本地分支 `m7-bi-probe-rerun` 的 `3d40701b6fd84fe4cdeae5f9f68219c9db470bdd`，它在上一版记录 `6456d7a` 之后只新增 `tests/clients/bi_probe_replay_rerun/`，即 BI 探测语句回放的本地重跑记录，没有改生产代码、旧的 `tests/clients/bi_probe_replay/` 或验收记录。本次再修订的基线为本地分支 `m7-jdbc-prepared-rerun` 的 `3b13a82ce65866e32fc8d92d920375ad83e994ac`，它在上一版记录 `4277922` 之后只新增 `tests/clients/jdbc_prepared_probe_rerun/`，即 JDBC 预处理生命周期四条用例的本地重跑记录，没有改生产代码、旧的 `tests/clients/jdbc_prepared_probe/` 或验收记录。本次再修订的基线为本地分支 `m7-gui-smoke-status-rerun` 的 `812e3ea3776257404605a05d9d9336fce51ff221`，它在上一版记录 `c9901b4` 之后依次加入第一次 GUI 手工冒烟记录 `0c833fe`、兼容修复 `e8a17ed`、第一次 GUI 冒烟重跑记录 `d814918`、`SHOW TABLE STATUS` 实现 `3210d70` 与格式化提交 `c5bd2da`，以及再次重跑记录 `812e3ea`。本次只改本文，没有改 `tests/clients/gui_smoke/`、`tests/clients/gui_smoke_rerun/` 或 `tests/clients/gui_smoke_status_rerun/`。M7 的实现和客户端记录目前都只在本地分支上，尚未推送，也未合入 `main`。

本文是本地验收记录，**不是把本里程碑关闭**。本文未复跑 `cargo test`，未重跑任何客户端探测，也未运行基准。各客户端记录中写明「不是验收」或「不记为通过」的边界，本文引用时保留。

## 1. 记录约定

状态沿用 [M4 验收记录](m4-acceptance.md) §1 的定义：

| 状态 | 含义 |
| --- | --- |
| **通过** | 已在声明的环境上按标准执行完毕，结果满足条文，并留下证据。 |
| **部分完成** | 实现与部分用例已交付并有通过记录，但测试计划原文中的完整准出条件尚未全部取证。不得改写成已通过。 |
| **未跑** | 实现和用例已具备，或标准允许稍后跑，但本记录尚未执行。 |
| **受阻** | 按现有条件无法执行。受阻原因取 `前置未完成`、`缺环境`、`设计未决`、`实现未交付` 之一。 |

表格字段：`ID`、`要点`、`来源`、`状态`、`证据`、`受阻原因/依赖`、`备注`。

## 2. 逐条验收

测试计划 §4.4 M7 专项验收标准原文：

1. Go 驱动（默认配置）用例 **100% 通过**；DBeaver 探测语句回放 100% 成功，GUI 手工冒烟（连接、浏览库表、查看列、执行查询）通过。
2. JDBC `useServerPrepStmts=true` 下用例 100% 通过。
3. 二进制协议：§2.10.5 每种类型经 `COM_STMT_EXECUTE` 的参数绑定与结果解码各至少 1 条用例，100% 通过。
4. 若交付 `ALTER TABLE ADD/DROP COLUMN`：旧文件读出新列为 NULL、删除列不可见，跨 Compaction（若有）后仍正确。
5. 性能：相对 M6 基线，SF1 热几何平均回退 ≤ 5%（基准方案 §6.1 M7）。

| ID | 要点 | 来源 | 状态 | 证据 | 受阻原因/依赖 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| M7-01 | Go 驱动（默认配置）用例 100% 通过；DBeaver 探测语句回放 100% 成功；GUI 手工冒烟通过 | §4.4 M7 第 1 条、§2.10.1 | 通过 | Go：`tests/clients/go_prepared_probe/RESULTS.zh.md` 在基线 `17294a3` 上 7 通过 / 0 失败；`tests/clients/go_prepared_probe/CAPTURE.zh.md` 在 `78c70aa` 上抓包确认五次 SELECT Prepare 都走 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`，同为 7/7。BI 回放：`tests/clients/bi_probe_replay/RESULTS.zh.md` 及 `replay-8.4.0-results.json`、`replay-9.7.0-results.json`，Connector/J 8.4.0 与 9.7.0 各 9 条执行成功、0 条报错。BI 回放重跑：`tests/clients/bi_probe_replay_rerun/RESULTS.zh.md`、`CAPTURE.zh.md`、`replay-8.4.0-results.json`、`replay-9.7.0-results.json`、`metadata-8.4.0-results.json`、`metadata-9.7.0-results.json`，构建来源 `6456d7a`（`build-source-commit.txt`），提交于 `3d40701`，两版本仍各 9 条执行成功、0 条报错。GUI 冒烟：第一次 `tests/clients/gui_smoke/`，提交 `0c833fe`，连接成功，浏览库表、查看列、执行查询失败。第一次重跑 `tests/clients/gui_smoke_rerun/`，提交 `d814918`，连接、浏览库表、执行查询成功，查看列时三列显示，同一页表属性仍报 1235。再次重跑 `tests/clients/gui_smoke_status_rerun/`，提交 `812e3ea`，构建来源 `c5bd2da`，连接、浏览库表、查看列、执行查询四项都成功。 | — | 回放及其重跑都经 Connector/J 的 `Statement`（文本协议），**不是 DBeaver 本身**。§2.10.1 把这一项写成「探测语句回放（不驱动 GUI）」，因此经 Connector/J 回放这些语句可以对应回放这一部分；重跑记录仍写明「这是经 Connector/J 8.4.0 和 9.7.0 的 BI 探测语句回放重跑，不是 DBeaver 验收」。GUI 冒烟记录都写明不是验收结论，不把 M7-01 或 M7 写成通过。该边界限定的是冒烟记录本身不作验收结论。再次重跑在构建来源 `c5bd2da` 的服务端上，四项都干净成功。第 1 条原文的三部分都有通过证据，本条记为通过。本条通过不等于 M7 签收。详见 §3。 |
| M7-02 | JDBC `useServerPrepStmts=true` 下用例 100% 通过 | §4.4 M7 第 2 条、§2.10.1 | 通过 | `tests/clients/jdbc_prepared_probe/RESULTS.zh.md` 及 `probe-8.4.0-results.json`、`probe-9.7.0-results.json`：基线 `7a5ddce`，Connector/J 8.4.0 与 9.7.0 各 4 通过 / 0 失败；抓包两版本合计 PREPARE 8、EXECUTE 6、CLOSE 8，无 RESET。`tests/clients/prepared_type_probe_impl_retest/` 在 `98b78b4` 上以 `useServerPrepStmts=true` 重测类型矩阵，两版本均无抛错。生命周期重跑：`tests/clients/jdbc_prepared_probe_rerun/RESULTS.zh.md`、`CAPTURE.zh.md`、`probe-8.4.0-results.json`、`probe-9.7.0-results.json`、`prop-8.4.0.json`、`prop-9.7.0.json`，构建来源 `4277922`（`build-source-commit.txt`），提交于 `3b13a82`，两版本仍各 4 通过 / 0 失败。 | — | 第 2 条原文是「JDBC `useServerPrepStmts=true` 下用例 100% 通过」，§2.10.1 对应行的客户端是 Connector/J 8.x / 9.x。已执行的生命周期用例和类型矩阵用例全部通过，重跑在 `4277922` 构建的服务端上与旧记录一致。非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标、RESET 和「关闭后再执行」的服务端响应列在 §4.4 M7 的用例设计思路或此前的缺口说明中，第 2 条原文没有把它们写成准出条件。Connector/J 26.10.0 是非门禁对照。重跑记录写明不把 M7-02 或 M7 写成通过；这限定的是重跑本身不作验收结论，本条是否通过由本文按第 2 条原文判断。本条通过不等于 M7 签收。详见 §4。 |
| M7-03 | §2.10.5 每种类型经 `COM_STMT_EXECUTE` 的参数绑定与结果解码各至少 1 条，100% 通过 | §4.4 M7 第 3 条、§2.10.5 | 通过 | `tests/clients/prepared_type_probe_impl_retest/RESULTS.zh.md`、`CAPTURE.zh.md`、`probe-go-results.json`、`probe-jdbc-8.4.0-results.json`、`probe-jdbc-9.7.0-results.json`、`capture-summary.json`，基线 `98b78b4`（`build-source-commit.txt`）。缺类型补测：`tests/clients/prepared_type_probe_gaps/RESULTS.zh.md`、`CAPTURE.zh.md`、`probe-go-results.json`、`probe-jdbc-8.4.0-results.json`、`probe-jdbc-9.7.0-results.json`、`capture-summary.json`，构建来源 `6076543`（`build-source-commit.txt`），提交于 `9931e8e`。 | — | 重测覆盖 BOOLEAN、BIGINT、DOUBLE、DECIMAL、DATE、DATETIME、VARCHAR、VARBINARY、JSON；补测为 TINYINT、SMALLINT、INT、FLOAT、CHAR、STRING 补上单独用例，三端的参数绑定与结果解码均未抛错，抓包无服务端 ERR 包。两份记录都写明不是客户端验收；补测记录还写明不要把 M7-03 或 M7 写成通过。该边界指补测本身不作验收结论，本条是否通过由本文按第 3 条原文判断。本条通过不等于 M7 签收。逐类型见 §5。 |
| M7-04 | 若交付 `ALTER TABLE ADD/DROP COLUMN`：旧文件读出新列为 NULL、删除列不可见，跨 Compaction 后仍正确 | §4.4 M7 第 4 条、§2.10.3 | 通过 | 实现与测试在 `01b74f2`（`96fc54c` 实现，至 `a8a5a60` 补强测试）：`crates/ferrolap-session/src/alter_column_tests.rs`、`crates/ferrolap-server/tests/m7_alter_restart.rs`。`a8a5a60` 的官方检查记录为 `ALL_OFFICIAL_OK`（1201 通过、0 失败、14 忽略），其中 `alter_add_column_old_rows_read_null_and_drop_hides_values`、`alter_drop_then_readd_same_name_does_not_read_old_values`、`alter_survives_compaction`、`alter_history_survives_restart` 均 ok。Parquet 列存路径：`crates/ferrolap-server/tests/m7_alter_parquet.rs` 的 `alter_add_drop_readd_on_parquet_columnar` 与 `alter_survives_compaction_on_parquet_columnar`，在 `7647652` 的官方检查记录（`ALL_OFFICIAL_OK`，1203 通过、0 失败、14 忽略）中均 ok。删除后不重加再经 Compaction：Parquet 路径 `m7_alter_parquet.rs` 的 `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar`，内存路径 `alter_column_tests.rs` 的 `alter_drop_without_readd_stays_hidden_across_compaction`，在 `b4bd52a` 的官方检查记录（`ALL_OFFICIAL_OK`，1205 通过、0 失败、14 忽略）中均 ok。 | — | 裁定见 [`docs/design/decisions/2026-12-14-m7-alter-add-drop-column.md`](../design/decisions/2026-12-14-m7-alter-add-drop-column.md)。`01b74f2` 本身没有官方检查运行记录。首版记录时 ALTER 端到端用例都跑在内存列存引擎（Arrow IPC 文件）上；`7647652` 已补上经 `ferrolapd` 列存装配的 Parquet 路径端到端用例；`b4bd52a` 又在两条路径上补上删除列后不重加再经 Compaction 的用例。第 4 条的各项在 `ferrolapd` 使用的 Parquet 列存路径上均有通过的端到端用例，本条记为通过。Parquet 路径上仍没有 ALTER 后重启的用例，重启不在第 4 条原文之内。本条通过不等于 M7 签收。详见 §6。 |
| M7-05 | 相对 M6 基线，SF1 热几何平均回退 ≤ 5% | §4.4 M7 第 5 条、基准方案 §6.1 M7 | 未跑 | 本记录没有 SF1 热查询对照结果，也没有找到 M6 基线的测量记录。 | 正式性能环境尚无已批准的机器。 | 未为此申请或使用付费资源，未运行基准。 |

## 3. M7-01 Go 驱动与 DBeaver / BI 探测

**Go 驱动默认配置。** 探测程序 `tests/clients/go_prepared_probe/main.go`，驱动 `go-sql-driver/mysql` v1.9.2，DSN 未设置 `interpolateParams=true`，默认走服务端预处理。七条用例为：SELECT 无参数 Prepare / 执行 / Close、SELECT 带参数、PREPARE 结果列可见、EXECUTE 二进制结果行、关闭后再执行报错、BI 的 `SHOW WARNINGS`、BI 的 `information_schema.tables`，7/7 通过。抓包记录确认这些 Prepare 没有退化成 `COM_QUERY`。「关闭后再执行」只看到 database/sql 客户端侧的 `sql: statement is closed`，没有向服务端发送未知语句 ID。

边界：

- 探测基线 `17294a3`、抓包基线 `78c70aa` 早于预处理参数类型实现（`a8ea0b3` 至 `98b78b4`）。此后服务端预处理的参数绑定有改动；类型实现后的 Go 默认配置结果见第 3 条的重测（`98b78b4`）。
- Go 记录写明未做抓包的那一轮依据驱动默认配置推断，后续抓包轮补上了帧证据。
- JDBC 预处理探测记录写明「Go 驱动此前结论仍不是『默认配置已全部验收通过』」。
- 未测 `interpolateParams=true` 文本插值路径，未故意 Prepare 非 SELECT。

**BI 探测语句回放。** `tests/clients/bi_probe_replay/` 的基线为 `efb4af7`，经 Connector/J 8.4.0 与 9.7.0，`sslMode=DISABLED`，`useServerPrepStmts` 保持驱动默认（实际 `false`），用 `java.sql.Statement` 回放 9 条：`SHOW VARIABLES LIKE 'autocommit'`、`SHOW VARIABLES LIKE '%'`、`SHOW FULL COLUMNS FROM` 用户表与 `information_schema.columns`、`SHOW WARNINGS`（紧接未知 `SET`）、`SELECT CONNECTION_ID()`、`information_schema.schemata` / `tables` / `columns`。两版本都是 9 条执行成功、0 条报错。该记录只记录「执行成功」，不另行判定 BI 语义是否完全对齐。

该记录写明：**本记录是经 Connector/J 8.4.0 和 9.7.0 的 BI 探测语句回放，不是 DBeaver 本身**；**这不是 DBeaver 验收，DBeaver 未测，不记为通过**。本文保留这一边界。回放基线早于其后的 `information_schema` 与 `DatabaseMetaData` 相关改动，`01b74f2` 上没有重跑。这一缺口由下面的重跑补上。

**BI 探测语句回放重跑。** `tests/clients/bi_probe_replay_rerun/` 提交于 `3d40701`。构建来源为 `6456d7ae4346171c643a2c80847933e9a0bbfdf1`（`build-source-commit.txt`），`ferrolapd` 的 sha256 为 `8e2dc3dfcba9a9ad7640027ee8e4c4c06f5c8674a46f2e1c51297cc44eaeca28`。`BiProbeReplay.java` 与旧目录 `tests/clients/bi_probe_replay/BiProbeReplay.java` 逐字节相同。客户端为 Connector/J 8.4.0 与 9.7.0，连接串未写入 `useServerPrepStmts`，驱动默认值和连接后的实际值都是 `false`，执行方式是 `java.sql.Statement`。两个版本都是 9 条执行成功、0 条报错。与旧记录逐字段比较 `sql`、`ok`、`error`、`columns`、`columnTypes`、`rowCount`、`rows`、`extra`：8.4.0 的 9 条全部一致；9.7.0 只有 `SELECT CONNECTION_ID()` 不同，旧记录为 `2`，这次为 `3`。重跑记录把这一差异解释为：9.7.0 回放之前，8.4.0 的 DatabaseMetaData 程序在同一服务端上多开了一个连接。抓包中两个版本的命令都是 `COM_QUERY`，没有 `COM_STMT_*`，服务端 ERR 包 0。

本轮单独调用了 JDBC `DatabaseMetaData`：两个版本各 7 次调用都没有抛错，返回列和返回行在两版之间一致。重跑记录写明这只是记录，不代表 DBeaver 浏览库表已经验收。

重跑记录写明：**这是经 Connector/J 8.4.0 和 9.7.0 的 BI 探测语句回放重跑，不是 DBeaver 验收**；DBeaver 未安装，GUI 冒烟仍记为未测；**不把 M7-01 或 M7 写成通过**。本文保留这一边界。该边界限定的是重跑记录本身不作验收结论。本条是否通过由本文按第 1 条原文判断。

**GUI 手工冒烟。** 上一版记录写 GUI 冒烟未跑、DBeaver 未安装。其后已经用 DBeaver Community Edition 26.3.0 和 Connector/J 8.2.0 做了三次图形界面手工冒烟。旧回放记录列出的「JDBC `DatabaseMetaData` 接口未在该轮单独调用」已由 BI 回放重跑补上，但 DatabaseMetaData 调用不是 GUI 操作。

**第一次 GUI 手工冒烟。** `tests/clients/gui_smoke/` 提交于 `0c833fe1417c7a325f9c0004dcb0a9ca93dd9d0e`，父提交 `c9901b49b89013d727041087e04e18ef55fcd88d`。服务端复用从 `4277922` 构建的二进制，监听 `127.0.0.1:19081`。连接成功。浏览库表失败：展开 `Tables` 时日志记录 `SQL Error [1235] [42000]: statement is not implemented in the M2 session`，表列表显示 `No items`，`orders` 没有出现。查看列失败：导航树里没有表，随后在 SQL 编辑器查询 `information_schema.COLUMNS`，DBeaver 追加了 `LIMIT 0, 200`，界面返回 `SQL Error [1064] [42000]`，解析错误指向逗号。执行查询失败：`SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id` 同样被追加 `LIMIT 0, 200`，返回同一类 1064。该记录写明这是本地 GUI 冒烟记录，不是验收结论，**不把 M7-01 或 M7 写成通过**。只读评审认为记录如实，并写明冒烟本身没有通过。本文保留这一边界。

**兼容修复。** `e8a17ed4a9e64670fc40cfb58c2e30fa0cc1b6f0` 修复逗号 `LIMIT` 与 `SHOW TABLES FROM/FULL`。只读评审通过，并说明这是实现修复，不是冒烟重跑，DBeaver 没有在这个提交上重跑，因此该评审不把 M7-01 或 M7 判为通过。

**第一次重跑。** `tests/clients/gui_smoke_rerun/` 提交于 `d81491848d70b96d3a255b25ae2c060341493752`，父提交 `e8a17ed`。服务端是 `e8a17ed` 的官方检查构建，监听 `127.0.0.1:19082`。连接成功，对话框显示 `Connected (1830 ms)`。浏览库表成功，`Tables` 下列出 `orders`。执行查询成功，返回 `1`、`a`、`1.5` 和 `2`、`b`、`2.25`，没有再追加 `LIMIT 0, 200`。查看列时从导航树打开 `orders` 的 Properties → Columns，三列 `id`、`label`、`amount` 显示出来，但打开该页时弹出 `statement is not implemented in the M2 session`，Description 仍显示 `SQL Error [1235] [42000]: statement is not implemented in the M2 session`。日志把这次失败归到读取表属性，不是列列表为空。该记录把查看列写成「列已显示，同时有错误」，并写明不是验收结论，**不把 M7-01 或 M7 写成通过**。只读评审认为记录如实，并写明冒烟不是四项全部干净成功。本文保留这一边界。

**`SHOW TABLE STATUS` 实现。** `c5bd2da5dd3b176f3148b23ea5fe7e43bcb4c238` 实现 `SHOW TABLE STATUS`，供图形客户端读取表属性。只读评审通过，并说明这是实现修复，不是冒烟重跑，DBeaver 没有在这个提交上重跑，因此该评审不把 M7-01 或 M7 判为通过。

**再次重跑。** `tests/clients/gui_smoke_status_rerun/` 提交于 `812e3ea3776257404605a05d9d9336fce51ff221`，父提交 `c5bd2da`。服务端是 `c5bd2da` 的官方检查构建，二进制和运行中进程的 sha256 都是 `3190e356779d38633872a940af4e77c22b739571b1a8ee6fe8446a02e67e4614`，监听 `127.0.0.1:19083`。DBeaver Community Edition 26.3.0，Connector/J 8.2.0。

- 连接成功。对话框显示 `Connected (2108 ms)`，`Server: MySQL 8.0.33-ferrolap`。
- 浏览库表成功。导航树 `m7_gui_smoke` → `Tables` 下列出 `orders`，没有错误对话框。
- 查看列成功。从导航树打开 `orders` 的 Properties → Columns，三列显示为 `id` INT、`label` VARCHAR(20)、`amount` DECIMAL(10,2)。没有错误对话框。同一页的 Description 为空，没有再出现 1235 / 42000 `statement is not implemented in the M2 session`。Engine、Charset、Collation 为空，Auto Increment 为 `0`。
- 执行查询成功。`SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id` 返回 `1`、`a`、`1.5` 和 `2`、`b`、`2.25`，状态为 `2 row(s) fetched`，没有追加 `LIMIT 0, 200`。

连接初始化日志仍有 `Error reading SQL keywords: table 'information_schema.KEYWORDS' not found`，以及 `Error reading plugins information`，后者错误文本是 `statement is not implemented in the M2 session`。这些没有出现在四项界面的错误对话框里，也没有阻止连接或列出 `orders`。该记录写明这是本地 GUI 冒烟再次重跑，不是验收结论，**不把 M7-01 或 M7 写成通过**。只读评审认为记录如实，同时写明这次冒烟本身四项都干净成功，并写明记录通过和这次四项成功都不把 M7-01 或 M7 判为通过。本文保留这一边界。该边界限定的是冒烟记录和记录评审本身不作验收结论。本条是否通过由本文按第 1 条原文判断。

**按第 1 条原文的判断。** 第 1 条是：「Go 驱动（默认配置）用例 **100% 通过**；DBeaver 探测语句回放 100% 成功，GUI 手工冒烟（连接、浏览库表、查看列、执行查询）通过。」

- Go 驱动默认配置：原探测 7/7 通过。探测基线早于预处理参数类型实现；类型实现后的 Go 默认配置在 `98b78b4` 的重测和 `9931e8e` 的补测中未抛错。`98b78b4` 到 `812e3ea` 之间 `crates/ferrolap-protocol-mysql` 没有改动。这一部分有通过记录。
- DBeaver 探测语句回放：§2.10.1 的客户端表把这一项写成「探测语句回放（不驱动 GUI）」，语句包括 `SHOW VARIABLES LIKE`、`SHOW FULL COLUMNS`、`SHOW WARNINGS`、`CONNECTION_ID()`、`information_schema.*`。重跑在构建来源 `6456d7a` 上经 Connector/J 回放了这 9 条，两版本都是 9 条执行成功、0 条报错。回放不是由 DBeaver 进程发出的，但该项的写法是回放语句、不驱动 GUI，因此不把「不是 DBeaver 本身」单独作为本条不能通过的理由。旧回放基线偏早、其后没有重跑的缺口，已由这次重跑补上。
- GUI 手工冒烟：第 1 条把「GUI 手工冒烟（连接、浏览库表、查看列、执行查询）通过」与回放并列写出。第一次冒烟已跑但失败，连接成功，浏览库表、查看列、执行查询失败。第一次重跑仍不是四项全部干净成功，查看列时同一页表属性报 1235。再次重跑在构建来源 `c5bd2da` 上，连接、浏览库表、查看列、执行查询四项都成功：连接成功；`orders` 列出；从导航树打开的列视图显示 `id`、`label`、`amount`，同一页没有再出现 1235；查询返回两行。日志中的 keywords 和 plugins 错误没有出现在这四项的错误对话框里，第 1 条原文也没有把它们列为这一项的步骤。冒烟记录写明「不是验收结论」，这不使已经干净成功的四项重新变成未通过。

因此 M7-01 记为通过。第 1 条原文的三部分——Go 驱动默认配置用例 100% 通过、DBeaver 探测语句回放 100% 成功、GUI 手工冒烟（连接、浏览库表、查看列、执行查询）通过——都有通过证据。本条通过不等于 M7 签收。

## 4. M7-02 JDBC `useServerPrepStmts=true`

`tests/clients/jdbc_prepared_probe/` 在基线 `7a5ddce` 上，连接串为 `sslMode=DISABLED&useServerPrepStmts=true&readOnlyPropagatesToServer=false`。Connector/J 8.4.0 与 9.7.0 各四条用例：SELECT 无参数、SELECT 带参数、PREPARE 结果列可见、关闭后再执行报错，各 4 通过 / 0 失败。抓包显示每个版本各 4 次 PREPARE、3 次 EXECUTE、4 次 CLOSE，PREPARE 响应的结果列数与 SQL 一致。

类型实现后的重测 `tests/clients/prepared_type_probe_impl_retest/`（基线 `98b78b4`）同样在 `useServerPrepStmts=true` 下运行，两版本的参数绑定、结果解码与 `setNull(INTEGER)` 隔离重测均无抛错，见 §5。

**生命周期重跑。** `tests/clients/jdbc_prepared_probe_rerun/` 提交于 `3b13a82`。构建来源为 `4277922feecbb7c9c5e6a9d1ecf72cfbc8782dcc`（`build-source-commit.txt`），`ferrolapd` 的 sha256 为 `306f074c7437fa04f46646861dd9dbf0da2d64eecbbbd55fb938662ad234505d`。`PreparedProbe.java` 与旧目录 `tests/clients/jdbc_prepared_probe/PreparedProbe.java` 逐字节相同。客户端为 Connector/J 8.4.0 与 9.7.0，连接串写入了 `useServerPrepStmts=true`，驱动默认值是 `false`，连接后实际值是 `true`。两个版本都是 4 通过 / 0 失败。与旧记录逐字段比较，每个版本 22 个叶子字段，只有 `url` 不同，差别只是代理端口。抓包中每个版本的探测连接为 PREPARE 4、EXECUTE 3、CLOSE 4，没有 RESET，服务端 ERR 包 0。第四条在 `COM_STMT_CLOSE` 之后没有 `COM_STMT_EXECUTE`，「关闭后再执行」仍然只是客户端拦截。

附加记录，不是这四条用例本身：对从未 prepare 过的 statement id 9999，以及对 CLOSE 之后的 statement id 1 发 `COM_STMT_EXECUTE`，服务端都返回 1047 / `08S01` / `Unknown command`，之后 `SELECT 1` 正常返回，连接仍可用。`crates/ferrolap-protocol-mysql/tests/mysql_auth.rs` 的 `登录后未支持的命令返回_1047_且连接仍可用` 对「未知编号的 COM_STMT_EXECUTE」断言同一组错误。重跑记录写明不据此判定缺陷。

重跑记录写明这是本地重跑，不是客户端验收，**不把 M7-02 或 M7 写成通过**。本文保留这一边界。该边界限定的是重跑记录本身不作验收结论。本条是否通过由本文按第 2 条原文判断。这一轮没有做非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标、`COM_STMT_RESET`，也没有测 Connector/J 26.10.0。

此前记录的缺口：

- 用例只覆盖 SELECT 预处理的生命周期与类型矩阵，未覆盖非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标。
- 「关闭后再执行」只看到客户端拦截，未验证服务端对未知语句 ID 的响应。附加记录已单独看到服务端对未知和已关闭 statement id 的响应，但那不是生命周期用例本身，第四条用例仍是客户端拦截。
- Connector/J 26.10.0 未测。
- 探测基线 `7a5ddce` 早于参数类型实现。生命周期重跑的构建来源是 `4277922`，这一处由重跑补上。类型矩阵在 `98b78b4` 重测；`98b78b4` 到 `3b13a82` 之间，`crates/ferrolap-protocol-mysql` 没有改动。

**按第 2 条原文的判断。** 第 2 条是：「JDBC `useServerPrepStmts=true` 下用例 100% 通过。」§2.10.1 对应行是 Connector/J 8.x / 9.x、`useServerPrepStmts=true`，验收口径为「预处理语句用例 100% 通过」。

- 已执行的用例：生命周期四条在旧探测和 `4277922` 上的重跑中，8.4.0 与 9.7.0 都是 4 通过 / 0 失败，抓包确认走 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`。类型矩阵在 `98b78b4` 的重测和其后的缺类型补测中，两版本在 `useServerPrepStmts=true` 下均未抛错。没有失败用例。
- 用例设计思路中的生命周期项：预处理语句生命周期列出 PREPARE → 多次 EXECUTE → RESET → CLOSE、未 PREPARE 直接 EXECUTE、CLOSE 后 EXECUTE、参数个数不匹配、NULL 参数等。这些写在「用例设计思路」里，第 2 条原文没有把它们写成准出条件，因此不把未单独执行的 RESET、未 PREPARE 直接 EXECUTE、或关闭后由服务端响应的执行，当作本条不能通过的理由。非 SELECT 的 Prepare 和游标也不在第 2 条原文中。`COM_STMT_SEND_LONG_DATA` 在 §2.10.2 中属于返回 1047 的命令，也不是第 2 条的准出条件。`COM_STMT_RESET` 仍返回 1047，见 §8，本文不据此改判本条，也不涉及 opensrv 固定版本。
- Connector/J 26.10.0：§2.10.1 写明它是非门禁对照，不替代 9.7.0，不计入探测 100% 分母。未测它不阻止本条通过。
- 「关闭后再执行」仍是客户端拦截。附加记录显示服务端对未知或已关闭 statement id 返回 1047 / `08S01`。重跑记录不据此判定缺陷，第 2 条原文也没有规定这一响应。

因此 M7-02 记为通过。通过只表示第 2 条原文下已执行的用例全部通过，不表示 Connector/J 已全部验收，也不等于 M7 签收。

## 5. M7-03 二进制协议逐类型

§2.10.5 中「协议二进制」列为 M7 的类型行：BOOLEAN；TINYINT / SMALLINT / INT / BIGINT；FLOAT / DOUBLE；DECIMAL(p,s)；DATE；DATETIME；CHAR / VARCHAR / STRING；VARBINARY；JSON。重测建表为 `id INT, b BOOLEAN, i BIGINT, f DOUBLE, d DECIMAL(10,2), dt DATE, ts DATETIME, s VARCHAR(64), vb VARBINARY, j JSON`。客户端为 Go 驱动默认配置、Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）。抓包合计 PREPARE 75、EXECUTE 75、CLOSE 75、RESET 0。

下表先记录 `98b78b4` 上的重测，「说明」列补记 `9931e8e` 提交的缺类型补测。

| §2.10.5 类型行 | 探测所用列 | 参数绑定 | 结果解码 | 说明 |
| --- | --- | --- | --- | --- |
| BOOLEAN | `b BOOLEAN` | 有：三端 TINY `0x01`，成功 | 有：三端成功（Go 见 TINYINT / 1，Connector/J 见 BIT / true） | — |
| TINYINT / SMALLINT / INT / BIGINT | `i BIGINT` | 有（BIGINT）：三端 LONGLONG，成功 | 有（BIGINT）：三端成功；另有 `SELECT CAST(NULL AS INT)` 的 NULL 结果 | 重测时 TINYINT、SMALLINT、INT 没有非 NULL 的单独用例；补测已在 `t TINYINT`、`s SMALLINT`、`i INT` 上补上，三端成功 |
| FLOAT / DOUBLE | `f DOUBLE` | 有（DOUBLE）：三端 DOUBLE `0x05`，成功 | 有（DOUBLE）：三端成功 | 重测时 FLOAT 没有单独用例，抓包未见 FLOAT `0x04` 参数；补测已在 `f FLOAT` 上补上，Connector/J 两版以 FLOAT `0x04` 绑定，三端成功 |
| DECIMAL(p,s) | `d DECIMAL(10,2)` | 有：Go 发 STRING 文本，Connector/J 发 NEWDECIMAL，成功 | 有：三端成功 | 只测 `DECIMAL(10,2)` |
| DATE | `dt DATE` | 有：Connector/J 原生 DATE `0x0a` 成功；Go 的 `time.Time` 以 STRING 发出，成功 | 有：三端成功 | Go 参数路径不是原生 DATE |
| DATETIME | `ts DATETIME` | 有：Connector/J 原生 TIMESTAMP `0x07` 成功；Go 以 STRING 发出，成功 | 有：三端成功 | Go 参数路径不是原生 DATETIME |
| CHAR / VARCHAR / STRING | `s VARCHAR(64)` | 有（VARCHAR）：三端字符串成功，UTF-8 字节成功 | 有（VARCHAR）：三端成功 | 重测时 CHAR、STRING 没有单独用例；补测已在 `c CHAR(8)`、`str STRING` 上补上，三端成功 |
| VARBINARY | `vb VARBINARY` | 有：三端非 UTF-8 `0x00FF` 成功 | 有：三端原样返回 `0x00FF` | — |
| JSON | `j JSON` | 有：三端 UTF-8 JSON 文本成功 | 有：三端成功 | — |

NULL 参数：Go 的 `nil` 成功；Connector/J 8.4.0 与 9.7.0 的 `setNull(INTEGER)` 隔离重测都抓到 EXECUTE 载荷 `170100000000010000000100`，返回空行，之后连接仍可用，不再出现 08S01。

上一版结论：已探测的用例全部成功，但按「每种类型」逐一取证时，TINYINT、SMALLINT、INT、FLOAT、CHAR、STRING 缺单独的参数绑定与结果解码用例；类型行内以 BIGINT、DOUBLE、VARCHAR 代表。加上该记录写明不是客户端验收，本条当时记为部分完成。该重测基线 `98b78b4` 之后到 `01b74f2`，`crates/ferrolap-protocol-mysql` 没有改动。

**缺类型补测（`9931e8e`）。** `tests/clients/prepared_type_probe_gaps/` 在上一版记录之后补测上述六种类型。构建来源为 `6076543`（`build-source-commit.txt`），`ferrolapd` 的 sha256 为 `f3a3c2dc…5e5c`。客户端与重测相同：Go 驱动默认配置（`interpolateParams` 默认 false），Connector/J 8.4.0 与 9.7.0，`useServerPrepStmts=true`。新建表 `m7_prep_type_gaps.typed_gaps`：`id INT, t TINYINT, s SMALLINT, i INT, f FLOAT, c CHAR(8), str STRING`，插入一行 `(1, 7, 300, 100000, 1.5, 'abcdefgh', 'string-val')`。三端各 17 条用例：参数绑定 10 条、结果解码 7 条（六种类型各一条，加一条六列同时读取）。抓包合计 PREPARE 51、EXECUTE 51、CLOSE 51、RESET 0，服务端 ERR 包 0；51 次 EXECUTE 的响应各有一个以 `0x00` 开头的二进制结果行。三端所有用例均未抛错，返回值与独立解码的抓包一致。

参数绑定（以抓包中 `COM_STMT_EXECUTE` 的参数类型字节为准）：

| 列 | Go 发出的参数类型 | Connector/J 8.4.0 与 9.7.0 发出的参数类型 | 返回 |
| --- | --- | --- | --- |
| `t TINYINT` | int8、int64 均为 LONGLONG `0x08` | `setByte` 为 TINY `0x01`，`setInt` 为 LONG `0x03` | 三端 `ids=[1]` |
| `s SMALLINT` | int16、int64 均为 LONGLONG `0x08` | `setShort` 为 SHORT `0x02`，`setInt` 为 LONG `0x03` | 三端 `ids=[1]` |
| `i INT` | int32、int64 均为 LONGLONG `0x08` | `setInt` 为 LONG `0x03`，`setLong` 为 LONGLONG `0x08` | 三端 `ids=[1]` |
| `f FLOAT` | float32、float64 均为 DOUBLE `0x05` | `setFloat` 为 FLOAT `0x04`，`setDouble` 为 DOUBLE `0x05` | 三端 `ids=[1]` |
| `c CHAR(8)` | STRING `0xfe` | `setString` 为 VAR_STRING `0xfd` | 三端 `ids=[1]` |
| `str STRING` | STRING `0xfe` | `setString` 为 VAR_STRING `0xfd` | 三端 `ids=[1]` |

结果解码（`SELECT <列> FROM typed_gaps WHERE id = ?`，参数为 `id` 1）：

| 列 | PREPARE 结果列协议类型 | Go 看到的类型与值 | Connector/J 两版看到的类型与值 |
| --- | --- | --- | --- |
| `t TINYINT` | TINY `0x01` | TINYINT / int64，7 | TINYINT / Integer，7 |
| `s SMALLINT` | SHORT `0x02` | SMALLINT / int64，300 | SMALLINT / Integer，300 |
| `i INT` | LONG `0x03` | INT / int64，100000 | INT / Integer，100000 |
| `f FLOAT` | FLOAT `0x04` | FLOAT / float32，1.5 | FLOAT / Float，1.5 |
| `c CHAR(8)` | VAR_STRING `0xfd`（charset 45，长度 32） | VARCHAR / `[]uint8`，`abcdefgh` | VARCHAR / String，`abcdefgh` |
| `str STRING` | VAR_STRING `0xfd`（charset 45，长度 65535） | VARCHAR / `[]uint8`，`string-val` | VARCHAR / String，`string-val` |

六列同时读取的二进制结果行为 `7, 300, 100000, 1.5, abcdefgh, string-val`，三端一致。CHAR 与 STRING 在协议上都是 VAR_STRING，客户端类型名都是 VARCHAR；STRING 列按长度 65535 报告。

**判定。** 测试计划 §4.4 M7 第 3 条原文：「二进制协议：§2.10.5 每种类型经 `COM_STMT_EXECUTE` 的参数绑定与结果解码各至少 1 条用例，100% 通过。」§2.10.5 中「协议二进制」列为 M7 的类型为 BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、FLOAT、DOUBLE、DECIMAL(p,s)、DATE、DATETIME、CHAR、VARCHAR、STRING、VARBINARY、JSON。`98b78b4` 的重测已为 BOOLEAN、BIGINT、DOUBLE、DECIMAL、DATE、DATETIME、VARCHAR、VARBINARY、JSON 留下通过的参数绑定与结果解码用例；`9931e8e` 的补测为 TINYINT、SMALLINT、INT、FLOAT、CHAR、STRING 留下通过的参数绑定与结果解码用例。两者合起来，§2.10.5 的每种类型都至少有 1 条经 `COM_STMT_EXECUTE` 的参数绑定用例和 1 条结果解码用例，且全部通过。`98b78b4` 之后到 `9931e8e`，`crates/ferrolap-protocol-mysql` 没有改动；补测的构建来源 `6076543` 与重测之间的差异是 ALTER TABLE ADD/DROP COLUMN 及其测试和文档。

以下几点不妨碍按第 3 条原文判定：

- Go 的非原生参数类型字节：Go 对 TINYINT、SMALLINT、INT 列都发 LONGLONG `0x08`，对 FLOAT 列发 DOUBLE `0x05`。第 3 条要求的是每种类型各有经 `COM_STMT_EXECUTE` 的参数绑定用例并通过，没有要求参数必须使用该列的原生协议类型字节。裁定 [`docs/design/decisions/2026-12-14-m7-prepared-parameter-types.md`](../design/decisions/2026-12-14-m7-prepared-parameter-types.md) 把 TINYINT / SMALLINT / INT / BIGINT 的整数类型字节归入现有 `Int64`，并写明 Go 以 STRING 发出的日期路径可接受，不要求 Go 改发原生类型。同一类型上，Connector/J 已以 TINY `0x01`、SHORT `0x02`、LONG `0x03`、FLOAT `0x04` 原生绑定并通过。
- CHAR 与 STRING 没有专用协议类型：两者的结果列与 VARCHAR 同为 VAR_STRING，参数也以字符串类型字节（STRING `0xfe` 或 VAR_STRING `0xfd`）到达。§2.10.5 本身把 CHAR / VARCHAR / STRING 的 MySQL 列类型都写为 `VAR_STRING`，裁定把字符串类型字节归入现有 `Utf8`。补测分别对 `CHAR(8)` 列和 `STRING` 列执行了参数绑定与结果解码，返回值正确，满足第 3 条对这两种类型的要求。
- 代表性单值：补测每种类型只用一个代表值（7、300、100000、1.5、`abcdefgh`、`string-val`），没有 NULL 参数，也没有 §2.10.5「边界用例要点」中的最小/最大值等。第 3 条原文只要求各至少 1 条用例；参数类型边界列在 §4.4 M7 的「用例设计思路」中，不是第 3 条的准出条件。NULL 参数已在 `98b78b4` 的重测中覆盖：Go 的 `nil` 与 Connector/J 两版的 `setNull(INTEGER)` 均成功。
- 补测写明是本地补测、不是客户端验收，并写明「不要把 M7-03 或 M7 写成通过」：这限定的是补测记录本身不作验收结论，也不把 Go 驱动、Connector/J 或图形客户端记为验收通过，对应 M7-01 与 M7-02 的客户端范围。第 3 条考察的是二进制协议逐类型的参数绑定与结果解码，补测留下的抓包与结果可以作为该条的证据。本文引用时保留这一边界，是否通过由本文按第 3 条原文判断。
- 探测程序只记录是否抛错与返回值，不在进程内断言期望值；本轮三端返回值与独立解码的抓包结果一致，不影响判定。

因此本条由部分完成改为通过。本条通过不表示 Go 驱动、Connector/J 或图形客户端已验收，也不表示 M7 签收或关闭。

## 6. M7-04 `ALTER TABLE ADD/DROP COLUMN`

裁定 [`docs/design/decisions/2026-12-14-m7-alter-add-drop-column.md`](../design/decisions/2026-12-14-m7-alter-add-drop-column.md) 决定 M7 交付这一可选项，只改元数据。

| 条文 | 用例 | 覆盖内容 |
| --- | --- | --- |
| 旧文件读出新列为 NULL | `alter_add_column_old_rows_read_null_and_drop_hides_values` | 插入旧行后 `ADD COLUMN Extra INT`，旧行的 `Extra` 为 NULL |
| 删除列不可见 | 同上；`alter_history_survives_restart` | `DROP COLUMN Extra` 后 `SELECT *` 不含 `Extra`；重启测试中删除且不重加的 `Gone` 在关闭前与重启后都不可见，重启后 `SELECT Gone` 报列不存在 |
| 删除后重加同名列不读旧值 | `alter_drop_then_readd_same_name_does_not_read_old_values`；重启测试 | 重加的 `Score` 全为 NULL |
| 跨 Compaction 后仍正确 | `alter_survives_compaction`（删除后重加同名列）；`alter_drop_without_readd_stays_hidden_across_compaction`（删除后不重加）；Parquet 路径上为 `alter_survives_compaction_on_parquet_columnar` 与 `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar` | `ADMIN COMPACT TABLE` 真正启动并替换掉带 `Extra` 旧值（50/51/52）的 3 个输入文件，输出沿用该组 `schema_version`；Compaction 后重加的 `Extra` 全为 NULL。不重加的两条用例在删除前直接读出这 3 个输入文件中的 `Extra` 旧值 50/51/52，Compaction 替换这些文件后，`SELECT *` 不含 `Extra`，`SELECT Extra` 报列不存在（`ColumnNotFound`） |
| 重启后历史 schema 仍在 | `alter_history_survives_restart` | 持久 redb 与本地对象存储，关闭重开后版本 0、版本 1 的历史 schema 仍在 |

其他用例：`alter_add_drop_basic_and_case_insensitive_conflict`、`alter_first_after_and_if_exists`、`alter_rejects_drop_key_hash_pk_and_last_column`、`alter_concurrent_insert_still_commits`（含 PREPARE 列集合）、`alter_writes_historical_schema`、`alter_show_columns_reflects_current_schema`、`alter_rejects_unsupported_forms`；`tests/sqllogictest/unsupported/planned_phases.slt` 中 ADD/DROP COLUMN 改为成功，其余 `ALTER TABLE` 仍报不支持。

**存储路径。** `alter_column_tests.rs` 的用例使用 `Engine::open()` 或内存元数据加内存对象存储，重启测试使用持久 redb 与本地对象存储，但两者的表格式都是 `MemEngine::column`，数据文件为 Arrow IPC。`ferrolapd` 装配的是 `ColumnarFormat`（Parquet）。首版记录时，Parquet 路径的证据只有扫描适配器测试：`build_parquet_exec_fills_missing_nullable_column_with_null`、`field_id_adapter::tests::missing_non_nullable_column_rewrites_to_null_literal` 等，以及列存 Compaction 按历史 schema 和 field id 对齐的实现改动（`crates/ferrolap-storage-columnar/src/compaction.rs`）。

**Parquet 列存路径的端到端用例。** `5b30da5` 至 `7647652` 新增 `crates/ferrolap-server/tests/m7_alter_parquet.rs`，当时含两个用例；`b4bd52a` 又新增第三个用例 `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar`，现共三个用例：

- 三个用例都通过 `ferrolap_server::run_with(Some(config))` 启动，配置为 `backend = "local"` 加 `data_dir`。带配置文件时，该入口经 `assemble_persistent` 调用 `open_columnar_engine_with_ops`，使用 `ColumnarFormat`，并设置 `parquet_scan: Some(ParquetScan { build: build_parquet_exec })`（`crates/ferrolap-server/src/lib.rs`），即 `ferrolapd` 的列存生产装配，元数据为持久 redb。三个用例都断言 `server.reads_parquet_directly()`，该函数等价于 `parquet_scan.is_some()`。SQL 经内嵌会话执行，不经 MySQL 协议。
- 数据文件断言为 Parquet：路径以 `.parquet` 结尾，前 4 字节为 `PAR1`。
- `alter_add_drop_readd_on_parquet_columnar`：插入旧行 `(1, 'old')` 后 `ADD COLUMN Extra INT`，`SELECT Id, Extra` 得 `(1, NULL)`；再插入 `(2, 'mid', 99)`，得 `(1, NULL)`、`(2, 99)`。`DROP COLUMN Extra` 后 `SELECT *` 的 schema 不含 `Extra`。重加 `Extra` 后断言其 `ColumnId` 大于 3（不复用旧 field id），`SELECT Id, Extra` 两行的 `Extra` 均为 NULL，不读出删除前写入的 99。
- `alter_survives_compaction_on_parquet_columnar`：`schema_version` 0 写入 1 个文件；`ADD COLUMN Extra` 后 `schema_version` 为 1，期间写入 3 个文件，`Extra` 分别为 50、51、52，删除前查询能读到这些值。随后在 DROP 之前，用 `parquet` 直接读取这 3 个 `schema_version` 1 的 Parquet 输入文件，断言其中 `Extra` 列的值合起来为 `[50, 51, 52]`。然后 `DROP COLUMN Extra`、重加 `Extra`，执行 `ADMIN COMPACT TABLE T`，断言返回 `STARTED`，等待这 3 个输入文件全部被替换；`schema_version` 0 的文件保留，合并输出 1 个文件并沿用 `schema_version` 1，Compaction 后共 2 个文件，且都是 Parquet。最后 `SELECT Id, Extra` 四行的 `Extra` 全为 NULL，旧值 50/51/52 没有出现在重加的同名列。
- `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar`（`b4bd52a` 新增）：与上一用例同样构造 1 个 `schema_version` 0 的文件和 3 个 `schema_version` 1、带 `Extra` 旧值 50、51、52 的文件，4 个文件都断言为 Parquet；删除前 `SELECT Id, Extra` 能读到这些值，并用 `parquet` 直接读取这 3 个输入文件，断言其中 `Extra` 列的值合起来为 `[50, 51, 52]`。然后只执行 `DROP COLUMN Extra`，不重加，并断言表元数据不含 `Extra`。执行 `ADMIN COMPACT TABLE T`，断言返回 `STARTED`，等待这 3 个输入文件全部被替换；随后断言它们已不在快照中，`schema_version` 0 的文件保留，有新的输出文件，文件数减少，剩余文件都是 Parquet。该用例不断言输出文件的个数和 `schema_version`。Compaction 后 `SELECT *` 的 schema 恰为 `Id`、`Name`，不含 `Extra`，四行数据保持为 `(1, 'v0')`、`(2, 'x')`、`(3, 'x')`、`(4, 'x')`；`SELECT Extra FROM T` 失败，错误类型为 `ColumnNotFound`。
- 内存路径对应的 `alter_drop_without_readd_stays_hidden_across_compaction`（`b4bd52a` 新增，`crates/ferrolap-session/src/alter_column_tests.rs`）使用 `MemEngine::column`（Arrow IPC 文件），表只有 `Id` 一列。它同样在删除前直接读取 3 个输入文件，确认 `Extra` 旧值合起来为 `[50, 51, 52]`；删除 `Extra` 后不重加，`ADMIN COMPACT TABLE T` 返回 `STARTED`，等待 Compaction 结束且这 3 个输入文件被替换；Compaction 后 `SELECT *` 的 schema 恰为 `Id`，`Id` 为 1 至 4，`SELECT Extra FROM T` 失败且错误类型为 `ColumnNotFound`。

**判定。** 测试计划 §4.4 M7 第 4 条要求：旧文件读出新列为 NULL、删除列不可见，跨 Compaction（若有）后仍正确。「旧文件读出新列为 NULL」在 Parquet 路径上由 `alter_add_drop_readd_on_parquet_columnar` 覆盖：插入旧行后 `ADD COLUMN Extra`，旧行的 `Extra` 为 NULL；两个 Compaction 用例在删除前也读到 `schema_version` 0 旧行的 `Extra` 为 NULL。「删除列不可见」在 Parquet 路径上由同一用例覆盖：`DROP COLUMN Extra` 后 `SELECT *` 的 schema 不含 `Extra`。跨 Compaction：删除后重加同名列的场景由 `alter_survives_compaction_on_parquet_columnar` 覆盖，Compaction 替换含旧值的输入文件后，重加的 `Extra` 全为 NULL；删除后不重加的场景由 `b4bd52a` 新增的 `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar` 覆盖，Compaction 替换含旧值的输入文件后，`Extra` 仍不可见，直接查询报 `ColumnNotFound`。内存路径上两种场景分别由 `alter_survives_compaction` 与 `alter_drop_without_readd_stays_hidden_across_compaction` 覆盖。上一版记录指出的缺口是两条路径的跨 Compaction 用例都只覆盖删除后重加同名列；`b4bd52a` 已补上这一缺口。这些 Compaction 用例只合并 `schema_version` 1、在 `Extra` 存在期间写入的 3 个文件，`schema_version` 0、在 `ADD COLUMN` 之前写入的单个文件不参与合并；Compaction 之后该旧文件中的行仍读出为 NULL（重加场景），或仍不显示已删除列（不重加场景）。Parquet 路径上的 ALTER 后重启仍没有用例，重启后历史 schema 的证据仍来自内存列存引擎上的 `alter_history_survives_restart`；重启不在第 4 条原文之内，不妨碍本条按第 4 条原文判定。第 4 条原文的各项在 `ferrolapd` 使用的 Parquet 列存路径上都有通过的端到端用例，因此本条由部分完成改为通过。本条通过不表示 M7 签收或关闭。

**官方检查。** `a8a5a60` 的本地官方检查记录为 `ALL_OFFICIAL_OK`：工作区测试 1201 通过、0 失败、14 忽略，doctest 6 通过，运行时间为 2026-12-14 04:30:59–04:46:49（北京时间，Asia/Shanghai）。`01b74f2` 相对 `a8a5a60` 只改 `docs/user-guide/connect.md` 一行；`01b74f2` 的只读复审记录写明本轮只改文档、没有重跑官方检查，沿用 `a8a5a60` 的结果。因此上述计数是 `a8a5a60` 上的运行，不是 `01b74f2` 上的运行。

`7647652` 的本地官方检查记录写明 `HEAD=76476525394802b4213463856d891b046514ffb9`，结果为 `ALL_OFFICIAL_OK`：工作区测试 1203 通过、0 失败、14 忽略，doctest 6 通过，运行时间为 2026-12-14 08:05:34–09:24:12（北京时间，Asia/Shanghai）。其中 `tests/m7_alter_parquet.rs` 的 `alter_add_drop_readd_on_parquet_columnar` 与 `alter_survives_compaction_on_parquet_columnar` 均为 ok（2 通过、0 失败），`alter_history_survives_restart` 与 `登录后未支持的命令返回_1047_且连接仍可用` 也为 ok。

`b4bd52a` 的本地官方检查记录写明 `HEAD=b4bd52a184d6268ab8eb90449c08f47d27726699`，结果为 `ALL_OFFICIAL_OK`：工作区测试 1205 通过、0 失败、14 忽略，doctest 6 通过，运行时间为 2026-12-14 09:47:38–16:51:14（北京时间，Asia/Shanghai）。其中 `tests/m7_alter_parquet.rs` 的三个用例（3 通过、0 失败），包括 `alter_drop_without_readd_stays_hidden_across_compaction_on_parquet_columnar`，以及 `alter_column_tests::alter_drop_without_readd_stays_hidden_across_compaction`、`alter_survives_compaction`、`alter_history_survives_restart` 均为 ok。

**非阻塞遗留（照实记录）：**

1. `docs/design/phase1-standalone-mvp.md` 第 807 行仍写「阶段 0 的全部 `ALTER TABLE` 均返回 1235 / 42000」，与本实现及裁定不一致。已核对属实。
2. 缺少针对视图的 ALTER 测试。`crates/ferrolap-storage-api/src/ddl.rs` 在 ADD 与 DROP 路径上都先检查 `view_by_name`，对视图返回 `Unsupported`；`alter_column_tests.rs`、`m7_alter_restart.rs` 与 `m7_alter_parquet.rs` 中都没有 `CREATE VIEW`，`alter_rejects_unsupported_forms` 也未覆盖视图。已核对属实。
3. 删除最后一列的错误常被排序键的 1235 抢先返回。`crates/ferrolap-catalog/src/catalog.rs` 先检查排序键、HASH 分布列和主键并返回 `Unsupported`，之后才在只剩一列时返回 `InvalidArgument`；`alter_rejects_drop_key_hash_pk_and_last_column` 中单列表 `One (OnlyCol INT)` 的唯一列也是默认排序键，断言为 `Unsupported`（注释写明「唯一列也是默认排序键前缀 → 1235」）。`InvalidArgument` 分支没有专门用例。已核对属实。
4. `c/sch` 历史没有清理。`catalog.rs` 的 `drop_table` 只删除表名键、`c/tb` 和表头键，并写入删除标记，不删除 `c/sch/{table_id}/...`。评审记录把这一项写成「`DROP TABLE` 不清理 `c/sch/*` 历史 schema」；DROP COLUMN 之后保留历史 schema 是按旧文件读取所需，不属于此项。已核对属实，对象是 `DROP TABLE`。

## 7. M7-05 性能

基准方案 §6.1 M7 的性能门槛为「相对 M6 基线，SF1 热几何平均回退 ≤ 5%」，入口为 mysql。本记录没有这项的运行结果，也没有找到 M6 基线的测量记录。正式性能环境尚无已批准的机器。本条记为未跑。

## 8. `COM_STMT_RESET`

`Cargo.toml` 中 `opensrv-mysql` 固定为 `rev = "bcff92008b098d06714ae6331ced64fc9ce16fa5"`，`Cargo.lock` 一致。该版本 opensrv 的命令解析（`mysql/src/commands.rs`）识别 `COM_STMT_PREPARE`、`COM_STMT_EXECUTE`、`COM_STMT_SEND_LONG_DATA` 与 `COM_STMT_CLOSE`，不识别 `COM_STMT_RESET`（`0x1a`）。

`crates/ferrolap-protocol-mysql/tests/mysql_auth.rs` 的 `登录后未支持的命令返回_1047_且连接仍可用` 发送 `COM_STMT_RESET`（`\x1a\x01\0\0\0`），断言返回 1047 / 08S01、消息 `Unknown command`，随后 `COM_PING` 返回 OK。`a8a5a60` 的官方检查记录中该用例为 ok。`docs/reference/compatibility-differences.md` 与 `docs/user-guide/connect.md` 也写明 `COM_STMT_RESET` 返回 1047 / 08S01。测试计划 §2.10.2 该行仍写 `PREPARE`、`RESET` 和可达的 `EXECUTE` 回调返回 1047 并保持到 M7，与当前实现不一致。本文不涉及 opensrv pin 的变更。

## 9. 签收

**M7 签收待 Wei 与测试经理确认。本记录不把 M7 关闭。**

- 通过：M7-01（第 1 条原文的 Go 驱动默认配置、DBeaver 探测语句回放和 GUI 手工冒烟都有通过证据；再次重跑在构建来源 `c5bd2da` 上四项都成功，见 §3）、M7-02（第 2 条原文下，Connector/J 8.4.0 与 9.7.0 在 `useServerPrepStmts=true` 下已执行的用例全部通过，见 §4）、M7-03（§2.10.5 每种类型均有经 `COM_STMT_EXECUTE` 的参数绑定与结果解码用例并通过，见 §5）、M7-04（第 4 条原文的各项在 Parquet 列存路径上均有通过的端到端用例，见 §6）。
- 部分完成：无。
- 未跑：M7-05。
- 受阻：无。
