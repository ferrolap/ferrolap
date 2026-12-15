# M7-01 GUI 手工冒烟 — 本地记录

> **本地 GUI 冒烟，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、已有探测目录、`docs/test/m7-acceptance.md`、依赖固定版本、`deny.toml` 或 opensrv 固定版本。
>
> **这是 DBeaver 图形界面的手工冒烟记录，不是验收结论。不把 M7-01 或 M7 写成通过。**

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `c9901b49b89013d727041087e04e18ef55fcd88d`（`m7-acceptance-jdbc-prepared-rerun`） |
| 冒烟分支 | `m7-gui-smoke` |
| DBeaver | Community Edition 26.3.0，窗口标题为 `DBeaver 26.3.0`，安装目录 `.eclipseproduct` 为 `version=26.3.0` |
| 下载来源 | `https://github.com/dbeaver/dbeaver/releases/download/26.3.0/dbeaver-ce-26.3.0-linux-x86_64.tar.gz`，发布页 `https://github.com/dbeaver/dbeaver/releases/tag/26.3.0` |
| 下载包 sha256 | `3d0653a4afbf0ffc7e7927ea793f1a59afb245c48702b5db757b83fd963a02d5`，与该发布资源标注的 digest 一致 |
| DBeaver 自带 JRE | Temurin 25.0.5.1+2 |
| 驱动 | 首次连接时 DBeaver 下载了 MySQL Connector/J 8.2.0。jar sha256 `06f14fbd664d0e382347489e66495ca27ab7e6c2e1d9969a496931736197465f`。下载是免费驱动文件，没有付费、账号或许可证提示 |
| 服务端二进制 | 复用此前从 `4277922feecbb7c9c5e6a9d1ecf72cfbc8782dcc` 构建的 `ferrolapd`，sha256 `306f074c7437fa04f46646861dd9dbf0da2d64eecbbbd55fb938662ad234505d`。`4277922` 到 `c9901b4` 之间 `crates/`、`Cargo.toml`、`Cargo.lock` 没有改动 |
| 监听 | `127.0.0.1:19081`，HTTP 关闭，用户 `root`，空密码 |
| 连接 | 名称 `ferrolap-m7`，`jdbc:mysql://127.0.0.1:19081/m7_gui_smoke` |
| 测试数据 | 库 `m7_gui_smoke`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2))`，两行 `(1, 'a', 1.50)`、`(2, 'b', 2.25)`。建库建表在图形界面操作之前用 Connector/J 完成 |
| 时间（Asia/Shanghai） | 2026-12-14 约 19:47 |

## 四项结果

| 步骤 | 结果 | 看到的内容 |
| --- | --- | --- |
| 连接 | 成功 | 连接出现在导航树中，名称为 `ferrolap-m7`，地址 `127.0.0.1:19081`。DBeaver 日志写明已连接，`databaseProductVersion='8.0.33-ferrolap'`，驱动 `mysql-connector-j-8.2.0`。截图 `screenshots/01-connect.png` |
| 浏览库表 | 失败 | 导航树能展开到 `Databases` → `m7_gui_smoke`，其下有 `Tables`、`Views`、`Indexes`、`Procedures`、`Triggers`、`Events`。展开 `Tables` 时 DBeaver 日志记录 `SQL Error [1235] [42000]: statement is not implemented in the M2 session`。表列表显示 `No items`，`orders` 没有出现。截图 `screenshots/02-browse.png` 显示 `No items`，没有拍到错误对话框本身 |
| 查看列 | 失败 | 导航树里没有表，因此没有打开表的列视图。随后在 SQL 编辑器执行 `SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='m7_gui_smoke' AND TABLE_NAME='orders' ORDER BY ORDINAL_POSITION`。DBeaver 在语句后追加了 `LIMIT 0, 200`，界面返回 `SQL Error [1064] [42000]: sql parser error: Expected: end of statement, found: , at Line: 2, Column: 8`。没有读到列名和类型。截图 `screenshots/03-columns.png` |
| 执行查询 | 失败 | SQL 编辑器中的语句是 `SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id`。DBeaver 追加了 `LIMIT 0, 200`，界面返回 `SQL Error [1064] [42000]: sql parser error: Expected end of statement, found: , at Line: 2, Column: 8`。没有返回数据行。截图 `screenshots/04-query.png` |

汇总：连接成功。浏览库表、查看列、执行查询失败。

## 对照检查（不是图形界面操作）

同一服务端、DBeaver 下载的同一份 Connector/J 8.2.0，用 JDBC 直接执行，结果见 `verify.out`：

- `SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id` 返回两行：`1 a 1.50`、`2 b 2.25`。
- 同一语句加上 `LIMIT 0, 200` 返回 1064 / 42000，解析错误指向逗号。加上 `LIMIT 200` 则返回上述两行。
- 不带 `LIMIT` 的 `information_schema.COLUMNS` 查询返回 `id INT`、`label VARCHAR(20)`、`amount DECIMAL(10,2)`。
- `SHOW TABLES FROM m7_gui_smoke` 与 `SHOW FULL TABLES FROM m7_gui_smoke` 返回 1235 / 42000，`statement is not implemented in the M2 session`。
- `SHOW FULL COLUMNS FROM m7_gui_smoke.orders` 返回三列。
- `DatabaseMetaData.getTables` 返回 `orders` / `TABLE`。`DatabaseMetaData.getColumns` 返回 `id INT`、`label VARCHAR`、`amount DECIMAL`。

DBeaver 展开表列表时的调用栈经过 `MySQLCatalog.getTables`。日志没有留下它实际发出的 SQL 文本，因此这里不把该次失败直接写成某一条 `SHOW` 语句。错误文本与上面 `SHOW TABLES` 的 1235 相同。

## 缺陷

1. DBeaver 默认给结果集查询追加 `LIMIT <offset>, <count>`。服务端拒绝这种逗号形式，返回 1064。图形界面里的执行查询因此失败。不带该后缀的同一条 SELECT 可以返回两行。
2. 在 DBeaver 中展开库下的表列表失败，错误为 1235 / 42000 `statement is not implemented in the M2 session`，表 `orders` 不显示。因此也无法从导航树打开列。

这两项是本次 GUI 冒烟看到的失败。本记录不判定修复方案，也不改实现。

## 边界

本记录是本地 GUI 冒烟记录。连接成功，其余三项失败。**不把 M7-01 或 M7 写成通过。** 验收记录 `docs/test/m7-acceptance.md` 未改，M7-01 仍以该记录中的状态为准。
