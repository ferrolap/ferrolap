---
title: 快速开始
lang: zh
status: draft
owner: 技术文档工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# 快速开始

> 本文面向阶段 0，软件尚未发布。适用于里程碑 M8，只描述当前代码中确实存在的行为。

本文带你从源码构建 Ferrolap，启动单个 `ferrolapd` 进程，用 `mysql` 客户端连接，然后建一张明细表、导入少量数据并查询。

## 你将完成什么

- 从源码构建 `ferrolapd`。
- 用仓库自带的示例配置启动 `ferrolapd`。
- 用 `mysql` 客户端连接 `127.0.0.1:9030`。
- 建库、建表，用 `INSERT` 和 Stream Load 导入数据，再执行查询。
- 重启进程，确认数据仍然可以查询。

## 前置条件

- 一台 Linux 机器，以及能读取本仓库的权限。
- Rust 工具链。版本由仓库根目录的 `rust-toolchain.toml` 指定（Rust 1.100.0）；安装了 `rustup` 时会自动使用该版本。
- `mysql` 命令行客户端和 `curl`。
- 软件尚未发布，目前没有可下载的安装包或预编译二进制，因此本文从源码构建。

> **安全提示：** 阶段 0 不提供 TLS。示例配置中的 `root` 账户没有密码，`ferrolapd` 默认只监听回环地址 `127.0.0.1`。不要把服务暴露到不可信网络。详见[单机部署](../ops/deployment.md)。

## 1. 构建

在仓库根目录执行：

```bash
cargo build --release --bin ferrolapd
```

产物为 `target/release/ferrolapd`。查看版本：

```bash
target/release/ferrolapd --version
```

```text
ferrolapd 0.1.0
```

## 2. 启动 ferrolapd

`ferrolapd` 必须通过 `--config` 指定配置文件才会启动服务。不带 `--config` 运行时，它只打印版本号后退出，不监听任何端口。

仍在仓库根目录执行：

```bash
target/release/ferrolapd --config conf/ferrolap.toml
```

启动成功时，终端依次输出：

```text
http listening 127.0.0.1:8030
ferrolapd 0.1.0
config ok (mysql); listen 127.0.0.1
mysql listening 127.0.0.1:9030
ferrolapd ready
```

- `9030` 是 MySQL 协议端口，`8030` 是 HTTP 端口。
- 示例配置 `conf/ferrolap.toml` 显式写了 `backend = "local"`，数据写入本地数据目录。数据目录由 `storage.data_dir` 指定，默认为 `./data`，相对路径相对于启动 `ferrolapd` 时的当前工作目录。
- **如果配置中省略 `storage.backend`，默认使用内存后端**：数据只存在内存中，进程退出即丢失。此时标准错误会提示 `WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`。需要重启后仍能查到数据时，请保留 `backend = "local"`。

可以另开一个终端，用健康检查确认服务就绪：

```bash
curl -i http://127.0.0.1:8030/api/health
```

就绪时返回 HTTP 200，响应体形如：

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

## 3. 连接

在另一个终端执行：

```bash
mysql -h127.0.0.1 -P9030 -uroot
```

阶段 0 不提供 TLS。如果客户端默认尝试 TLS 而连接失败，请关闭 TLS 并强制使用 TCP：

```bash
mysql --protocol=TCP -h127.0.0.1 -P9030 -uroot --ssl-mode=DISABLED
```

部分 9.x 版本的 `mysql` 客户端还需要提供 `mysql_native_password` 认证插件，见[连接 Ferrolap](./connect.md)。

连接后可以先查看已有的库：

```sql
SHOW DATABASES;
```

```text
+--------------------+
| Database           |
+--------------------+
| information_schema |
+--------------------+
```

## 4. 建库建表

新建的连接还没有选择库，建表前先创建并选择一个库：

```sql
CREATE DATABASE demo;
USE demo;
```

建一张明细表：

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);
```

这里显式写了 `DUPLICATE KEY (id)`。省略 `DUPLICATE KEY` 时，默认取按定义顺序排列的前若干列作为排序键；如果其中有 `DECIMAL`、`FLOAT`、`DOUBLE`、`STRING` 或 `JSON` 等不能用作排序键的类型，`CREATE TABLE` 会失败。例如上面的表省略 `DUPLICATE KEY (id)` 时，会报 `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`。

查看建表语句：

```sql
SHOW CREATE TABLE orders;
```

```text
CREATE TABLE `orders` (
  `id` BIGINT,
  `name` VARCHAR(64),
  `amount` DECIMAL(18,2)
)
DUPLICATE KEY (`id`)
DISTRIBUTED BY RANDOM BUCKETS 8
PROPERTIES ("orientation"="column")
```

`BUCKETS` 的默认值与机器的 CPU 核数有关，你看到的数字可能不同。

## 5. 导入数据

### 5.1 用 INSERT 写入

```sql
INSERT INTO orders VALUES
  (1001, 'widget', 12.50),
  (1002, 'gadget', 3.00),
  (1003, 'widget', 7.25);
```

### 5.2 用 Stream Load 导入 CSV 文件

在 shell 中准备一个制表符分隔、没有表头的 CSV 文件：

```bash
printf '1004\tgizmo\t5.50\n1005\twidget\t1.25\n' > orders.tsv
```

通过 HTTP 端口 8030 导入。示例配置中的 `root` 为空密码，因此 `-u root:` 后面不写密码：

```bash
curl --location-trusted -u root: -X PUT \
  -H "Expect: 100-continue" \
  -H "label: orders_qs_001" \
  -T orders.tsv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

成功时响应是 JSON，`Status` 为 `Success`：

```json
{"TxnId":2,"Label":"orders_qs_001","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":33,"LoadTimeMs":5,"TwoPhaseCommit":"false"}
```

`TxnId` 和 `LoadTimeMs` 会随运行变化。CSV 的默认列分隔符是制表符；逗号分隔的文件需要加请求头 `column_separator: ,`。`label` 是库内唯一的幂等键，重复使用同一个 `label` 时，`Status` 为 `Label Already Exists`，数据不会再次写入。详见 [用 Stream Load 导入数据](./stream-load.md)。

也可以用 `FILES()` 表函数读取本地文件，但需要先在配置中设置 `storage.files_allowed_dirs`，见[用 FILES() 从表函数导入](./files-table-function.md)。

## 6. 查询

```sql
SELECT * FROM orders ORDER BY id;
```

```text
+------+--------+--------+
| id   | name   | amount |
+------+--------+--------+
| 1001 | widget |  12.50 |
| 1002 | gadget |   3.00 |
| 1003 | widget |   7.25 |
| 1004 | gizmo  |   5.50 |
| 1005 | widget |   1.25 |
+------+--------+--------+
```

按 `name` 汇总：

```sql
SELECT name, COUNT(*) AS cnt, SUM(amount) AS total
FROM orders
GROUP BY name
ORDER BY name;
```

```text
+--------+------+-------+
| name   | cnt  | total |
+--------+------+-------+
| gadget |    1 |  3.00 |
| gizmo  |    1 |  5.50 |
| widget |    3 | 21.00 |
+--------+------+-------+
```

## 7. 停止与重启

在运行 `ferrolapd` 的终端按 Ctrl+C，或向进程发送 SIGTERM。

由于示例配置使用 `backend = "local"`，重启后数据仍然保留。在仓库根目录重新启动：

```bash
target/release/ferrolapd --config conf/ferrolap.toml
```

再次连接并查询：

```sql
USE demo;
SELECT COUNT(*) FROM orders;
```

```text
+----------+
| COUNT(*) |
+----------+
|        5 |
+----------+
```

如果使用的是省略 `storage.backend` 的内存后端，重启后表的元数据仍在，但查询或写入该表会失败，报错形如 `internal: table is unavailable: object missing at ...`。

## 常见问题

- **启动时报数据目录冲突：** 同一个 `data_dir` 同时只能被一个 `ferrolapd` 进程打开。先停止已在运行的进程。
- **建表时报 `no database selected`：** 先执行 `CREATE DATABASE` 和 `USE`。
- **端口被占用：** 修改配置文件中的 `mysql.port` 或 `http.port`，连接时使用相同的端口。

## 相关参考

- [单机部署](../ops/deployment.md)
- [连接 Ferrolap](./connect.md)
- [导入数据](./data-loading.md)
- [用 Stream Load 导入数据](./stream-load.md)
- [用 FILES() 从表函数导入](./files-table-function.md)
- [术语表](../glossary.md)
