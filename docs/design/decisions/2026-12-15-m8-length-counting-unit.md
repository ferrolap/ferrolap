---
title: 决策：Ferrolap length() 的计数单位
lang: zh
status: draft
owner: 架构师
module: query-engine
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# 决策：Ferrolap `length()` 的计数单位

> **状态**：已决（架构师裁定），待评审
> **日期**：2026-12-15
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：`main` 的 `86ffca78dae4c7fe08e262ec70bd0825292c9d31`（#171，ClickBench 43 条查询的小规模独立验证记录）。
> **范围**：只裁定 `length()` 按字节还是按字符计数，以及 `char_length`、`character_length`、`octet_length` 与它的关系。本文不改生产代码，不改已合入的验证记录 `docs/test/m8-clickbench-query-validation.md`。本裁定不表示 M8 通过。

## 已核对的事实

`docs/test/m8-clickbench-query-validation.md` 记录：4 个固定分区共 4,000,000 行上，43 条查询中 41 条一致，Q28、Q29 不一致。两条都用 `length(URL)` 或 `length(Referer)` 做平均。查询原文所属方言的 `length` 按 UTF-8 字节计数，另有 `char_length` 按字符计数。

同一记录的本地探测：`abc` 在 `length`、`char_length`、`character_length` 下都是 3；`Яа` 是 2、2、2，`octet_length` 是 4；`日本語` 是 3，`octet_length` 是 9；`é` 是 1，`octet_length` 是 2。Ferrolap 的 `length` 按字符计数。

Q28 的 11 行里，`CounterID`、计数列和行顺序一致，只有平均长度列不同。例如 `CounterID` 为 245438 时，Ferrolap 为 248.59063436105393，按字节的参考约为 258.2897。Q29 的 6 行平均长度全部不同，且 `ORDER BY l DESC` 使前两行顺序也不同。参考侧改按字符计数后，这两条的全部行和顺序都与 Ferrolap 一致。记录写明这个诊断不改变判定：以查询原文的语义为准，仍记为不一致。

差异远大于 §2.2 的 DOUBLE 容差（相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6，取宽者）。这是计数单位的语义差异，不是精度差异。

Ferrolap 没有自己注册 `length`。`length` 是执行内核里 `character_length` 的别名，另一个别名是 `char_length`。该实现按 Unicode 标量值计数：ASCII 走字节长度，非 ASCII 走字符个数。`octet_length` 按字节计数，没有别名。普通字符串的返回类型是 32 位整数。`crates/` 下没有把 `length`、`char_length`、`character_length` 或 `octet_length` 注册为 MySQL 兼容函数。`tests/sqllogictest/functions/` 和会话函数测试都没有覆盖 `length` 的计数单位。

`docs/reference/sql/functions.md` 没有列出 `length`、`char_length`、`character_length` 或 `octet_length`。该页写明：清单之外的 MySQL 函数没有兼容性承诺。同一页的 `substring` 写明 `FROM` / `FOR` 按字符（非字节）计位。`VARCHAR(n)` 的 `n` 按 Unicode 标量值计长。字符串在协议上是 `VAR_STRING`，字符集 45（utf8mb4）。

`docs/test/benchmarks.md` §2.4 写明：方言差异优先在 Ferrolap 里修；确需改写的，用不含查询文本的通用规则实现。校验以查询原文的参考结果为准，规则同 §2.2。§2.1 要求 ClickBench 全部查询结果与参考结果一致。查询引擎设计 §3.4 写明：MVP 处理 TPC-H、SSB、ClickBench 和常见 BI 探测会触发的语义差异，通过类型转换规则和 UDF 实现。

MySQL 的 `LENGTH(str)` 返回字符串的字节数，多字节字符计为多个字节。`CHAR_LENGTH` 和 `CHARACTER_LENGTH` 按字符计数。`OCTET_LENGTH` 与 `LENGTH` 同义。

## 决定

`length` 改为按 UTF-8 字节计数。不保持按字符计数。

`length(str)` 返回 `str` 的 UTF-8 字节数。多字节字符按它占用的字节数计算，不按字符个数计算。`NULL` 仍返回 `NULL`。空字符串返回 0。返回类型保持现在的整数类型，不改协议类型。

`char_length` 和 `character_length` 保持按 Unicode 标量值计数。`octet_length` 保持按字节计数，改完后与 `length` 对字符串的结果相同。

不新增配置项，不新增函数名。不把参考侧改成按字符计数来判定 Q28、Q29 一致。不放宽容差。不改写这两条查询。

## 理由

当前行为没有写成承诺。`functions.md` 没有列出 `length`，清单之外的函数没有兼容性承诺。因此保持字符计数并不违反已写下的函数清单。但这不能作为保持字符计数的理由。

MySQL 协议兼容要求 `length` 按字节计数。Ferrolap 通过 MySQL 协议提供 SQL。走这个协议的客户端按 MySQL 的 `LENGTH` 理解这个名字，也就是字节数。字符数由 `CHAR_LENGTH` 或 `CHARACTER_LENGTH` 取得。现在的 `length` 与 `char_length`、`character_length` 是同一个实现，多字节文本上会给出 MySQL 客户端不预期的字符数。协议的字符串字符集是 utf8mb4，字节数就是该编码下的字节数。

ClickBench 的方言差异优先在 Ferrolap 里修。Q28、Q29 按查询原文执行，原文的 `length` 按字节计数。验证记录以查询原文的语义为准，把这两条记为不一致。参考侧改按字符计数只能说明差异只来自计数单位，不能把判定改成一致。在文档里写明 `length` 按字符计数，会把这个差异固定下来，Q28、Q29 仍然不一致，也不符合「方言差异优先在 Ferrolap 里修」。

字符计数已经有自己的名字。需要字符数时用 `char_length` 或 `character_length`。`substring` 的位置和 `VARCHAR(n)` 的长度继续按字符计，不受本裁定影响。

只改 `length` 这个名字。ASCII 文本上字节数等于字符数，现有只含 ASCII 的 `length` 结果不变。多字节文本上，`length` 的结果从字符数变为字节数。

## 对 MySQL 协议兼容的影响

改完之后，字符串上的 `length` 与 MySQL 的 `LENGTH` 一样按字节计数。`char_length`、`character_length` 继续按字符计数，与 MySQL 的对应函数一致。`octet_length` 继续按字节计数。

协议报文格式、列类型和字符集声明不变。`length` 的结果仍是整数。

本裁定不扩大函数清单以外的兼容面。它只规定已经能调用的 `length` 的计数单位，并把这个名字补进函数文档。

二进制值不在本次探测范围内。实现时，若参数是二进制，`length` 返回字节数。不要为二进制另定字符语义。

## 需要改的代码和文档

本裁定本身只落在本文。下列改动留给后续实现和文档，不在本次提交。

代码：

- 在 `crates/ferrolap-query/src/mysql_functions.rs` 的注册路径上，让名字 `length` 按 UTF-8 字节计数。可以注册名为 `length` 的函数，计算方式与现有 `octet_length` 相同。
- 只摘掉 `length` 这一个名字。`char_length` 和 `character_length` 必须仍按 Unicode 标量值计数。如果覆盖注册会连同这两个别名一起换掉，就要把 `character_length` 连同别名 `char_length` 重新注册为字符计数。
- 覆盖文本、预处理语句和普通查询走同一套函数注册。`crates/ferrolap-query/src/lib.rs` 和 `prepared.rs` 已调用现有注册函数，不要只改其中一条路径。

测试：

- 增加用例：`length('abc')` 为 3；`length('Яа')` 为 4；`length('日本語')` 为 9；`length('é')` 为 2；`length(NULL)` 为 `NULL`；空字符串为 0。
- 同一组输入上，`char_length` 和 `character_length` 仍为字符数：`Яа` 为 2，`日本語` 为 3，`é` 为 1。`octet_length` 仍为字节数。
- 不放宽容差。

文档：

- `docs/reference/sql/functions.md` 和 `docs/reference/sql/functions.en.md` 补上 `length`：按 UTF-8 字节计数。同时补上 `char_length`、`character_length` 按字符计数，以及 `octet_length` 按字节计数。
- 不改 `docs/test/m8-clickbench-query-validation.md`。该记录保留当时按字符计数得到的不一致判定。
- 实现落地后，另做 Q28、Q29 的复验。复验仍按查询原文的字节语义和 §2.2 的既有容差比较，不放宽容差。复验之前，不把这两条改记为一致。

本裁定不表示 M8 通过。
