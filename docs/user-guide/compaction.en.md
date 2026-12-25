---
title: Data Compaction (Off by Default; Manual Trigger)
lang: en
source: compaction.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# Data Compaction (Off by Default; Manual Trigger)

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. This is a draft and does not mean that any milestone has been signed off.

## What you will learn

How the data Compaction switch defaults, how it differs from Manifest merge, and which SQL and HTTP manual triggers are available today.

## Configuration that is wired today

`[storage.compaction]` is parsed. When the section is omitted, and in the sample config `conf/ferrolap.toml`, the defaults are:

| Key | Default | Current behavior |
| --- | --- | --- |
| `enabled` | `false` | Switch for background automatic size-tiered **data** Compaction. Off by default. When set to `true`, the background task starts after recovery finishes, and after write commits it merges data files by the size-tiered rules. |
| `manifest_merge` | `true` | **Manifest merge** (metadata rewrite only) is on by default and is separate from `enabled`. When data Compaction is off, Manifest merge behaves as it did in M4. |
| `max_manifests` | `64` | Manifest merge runs when the current Snapshot’s Manifest count exceeds this value. This key is used for Manifest merge. |
| `target_file_size` | `"256MB"` | Target size for one data Compaction output file. Data files that already reach this size are not selected. |
| `tier_base_size` | `"16MB"` | Starting size for the size tiers. Already used when assigning data files to tiers. |
| `tier_fanout` | `4` | Tier multiplier. Already used when assigning data files to tiers. |
| `min_merge_count` | `4` | Minimum number of files in one group before a merge is selected. Already used for selection. |
| `max_merge_count` | `16` | Maximum number of files in one merge. Already used for selection. |

One merge takes at most `max_merge_count` files (default 16). Files that already reach `target_file_size` are skipped. These rules already apply to data files.

## Manual trigger

SQL `ADMIN COMPACT TABLE t` is available. It shares the same start entry as HTTP manual Compaction and **does not** read the `enabled` switch (you can trigger manually even when automatic Compaction is off). The statement returns immediately and does not wait for the merge to finish. The result columns are `Status`, `TxnId`, and `Message`:

- Started: `Status` is `STARTED`, `TxnId` is the maintenance transaction id registered for this run, and `Message` is `compaction started`.
- Another Compaction is already running on the same table: a second job is not started; `Status` is `RUNNING`, `TxnId` is the in-flight maintenance transaction id for that table, and `Message` is `compaction already running on this table`.
- Nothing to merge: `Status` is `OK`, `TxnId` is empty, `Message` is `no compaction needed`, and no transaction is registered.

HTTP `POST /api/{db}/{table}/_compact` calls the same start entry. Authentication matches Stream Load. It also does not read `enabled`. The request returns JSON immediately and does not wait for the merge to finish. The HTTP status is 200; the result is in the JSON body:

| Start result | `Status` | `TxnId` | `Message` |
| --- | --- | --- | --- |
| Started | `Success` | The maintenance transaction id registered for this run | `compaction started` |
| Another Compaction is already running on the same table | `Success` | The in-flight maintenance transaction id for that table | `compaction already running` |
| Nothing to merge | `OK` | `null` | `no compaction needed` |
| Unsupported table type or other start error | `Fail` | `null` | The error reason |

When there is nothing to merge, no transaction is registered. A missing database or table also returns `Fail`, before the start entry is called. Authentication failure is still 401 and happens before Compaction runs. Only **POST** is registered on this path; `GET` returns **405** with `Allow: POST`.

Progress and outcomes are visible in `GET /metrics` and in the logs. For `ferrolap_compaction_*`, `kind` is `data` or `manifest_merge`. Manual triggers (SQL and HTTP share the start entry) increment `ferrolap_compaction_requests_total{kind="data",status}`:

| Immediate result | `status` |
| --- | --- |
| Started | `started` |
| A job is already running on this table | `already_running` |
| Nothing to merge | `success` |
| Start failed | `fail` |

A started job increments `ferrolap_compaction_in_flight{kind="data"}` by 1. When the job ends, the gauge decrements by 1 and another `success` or `fail` is recorded for the job result. When there is nothing to merge or the start fails, the gauge does not increase.

When a manual trigger runs concurrently with loads and queries, results must stay correct; that is an acceptance item for this milestone.

Current HTTP shape (default port 8030):

```bash
curl -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -X POST \
  "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## Scope

Column-store Duplicate tables use size-tiered data Compaction. When automatic Compaction is off, writes do not cause background merges of data files; Manifest merge still follows the defaults above.

After `enabled = true`, the background task merges data files by size-tiered rules. A Stream Load request itself does not wake automatic data Compaction.

Compaction of row-store primary-key / unique-key tables is merged on `main` and not yet released (#204). SQL `ADMIN COMPACT TABLE` and HTTP `POST /api/{db}/{table}/_compact` can trigger it manually; it merges row segments and physically reclaims tombstones. The automatic task remains off by default.

## Default behavior

- Automatic data Compaction is **off by default**. The automatic task remains off by default; set `enabled = true`, or use the SQL / HTTP manual trigger. This is the default setting, not an unimplemented capability.

## Related references

- [Loading Data](./data-loading.en.md)
- [Loading Data with Stream Load](./stream-load.en.md)
- [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md)
