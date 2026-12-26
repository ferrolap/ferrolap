---
title: Ferrolap Architecture Overview
lang: en
source: overview.md
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# Ferrolap Architecture Overview

> **Baseline**: checked against the code on `origin/main` `c059368` (Phase 1 Batch 9 fully merged, including #279, #288, #289, #290, #294). This page describes only what is implemented on `main` ("Merged to main, not yet released"). Capabilities not yet delivered are marked **Planned**; deferred ones are noted separately.
> **Readers**: developers and reviewers who need the overall structure of Ferrolap. Interface details are in the linked design documents (Chinese only).
> **Related documents**: [Architecture decisions and roadmap](architecture-decisions.md), [Phase 1 technical plan: standalone MVP](../design/phase1-standalone-mvp.md), [Glossary](../glossary.md).

## 1. Overview

Ferrolap is an analytical database written in Rust. The form that runs on `main` is a single `ferrolapd` process. It serves a MySQL protocol port (default 9030) and an HTTP port (default 8030). Metadata is kept in a local redb file, and table data is written as immutable files to a backend behind the object store abstraction (memory, local file system, or S3).

Cluster building blocks have been merged: the openraft-based metadata service, compute node registration and leases, distributed planning and scheduling, cross-process control-plane dispatch, and the cross-node Arrow Flight data plane (stage A #250 and stage B `do_put` / `do_get` wiring #294). The `ferrolapd` command-line entry point still assembles only the standalone path, and no user-visible cluster configuration has been added (see §4).

```text
                 MySQL client                          HTTP client
                      │                                    │
          ferrolap-protocol-mysql                 ferrolap-http
                      │ QueryBackend                       │ Stream Load / health / metrics
                      ▼                                    ▼
              ferrolap-session ───────────────► ferrolap-load (decode, column mapping, transactions)
                      │                                    │
                      ▼                                    │
   ferrolap-sql (parse) → ferrolap-query (plan and execute, DataFusion)
                      │                                    │
                      ▼                                    ▼
        ferrolap-storage-api (table format traits, commit)
           ├── ferrolap-storage-columnar (column store)
           └── ferrolap-storage-row (row store, HSAP v1)
                      │
                      ▼
        object store backend (memory / local / s3)   ferrolap-catalog (MetaStore, TxnManager)
                                                        │
                                          ferrolap-meta-local (redb) / ferrolap-meta-raft
```

## 2. Modules and crates

The workspace members are the `[workspace] members` of the root `Cargo.toml`: 19 crates. Dependency direction is checked by `scripts/check-deps.sh` (once with default features and once with all features). For the design, see [standalone MVP §3](../design/phase1-standalone-mvp.md).

| Crate | Responsibility (as in the code on `main`) | Workspace dependencies |
| --- | --- | --- |
| `ferrolap-common` | Error types and kinds, IDs, startup configuration | none |
| `ferrolap-types` | SQL logical types, character-based `VARCHAR` length, bucket hash shared by writes and queries | common |
| `ferrolap-catalog` | Catalog model, `MetaStore` trait, `TxnManager`, node registry `NodeRegistry`, external catalog records; feature `mem-store` provides the in-memory implementation, `conformance` the conformance suite | common, types |
| `ferrolap-meta-local` | Standalone `MetaStore` on redb | catalog |
| `ferrolap-meta-raft` | openraft-based `MetaStore`: log and state machine, tonic `RaftService` / `KvApi`, `MetaClient` | catalog, common, meta-local |
| `ferrolap-storage-api` | Table format traits, Snapshot / Manifest model, commit, storage backend factory (including a self-contained S3 client), snapshot cache, `MultiFormat` dispatch by `orientation` | catalog, common |
| `ferrolap-storage-columnar` | Columnar table format: Parquet Segments (data files), Manifest / Snapshot commit, Compaction | catalog, common, stats, storage-api, types |
| `ferrolap-storage-row` | Row-store primary-key table format (HSAP v1): RowSegment, PkIndex, point lookup, tombstones, serving cache | catalog, common, storage-api, types |
| `ferrolap-sql` | `FerrolapDialect`, identifier rules, DDL parsing and validation; does not depend on DataFusion | catalog, common, types |
| `ferrolap-stats` | NDV sketch encode, decode, and merge; does not depend on DataFusion | common, types |
| `ferrolap-optimizer` | Only a placeholder definition of `DphypJoinReorder`, with no dependencies; `DphypJoinReorder` is deferred | none |
| `ferrolap-query` | DataFusion integration, `QueryExecutor`, point lookup execution, distributed planning and scheduling, Iceberg read-only reader | catalog, common, load, sql, storage-api, types |
| `ferrolap-session` | Session facade implementing `QueryBackend` and owning the executor; background tasks (GC, Manifest merge, Compaction) | catalog, common, protocol, query, sql, storage-api, types |
| `ferrolap-protocol` | Protocol-neutral `QueryBackend` and frontend traits | common, types |
| `ferrolap-protocol-mysql` | MySQL protocol frontend (opensrv-mysql) | common, protocol, sql, types |
| `ferrolap-load` | Decode path shared by Stream Load and INSERT; does not depend on `ferrolap-query` | catalog, common, sql, storage-api, types |
| `ferrolap-http` | HTTP adapter: health, metrics, cluster status, Stream Load, error log, Compaction trigger | catalog, common, load, protocol, session, storage-api |
| `ferrolap-server` | The `ferrolapd` process: configuration, assembly, listening and shutdown; internal `cluster` module | catalog, common, http, meta-local, meta-raft, protocol, protocol-mysql, session, storage-api, storage-columnar, storage-row |
| `ferrolap-testkit` | In-process test helpers and the sqllogictest driver | session |

Main dependency-direction rules:

- The dependency graphs of `ferrolap-types`, `ferrolap-catalog`, `ferrolap-storage-api`, `ferrolap-protocol`, `ferrolap-stats`, and `ferrolap-sql` must not contain DataFusion. Only `ferrolap-query`, `ferrolap-storage-columnar`, `ferrolap-load`, and `ferrolap-optimizer` may depend on DataFusion directly.
- `ferrolap-session`, `ferrolap-query`, `ferrolap-sql`, `ferrolap-catalog`, and `ferrolap-storage-api` must not depend on concrete implementations (protocol implementations, `ferrolap-storage-columnar`, `ferrolap-storage-row`, `ferrolap-meta-local`, `ferrolap-meta-raft`, opensrv-mysql, redb). Concrete implementations are assembled only by `ferrolap-server`.
- `ferrolap-load` must not depend on `ferrolap-query`.
- arrow, parquet, and object_store must each resolve to a single version.

Crates that do not exist on `main`: `ferrolap-exec` (the in-house Processor graph scheduler), `ferrolap-protocol-pg` (PostgreSQL protocol), and `ferrolap-storage-opendal`. All are **Planned**.

## 3. Request paths

### 3.1 MySQL protocol queries

1. `ferrolap-protocol-mysql` handles the handshake, authentication, and command loop. `COM_QUERY` is split into statements at this layer, and each statement is passed to `ferrolap_protocol::QueryBackend`.
2. `ferrolap-session` implements `QueryBackend`, keeps session state (current database, session variables, identifier rules), and separates DDL, SHOW, and SET from query and write statements.
3. `ferrolap-sql` parses statements with sqlparser and `FerrolapDialect`.
4. `ferrolap-query` binds the statement to a DataFusion logical plan, optimizes it with DataFusion, and executes it with `DataFusionExecutor`. Scans pin reads to the Snapshot bound to the statement. Primary-key equality or `IN` predicates can be short-circuited to the row store's `point_lookup`.
5. Results are returned as a stream of Arrow `RecordBatch`es and encoded by the protocol layer as a MySQL result set.

See [query engine design §1.1](../design/query-engine.md) and [standalone MVP §6](../design/phase1-standalone-mvp.md).

### 3.2 HTTP paths

`ferrolap-http` registers these endpoints on `http.port` (default 8030):

| Endpoint | Purpose |
| --- | --- |
| `GET /api/health` | Health check |
| `GET /metrics` | Metrics |
| `GET /api/cluster/status` | Read-only cluster node status (#269) |
| `PUT /api/{db}/{table}/_stream_load` | Stream Load |
| `GET /api/_load_error_log` | Load error row details |
| `POST /api/{db}/{table}/_compact` | Manually trigger Compaction |

After authentication and header parsing, a Stream Load request is decoded by `ferrolap-load` (CSV, JSON, and so on), which begins a transaction through `TxnManager`, writes Segments, and commits them as a new Snapshot. `INSERT` and the `FILES()` table function reuse the decoding and conversion in `ferrolap-load`. See [data ingestion design §2 and §5](../design/data-ingestion.md).

Stream Load two-phase commit is **pending Wei's decision**, and #110, which it depends on, is deferred. Stream Load gzip / zstd decompression is **pending Wei's decision** (see [project conventions §10](../process/project-conventions.md)).

## 4. Standalone and cluster forms

### 4.1 Standalone

`ferrolapd --config <path>` is the only command-line way to start the server. When started with a configuration file:

- metadata uses `RedbMetaStore` from `ferrolap-meta-local`, in the file `<data_dir>/meta/ferrolap.redb`;
- the engine mounts both the column store (`ColumnarFormat`) and the row store (`RowFormat`) through `MultiFormat`;
- the object store is built from `[storage] backend`, and defaults to the memory backend when the key is omitted;
- startup recovery starts background tasks such as GC and Manifest merge.

Without `--config`, the process only prints its version and exits.

### 4.2 Cluster components on `main`

| Component | Status on `main` |
| --- | --- |
| `ferrolap-meta-raft` | Merged: openraft log and state machine, tonic services, `MetaClient` (S1-C1 #193, S1-C2 #225), dynamic membership changes and cluster state export (S1-C3 #238). Raft metadata metrics and automatic `MetaClient::watch` resubscription after a leader change are merged (S1-C4 #275) |
| Node registration | Merged: `NodeRegistry` in `ferrolap-catalog` keeps node information and leases. Node states are `Joining`, `Active`, `Draining`, and `Decommissioned` (S1-C1, S1-E3 #247) |
| Distributed planning and scheduling | Merged: the `distributed` module of `ferrolap-query` handles scan assignment, Snapshot-bound plans, in-process Exchange, and Hash partition / Gather (S1-E1 / S1-E2 #205 and later slices). Session SQL reaches the distributed path through an internal switch (S1-E6 #216); statements outside the supported subset silently fall back to standalone execution |
| Cross-process control plane | Merged: the gRPC `FragmentControl` service (`SubmitFragment`, `CancelFragment`, `ReportStatus`). Small cross-process results are carried as Arrow IPC batches in control-plane responses (S1-E3 #247) |
| Arrow Flight data plane | Merged to main, not yet released: `distributed/flight_exchange.rs` provides the internal Flight server, client, and ticket codec (stage A, #250), and stage B wired `do_put` / `do_get` with multi-node acceptance (#294) |
| `ferrolapd` multi-node assembly | Partly landed: `ferrolap-server` has an internal `cluster` module with orchestration entry points for a metadata node, a 3-node loopback metadata cluster, a compute node, and a cluster query coordinator. It is currently used only by tests of `ferrolap-server`. The `ferrolapd` command line still accepts only `--config`, the configuration has no `[cluster]` section, and the default startup path still uses standalone redb metadata |
| Cluster status observation | Merged: `SHOW COMPUTE NODES` and `GET /api/cluster/status` (S1-P2 #269), which read the nodes in `NodeRegistry` |

So `main` cannot yet start a multi-node cluster that serves clients through `ferrolapd` configuration. See [distributed metadata design §2 and §4](../design/metadata.md) and the [phase 1 batch designs](../design/README.md).

## 5. Storage

- **Object storage first**: storage backends are accessed through the `object_store` abstraction. `[storage] backend` can be `memory`, `local`, or `s3`. The S3 backend is a self-contained client in `ferrolap-storage-api` and supports `http` and `https` endpoints.
- **Layers**: each table version is represented by an immutable Snapshot. A Snapshot references Manifests, and a Manifest lists Segments. A read is pinned to one Snapshot, which gives snapshot isolation. A commit updates the table head pointer with a single `MetaStore` batch write that carries `Expect` preconditions.
- **Column store**: `ferrolap-storage-columnar`. Segments are Parquet files. Supports the Duplicate model.
- **Row store (HSAP v1)**: `ferrolap-storage-row`, used by Primary Key / Unique Key tables (default `orientation=row`). It includes RowSegment, PkIndex, point lookup, and tombstone deletion, and supports `UPDATE` / `DELETE` by primary key and `REPLACE INTO`.
- **Hybrid row-column storage** (`orientation=hybrid`): `CREATE TABLE` succeeds and the metadata is recorded, but queries and writes return `Unsupported` (read path: `check_read_model` in `ferrolap-query/src/catalog.rs`; write path: `ferrolap-storage-api/src/phase0.rs`). **Planned** (phase 2).
- **Distribution unit**: bucket.
- **Caches**: snapshot cache (`SnapshotCache`), Parquet metadata cache (`[storage.cache] metadata_cache_size`), row-store serving cache (decoded PkIndex cache and RowSegment page cache), and Iceberg metadata cache. The column-store data block cache is **Planned** (phase 3).

See the [storage layer design](../design/storage-layer.md).

## 6. Metadata

- `MetaStore` (`ferrolap-catalog`) is the unified metadata KV abstraction. It provides `get`, `get_many`, `list`, `write_batch` with `Expect` preconditions, `next_id`, leases (`lease_grant` / `lease_keep_alive` / `lease_revoke`), and `watch`.
- Implementations: in-memory (for tests), `ferrolap-meta-local` (redb, standalone), and `ferrolap-meta-raft` (openraft).
- Catalog: the internal catalog is organized as catalog → Database → Table with monotonically increasing numeric IDs. External catalog records are also stored in metadata.
- Transactions: `TxnManager` handles begin, commit extras, abort, timeout reclamation, and startup cleanup, shared by the row and column stores. Load labels provide idempotency.

See the [distributed metadata design](../design/metadata.md) and [standalone MVP §5.5](../design/phase1-standalone-mvp.md).

## 7. External catalogs: read-only Iceberg

Iceberg external catalogs are read-only and use an in-house reader (`crates/ferrolap-query/src/iceberg/`); they do not depend on the `iceberg` crate. `CREATE EXTERNAL CATALOG` supports the `iceberg_filesystem` and `iceberg_rest` types. The warehouse can be on the local file system or S3, and REST and S3 support HTTPS. External table data can be read, time travel is supported, and the read-only metadata tables `<table>$snapshots`, `<table>$refs`, `<table>$history`, `<table>$manifests`, and `<table>$files` are available. Writes to tables in an external catalog are rejected as unsupported.

Iceberg writes are **Planned**. For why the reader is in-house, known risks, and whether to switch to the official library later, see the [M9 slice 1 design](../design/m9-iceberg-slice-1.md); later slices are in `docs/design/m9-iceberg-slice-2.md` through `m9-iceberg-slice-9.md`.

## 8. Planned and undelivered capabilities

| Capability | Status |
| --- | --- |
| In-house Processor graph scheduler (`ferrolap-exec`) | Planned; the crate does not exist on `main` |
| PostgreSQL protocol (`ferrolap-protocol-pg`) | Planned (phase 3); `[postgres] enabled = true` refuses startup |
| Hybrid row-column storage (`orientation=hybrid`) | Planned (phase 2) |
| Iceberg writes | Planned |
| Column-store data block cache | Planned (phase 3) |
| Arrow Flight SQL | Planned (phase 4) |
| `ferrolapd` multi-node assembly and `[cluster]` configuration | Partly landed, see §4.2 |
| `DphypJoinReorder`, `COM_STMT_RESET` | Deferred |
| Routine Load (Kafka) | Merged to main, not yet released (#288): default builds omit the Kafka backend (`CREATE ROUTINE LOAD` returns 1235 / 42000); enabling `ferrolap-load/kafka` links `rdkafka 0.39.0` and bundled `librdkafka` (plaintext only; Kafka credentials are not yet wired to Secret) |

Deferred and pending items follow [project conventions §10](../process/project-conventions.md).

## 9. Related documents

- [Architecture decisions and roadmap](architecture-decisions.md)
- [Phase 1 technical plan: standalone MVP](../design/phase1-standalone-mvp.md)
- [Storage layer design](../design/storage-layer.md)
- [Query engine design](../design/query-engine.md)
- [Distributed metadata design](../design/metadata.md)
- [Data ingestion design](../design/data-ingestion.md)
- [Phase 3 PostgreSQL protocol design](../design/phase3-postgresql-protocol.md)
- [Design index](../design/README.md)
