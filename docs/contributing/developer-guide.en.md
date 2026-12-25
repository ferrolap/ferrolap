---
title: Developer Guide
lang: en
source: developer-guide.md
status: draft
owner: 架构师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# Developer Guide

> **Baseline**: written against the code, scripts, and configuration on `origin/main` `4ec76ee`. Every command listed here has been checked in the repository.
> **Readers**: developers building, testing, or submitting changes in this repository for the first time.
> **Related documents**: [Documentation layout and writing conventions](doc-conventions.md) (includes the contributing guide), [Project conventions](../process/project-conventions.md), [Architecture overview](../architecture/overview.en.md).

Rules for commits, branches, review, pre-merge checks, dependencies, and CI follow the [project conventions](../process/project-conventions.md). Documentation layout and writing rules follow the [documentation conventions](doc-conventions.md). Both are in Chinese. This guide only explains how to do things and does not repeat those conventions.

## 1. Repository layout

| Path | Contents |
| --- | --- |
| `Cargo.toml`, `Cargo.lock` | Workspace definition and unified dependency versions |
| `rust-toolchain.toml` | Pinned Rust toolchain version and components |
| `rustfmt.toml` | Formatting configuration |
| `deny.toml` | cargo-deny license, advisory, and dependency policy |
| `conf/ferrolap.toml` | Sample configuration |
| `crates/` | The 19 workspace crates, listed below |
| `scripts/` | `check-deps.sh` (dependency-direction check), `check-license.sh` (benchmark data license guard) |
| `tests/sqllogictest/` | Self-written SQL regression cases (`.slt`) |
| `tests/clients/` | Probe scripts for the MySQL client, JDBC, Python, and other clients |
| `benchmarks/` | Benchmark scripts and self-written table definitions; third-party query text and data sets are fetched at runtime |
| `docs/` | Documentation: architecture, design, user guide, reference, operations, testing, process, and conventions |
| `website/` | Documentation site scaffold (Docusaurus) |
| `.github/workflows/` | `docs-build.yml`, which only builds the documentation site; CI is currently disabled per the project conventions |

For crate responsibilities and dependency direction, see [Architecture overview §2](../architecture/overview.en.md).

| Group | Crates |
| --- | --- |
| Foundation | `ferrolap-common`, `ferrolap-types` |
| Metadata and catalog | `ferrolap-catalog`, `ferrolap-meta-local`, `ferrolap-meta-raft` |
| Storage | `ferrolap-storage-api`, `ferrolap-storage-columnar`, `ferrolap-storage-row` |
| SQL and query | `ferrolap-sql`, `ferrolap-stats`, `ferrolap-optimizer`, `ferrolap-query`, `ferrolap-session` |
| Protocol and ingestion | `ferrolap-protocol`, `ferrolap-protocol-mysql`, `ferrolap-http`, `ferrolap-load` |
| Process and testing | `ferrolap-server` (`ferrolapd`), `ferrolap-testkit` |

## 2. Build requirements

- **Rust**: `rust-toolchain.toml` pins `channel = "1.100.0"` and includes the `rustfmt` and `clippy` components; with `rustup` installed, that version is used automatically. `rust-version` in `Cargo.toml` is `1.94`, the declared minimum supported version.
- **C compiler**: required. `ring`, `zstd-sys`, and `libz-sys` in the dependency graph compile native code through `cc`, and linking is driven by the C compiler.
- **g++ and make**: the project and documentation conventions state that all-features builds need g++ and make, because the Kafka feature compiles librdkafka. On current `main`, the `kafka` feature of `ferrolap-load` is empty and `Cargo.lock` contains no `rdkafka`. Only after Routine Load (S1-L7) attaches `rdkafka` to that feature will `--all-features` compile steps need g++ and make. Checks that only resolve dependencies without compiling (`scripts/check-deps.sh`, `cargo deny`) do not need them.
- **Python 3**: `scripts/check-deps.sh` and `scripts/check-license.sh` embed Python scripts.
- **cargo-deny**: `cargo deny check` requires cargo-deny to be installed.

## 3. Build

```bash
cargo build --release --bin ferrolapd
```

During development you can check a single crate:

```bash
cargo check -p ferrolap-types --locked --offline
```

For starting `ferrolapd` from source, see [Quick Start](../user-guide/quick-start.en.md).

## 4. Tests

### 4.1 All tests

```bash
cargo test --workspace --locked --offline --all-targets
```

To run one crate or one test target:

```bash
cargo test -p ferrolap-server --locked --offline --test startup
```

### 4.2 SQL regression (sqllogictest)

```bash
cargo test --locked --offline -p ferrolap-testkit --test sqllogictest
```

The driver runs every `.slt` file under `tests/sqllogictest/` against an in-process memory engine, an in-process columnar engine, and a MySQL protocol client. Append `self_authored_sqllogictests` to run only the in-process cases, or `协议` to run only the protocol cases. The case syntax is described in [tests/sqllogictest/README.md](../../tests/sqllogictest/README.md). Protocol cases need to listen on and connect to a temporary port on `127.0.0.1`.

### 4.3 Tests that need external services

S3 cases that connect to a local MinIO are marked `#[ignore]`, so the default `cargo test` does not run them. To run them, set `FERROLAP_TEST_S3_ENDPOINT`, `FERROLAP_TEST_S3_BUCKET`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`, and add `-- --ignored`, for example:

```bash
cargo test -p ferrolap-storage-api --locked --offline -- --ignored s3_minio
```

These cases live in `ferrolap-storage-api`, `ferrolap-storage-columnar`, and `ferrolap-server`. If they are run explicitly without those environment variables, they fail instead of being silently skipped. Other S3 tests use in-process stand-ins and need no external service.

There are also `#[ignore]` cases meant to be run manually on demand, such as the local sampling tier of the row-store hot-cache point lookup:

```bash
cargo test -p ferrolap-storage-row --test s1f5_point_lookup_hot_cache_slo --release -- --ignored --nocapture
```

Client probe scripts and the client versions they need are described in [tests/clients/README.md](../../tests/clients/README.md).

## 5. Pre-merge checks

The items of the full check are listed in [project conventions §3.1](../process/project-conventions.md). Common local commands:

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

- `cargo fmt --check` checks formatting.
- The two `cargo clippy` commands check default features and all features.
- `cargo test --doc` runs documentation tests.
- `cargo build --workspace --all-targets` corresponds to the all-targets build in the full check.
- `scripts/check-deps.sh` checks dependency direction for both the default and all-features dependency graphs.
- `cargo deny --all-features check` is the all-features cargo-deny run; `--all-features` must come before `check`.
- On current `main`, both `cargo deny check` and `cargo deny --all-features check` report advisories FAILED because of RUSTSEC-2026-0649, RUSTSEC-2026-0650, and RUSTSEC-2026-0659 in `serde_json` 1.0.154, while bans, licenses, and sources are ok. An advisories failure is handled according to [project conventions §4](../process/project-conventions.md).
- `scripts/check-license.sh` is the license guard; `--self-test` runs its self-test.

Local runs usually add `--locked --offline`.

## 6. Commits and review

For branches, the language of commit messages, how fixes are added as new commits, how PRs are merged, and the read-only review rules, see [project conventions §1 and §2](../process/project-conventions.md) and [documentation conventions §8.1](doc-conventions.md). Adding or upgrading dependencies, and using paid resources, requires Wei's approval first, per [project conventions §6 and §7](../process/project-conventions.md).

## 7. Documentation contributions

- Documentation layout, file naming, front matter, Chinese/English pairing, and writing style are in the [documentation conventions](doc-conventions.md).
- An English paired page sits in the same directory as the Chinese page, with `.en` added to the file name, for example `quick-start.md` and `quick-start.en.md`.
- Terminology follows the [glossary](../glossary.md).
- Documentation does not mention or compare other database products; see [project conventions §8](../process/project-conventions.md).
- For building the documentation site locally, see [website/README.md](../../website/README.md).

## 8. Related documents

- [Documentation layout and writing conventions](doc-conventions.md)
- [Project conventions](../process/project-conventions.md)
- [Architecture overview](../architecture/overview.en.md)
- [Quick Start](../user-guide/quick-start.en.md)
- [Documentation index](../README.md)
