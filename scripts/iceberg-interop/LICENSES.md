# Iceberg 互通夹具生成脚本依赖与许可证清单

本清单对应 `scripts/iceberg-interop/requirements.txt`（由 `/opt/ferrolap/venv-iceberg-interop` 冻结生成）。
所有包均为免费开源包，许可证均与 Apache-2.0 兼容（无 GPL/LGPL/AGPL）。

> 说明：仅用于本机重新生成测试夹具；Ferrolap 的 Rust 测试、CI 与官方检查直接读取仓库内已提交的夹具与 `golden.json`，不依赖 Python。

| 包名 | 固定版本 | 许可证 |
| --- | --- | --- |
| annotated-types | 0.8.0 | MIT |
| cachetools | 8.0.5 | MIT |
| certifi | 2026.11.20 | MPL-2.0 |
| charset-normalizer | 3.5.3 | MIT |
| click | 8.5.1 | BSD-3-Clause |
| fsspec | 2026.9.0 | BSD-3-Clause |
| idna | 3.22 | BSD-3-Clause |
| markdown-it-py | 4.4.0 | MIT |
| mdurl | 0.1.2 | MIT |
| mmh3 | 5.3.2 | MIT |
| pyarrow | 27.0.0 | Apache-2.0 |
| pydantic | 2.14.4 | MIT |
| pydantic_core | 2.50.5 | MIT |
| Pygments | 2.21.1 | BSD-2-Clause |
| pyiceberg | 0.12.0 | Apache-2.0 |
| pyiceberg-core | 0.10.1 | Apache-2.0 |
| pyparsing | 3.3.4 | MIT |
| pyroaring | 1.2.0 | MIT |
| python-dateutil | 4.0.0 | BSD-3-Clause |
| requests | 2.34.2 | Apache-2.0 |
| rich | 15.0.0 | MIT |
| SQLAlchemy | 2.1.10 | MIT |
| strictyaml | 1.7.3 | MIT |
| tenacity | 9.2.1 | Apache-2.0 |
| typing-inspection | 0.4.5 | MIT |
| typing_extensions | 4.16.0 | PSF-2.0 |
| tzdata | 2026.6 | Apache-2.0 |
| urllib3 | 2.8.1 | MIT |
| zstandard | 0.26.0 | BSD-3-Clause |

注：`certifi` 为 `requests` 的传递依赖，采用 MPL-2.0（文件级弱著佐权，Apache 基金会 Category B，作为未修改的传递依赖与 Apache-2.0 兼容）。
