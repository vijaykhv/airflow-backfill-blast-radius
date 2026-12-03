<p align="center">
  <img src="docs/banner.svg" alt="airflow-backfill-blast-radius hero banner" width="100%">
</p>

<p align="center">
  <a href="https://github.com/vijaykhv/airflow-backfill-blast-radius/actions/workflows/ci.yml"><img src="https://github.com/vijaykhv/airflow-backfill-blast-radius/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://vijaykhv.github.io/airflow-backfill-blast-radius/"><img src="https://img.shields.io/badge/Interactive%20Explorer-GitHub%20Pages-0ea5e9?style=flat" alt="Interactive Explorer"></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.11%20%7C%203.12%20%7C%203.13-3776ab?style=flat" alt="Python Versions"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat" alt="MIT License"></a>
</p>

<p align="center">
  <strong>Cross-warehouse Airflow backfill idempotency and undeclared partition coupling analyzer</strong>
</p>

## The structural impossibility

An Airflow DAG dependency graph cannot reveal a downstream data corruption whose cross-warehouse partition coupling has no declared task edge.

Standard operational summaries look healthy right up to the moment downstream analytics or financial reports diverge. This repository builds an offline, deterministic verifier that isolates the exact failure mechanism and measures what standard telemetry cannot see.

## The uncomfortable numbers

- **Headline finding:** Airflow graph showed 2 downstream tasks, missing 5 cross-DAG consumers and duplicating 21 partitions. (baseline figure of 21; headline measurement: 21).
- **Larger-cohort stability:** Scaling the fixture confirms a larger-cohort value of 21.
- **Resolution floor:** On the committed fixture, every zero-defect claim carries an explicit resolution floor of 12.5%.
- **Verification proof:** 85 tests at 98.85% line coverage, backed by 4 deterministic experiments and 5 Architecture Decision Records. Every figure in this README is machine-checked in CI by `tools/check_numbers.py`.

## Quickstart

Prerequisites: Python 3.11+ (zero third-party runtime dependencies required).

```bash
git clone https://github.com/vijaykhv/airflow-backfill-blast-radius.git
cd airflow-backfill-blast-radius
pip install --no-deps -e .

# Produce the headline measurement in one command
PYTHONPATH=src python3 -m airflow_backfill_blast_radius.cli

# Run the full offline verification suite (hygiene, lint, pages, tests, receipts)
make verify
```

On Windows Command Prompt (without GNU `make`):

```bat
set PYTHONPATH=src && python -m airflow_backfill_blast_radius.cli
verify.bat
```

## Measured claims and trade-offs

| Experiment | Metric | Measured Value | Resolution Floor |
| --- | --- | --- | --- |
| Baseline seeded cohort | `duplicated_partitions_created` | 21 | 12.5% |
| Expanded 2x cohort | `duplicated_partitions_created` | 21 | 12.5% |
| Verification harness | Test & coverage gate | 85 tests (98.85% line coverage) | N/A |

<p align="center">
  <img src="docs/report_overview.svg" alt="airflow-backfill-blast-radius measured overview chart" width="100%">
</p>

## The bug the measurement found

**Backfilling a 7-day Glue partition silently doubled a Snowflake finance aggregate.** Re-running an upstream S3-to-Databricks task looked safe in the Airflow graph because the Snowflake finance rollup lived in a separate DAG with no ExternalTaskSensor. Because the downstream rollup used INSERT APPEND instead of partition-scoped MERGE, the backfill duplicated 7 daily partitions before anyone noticed in Power BI. This defect is pinned by a dedicated regression test in `tests/test_core.py` so it cannot silently return.

## Architecture

<p align="center">
  <img src="docs/architecture.svg" alt="airflow-backfill-blast-radius architecture diagram" width="100%">
</p>

```mermaid-source
flowchart LR
  A[DAG & Lineage Loader] --> B[Idempotency Scanner]
  B --> C[Blast-Radius Engine]
  C --> D[Receipts Gate]
```

## Interactive GitHub Pages Explorer

A self-contained, zero-CDN interactive report explorer is committed at `docs/index.html` alongside `docs/.nojekyll`. Once GitHub Pages is enabled on `main:/docs`, reviewers can inspect all experiment JSON receipts, architecture diagrams, and ADRs directly in the browser at [https://vijaykhv.github.io/airflow-backfill-blast-radius/](https://vijaykhv.github.io/airflow-backfill-blast-radius/).

## What this repository cannot measure

Blast-radius calculations are exact for declared dataset lineage manifests and SQL write modes, but cannot discover undocumented ad-hoc notebooks that read S3 or ADLS paths outside the catalog. See [ADR-003](docs/adr/ADR-003.md) for the full measurement boundary and what claims require live infrastructure.

## Repository layout and exit codes

- `src/airflow_backfill_blast_radius/`: Core deterministic engine, policy config, optional `airflow` adapter, and CLI.
- `sql/`: Production-aligned Snowflake / ANSI SQL schemas (`sql/schema.sql`) and diagnostic queries (`sql/queries.sql`).
- `experiments/run_all.py`: Deterministic experiment runner writing JSON receipts to `docs/experiments/`.
- `tools/`: Zero-dependency test runner (`run_tests.py`), AST linter (`check_lint.py`), hygiene gate (`check_repo_hygiene.py`), GitHub Pages link verifier (`verify_pages.py`), and receipts checker (`check_numbers.py`).

CLI exit codes:
- `0`: Audit completed normally.
- `1`: Invalid configuration or caller input rejected at the boundary.
- `2`: Audit completed in `--strict` mode and tripped the uncomfortable threshold.

## Tech stack

| Technology | Role | Why chosen here |
| --- | --- | --- |
| `Python 3.11+` | DAG + dataset lineage graph analyzer and backfill blast-radius engine | Cross-references declared task edges against actual S3/ADLS/Snowflake partition writes. |
| `SQL` | Partition write-mode inventory and idempotency risk register | Classifies APPEND vs OVERWRITE vs MERGE hazards across target tables. |
| `Airflow (adapter)` | DAG spec validator before optional airflow import | Checks schedule and catchup policies without needing a live Airflow metadata DB. |
| `Docker & Make` | Reproducible verification suite | Verifies blast-radius counts and undeclared edges offline. |

## Architecture Decision Records

- [ADR-001: Offline deterministic fixtures over live cloud dependencies](docs/adr/ADR-001.md)
- [ADR-002: Anchor-phrase receipts checked directly against README.md](docs/adr/ADR-002.md)
- [ADR-003: Explicit measurement boundary and resolution floor](docs/adr/ADR-003.md)
- [ADR-004: Boring choice: Python standard library core with optional airflow adapter](docs/adr/ADR-004.md)
- [ADR-005: Ratios and exact counts over wall-clock milliseconds](docs/adr/ADR-005.md)

## The Pivot and future work

- **Intentionally out of scope:** Live OpenLineage Marquez event listener and automatic Airflow task pausing.
- **Trigger condition:** Only add when an organization runs more than 100 cross-DAG datasets on OpenLineage.
- **First metric to watch in v2:** Track whether the real production resolution floor narrows below 0.5% over a 30-day shadow window before turning on automated blocking gates.
