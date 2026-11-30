# Databricks Incremental Ingestion Lab | Medallion Validation & Recovery V3

> **Portfolio project — read-only validation and supervised recovery decision support.** This repository is **not** an automated recovery or production ingestion engine.

**Python 3.10+ · Databricks / PySpark · Delta Lake tables · Bronze / Silver / Gold · SHA-256 lineage · unittest · Git**

**Code baseline:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4) (published on `main`).  
**Package metadata:** `medallion-lab-readonly`, version `0.1.0` in `pyproject.toml`. The documentation describes the subsequent V3 module implementation; it does **not** imply a package version change.  
**Validation:** 121/121 unit tests passed in my Databricks workspace; separate Spark read-only integration reported consistent preliminary evidence for a controlled three-row batch. See the [validation report](docs/validation_report.md).

## Why this project exists

An incremental load may be marked as complete while downstream tables, audit records, or lineage are inconsistent. Re-running such a load blindly can duplicate or misattribute data. This laboratory packages the **inspection** part of the problem into reusable Python modules: determine whether a controlled batch is complete, trace its source occurrences, cross-check expected destinations, and choose a **non-writing** outcome.

### What the project demonstrates

- Medallion-oriented validation across existing Bronze, Silver, and Gold Delta tables, plus a quality-audit table.
- Preflight checks for load state, row counts, origin identity and inconsistent metadata.
- Deterministic occurrence identifiers built from the source namespace, file hash and line number.
- Conservative evidence checks, including duplicate/colliding business identifiers, lineage metadata, expected destinations, quantities, prices and totals.
- A fail-closed V3 executor that rejects unsafe configurations or inconsistent evidence, or recommends supervised review.
- Regression tests using dependency injection and a separate live Spark read-only integration check.
- Controlled Git changes, with two local notebooks intentionally excluded from the published commit.

## Architecture

```mermaid
flowchart TD
    C[(Ingestion control)] --> P[Preflight V3]
    B[(Bronze sales)] --> P
    C --> E[Evidence Collector V3]
    B --> E
    L[(Occurrence lineage)] --> E
    S[(Silver sales)] --> E
    G[(Gold sales fact)] --> E
    A[(Quality audit)] --> E
    P --> X[Executor V3]
    E --> X
    X -->|Consistent completed load| OK[Do not reprocess]
    X -->|Partial state| RV[Supervised review only]
    X -->|Invalid/ambiguous evidence| BL[Block]
```

**Important distinction:** Bronze/Silver/Gold and the persisted lineage are **pre-existing laboratory data**. The V3 package reads and evaluates them; it does not create, populate, refresh, or repair these tables.

### Six inspected tables

| Purpose | Delta table | Key lineage / scope note |
| --- | --- | --- |
| Load control | `workspace.bronze.controle_ingestao_arquivos_lab` | `id_carga`, source metadata, SHA-256 and processing counters |
| Source rows | `workspace.bronze.vendas_incremental_lab` | `id_carga`, `arquivo_origem`, `linha_origem`, `id_venda` |
| Accepted rows | `workspace.silver.vendas_incremental_lab` | `id_venda`, `arquivo_origem`; **no `id_carga`** |
| Rejected rows | `workspace.silver.auditoria_qualidade` | `id_venda`, `arquivo_origem`, quality reason |
| Sales fact | `workspace.gold.fato_vendas_incremental_lab` | `id_venda`; **no transaction-level `id_carga` / `id_ocorrencia`** |
| Occurrence lineage | `workspace.bronze.linhagem_ocorrencias_lab` | `id_ocorrencia`, load, source hash, line and expected destination |

The Evidence Collector checks for business-ID reuse across Bronze loads and treats ambiguity as a blocker. Even when the current rows reconcile, the Gold table's schema **does not establish transaction-level ownership** of a particular load.

## Repository layout

The GitHub repository has an additional top-level directory named `databricks-ingestao-incremental/` (the repository root only holds a short README, the license and `.gitignore`). The paths below are relative to **that inner project directory**. This tree represents the reviewed documentation release layout; the pinned code commit predates the documentation update.

```text
README.md
EXECUTAR_NO_DATABRICKS.py     # Historical V2 demonstration; not a V3 runner
pyproject.toml
docs/
  manual_tecnico.md          # Technical reference (PT-BR); V2 history + V3
  test_results.txt           # Historical 29-test V2 output (preserved)
  validation_report.md       # V3 validation evidence (EN)
  architecture.md            # Architecture, diagrams, trust boundaries (EN)
  troubleshooting.md         # Observed issues and fixes (PT-BR)
  screenshot_capture_plan.md # Authentic screenshots: capture and redaction plan (PT-BR)
  portfolio_summary.md       # Interview and CV positioning (EN)
src/medallion_lab/
  config.py
  preflight.py
  reconcile.py
  decision_engine.py
  lineage.py
  executor.py
  preflight_v3.py
  recovery_planner_v3.py
  recovery_validator_v3.py
  evidence_collector_v3.py
  executor_v3.py
tests/
  test_decision_engine.py
  test_executor.py
  test_lineage.py
  test_recovery_planner_v3.py
  test_recovery_validator_v3.py
  test_preflight_v3.py
  test_executor_v3.py
  test_evidence_collector_v3.py
  test_executor_collector_v3.py
```

### V2 and V3 responsibilities

| Component | Primary responsibility |
| --- | --- |
| `preflight.py`, `reconcile.py`, `decision_engine.py`, `executor.py` | Original V2 read-only validation path |
| `lineage.py` | Deterministic occurrence IDs and existing-lineage inspection |
| `recovery_planner_v3.py` | Pure decision based on load state and counters; never triggers recovery |
| `preflight_v3.py` | Reads load control and Bronze, determines V3 preflight state |
| `recovery_validator_v3.py` | Pure classification for a single occurrence |
| `evidence_collector_v3.py` | Reads six tables, checks source identity and expected downstream evidence |
| `executor_v3.py` | Orchestrates V3 preflight and collector, then produces a fail-closed decision |

The supported **default V3 Spark path** runs the Evidence Collector after a valid preflight result. A historically compatible mocked-preflight path can omit the collector, but it reports `evidencias_verificadas=False`; do not use it as proof of live integration.

## Reproduce the unit tests

From the inner project directory (the one containing `pyproject.toml`):

```bash
PYTHONPATH=src python -m unittest discover -s tests -p 'test_*.py' -v
```

On Windows PowerShell:

```powershell
$env:PYTHONPATH = 'src'
python -m unittest discover -s tests -p 'test_*.py' -v
```

The 121 recorded unit tests use pure Python / mocked data access and **do not validate a live Spark session**. V3 preflight imports PySpark, so the environment used to run the **full suite** must provide a compatible PySpark installation (as the Databricks runtime does). `pyproject.toml` does not declare PySpark as a package dependency; ensure the runtime provides it. Run tests in a clean Python session to avoid cached imports of older module versions.

**Recorded result:** 121 tests, 0 failures, 0 errors, 0 skipped. This result was reported from the Databricks notebook run; no CI workflow is published at this baseline. The committed `docs/test_results.txt` still contains the earlier 29-test V2 run.

## Reproduce the read-only V3 evaluation in Databricks

**Prerequisites:** an existing, accessible Databricks workspace with the six expected tables and the controlled load ID below. The code does not provision sample tables. Use a Python notebook with `spark` available and permission to read those tables. Never execute an unrelated historical notebook with **Run all**, since it may contain DDL/DML cells.

```python
import sys
from pathlib import Path

# Change to your actual Git folder / inner project directory.
PROJECT_ROOT = Path('/Workspace/Users/<your-user>/<git-folder>/databricks-ingestao-incremental')
sys.path.insert(0, str(PROJECT_ROOT / 'src'))

from medallion_lab.executor_v3 import executar_pipeline_v3
from medallion_lab.evidence_collector_v3 import EvidenceCollectorConfigV3

load_id = 'CARGA_LAB_RECOVERY_V3_001'
report = executar_pipeline_v3(
    spark_session=spark,
    id_carga=load_id,
    config_collector=EvidenceCollectorConfigV3(dry_run=True, max_registros=1000),
)

print(report)
assert report['modo'] == 'DRY_RUN'
assert report['status_executor'] == 'CONCLUIDO_SEM_ESCRITA'
assert report['decisao_final'] == 'CONCLUIDO_SEM_REPROCESSAR'
assert report['evidencias_verificadas'] is True
assert report['escritas_delta'] == 0
```

These assertions are specific to the known, **already-completed** laboratory load. A different load may be blocked or require supervised review: that is expected behavior, not a test failure. A report's `escritas_delta=0` is the executor's declared operation count, not an independent platform-wide audit.

### Recorded controlled-load result

| Metric | Observed |
| --- | ---: |
| Bronze rows | 3 |
| Lineage occurrences | 3 |
| Silver accepted rows | 2 |
| Gold sales rows | 2 |
| Quality-audit rows | 1 |
| Evidence occurrences marked complete | 3 |
| Unit tests | 121 / 121 |
| V3 live Spark executor elapsed time | 3.717 s |
| Executor outcome | `CONCLUIDO_SEM_ESCRITA` |
| Final decision | `CONCLUIDO_SEM_REPROCESSAR` |

This is a **small controlled functional sample**, not a performance benchmark. The full validation narrative, test breakdown, and known gaps are in [the validation report](docs/validation_report.md).

## Documentation and evidence

- [Technical manual (Portuguese)](docs/manual_tecnico.md) — module contracts, examples, limitations and observed troubleshooting.
- [Architecture (English)](docs/architecture.md) — component boundaries, Mermaid diagrams and trust model.
- [Validation report (English)](docs/validation_report.md) — recorded 121-test regression, Spark integration and publication evidence.
- [Troubleshooting (Portuguese)](docs/troubleshooting.md) — observed failures versus mocked negative tests.
- [Screenshot plan (Portuguese)](docs/screenshot_capture_plan.md) — authentic-image checklist; screenshots are **not** bundled in this documentation release.
- [Portfolio summary (English)](docs/portfolio_summary.md) — concise evidence-backed career narrative.
- [Historical V2 test log](docs/test_results.txt) — earlier 29-test output, not the full V3 suite.

Documentation describes the pinned code baseline and user-supplied Databricks validation outputs. It does not reproduce the uncommitted notebook logs, or supply an independent audit of the Databricks workspace.

## Safety model and known limitations

- **Read-only / DRY_RUN (default implementations):** V3 implementation performs Spark table reads and Python evaluation; it contains no pathway to ingest or rewrite Delta tables. `dry_run=False` is rejected. **Dependency-injected callbacks are not sandboxed:** callers must supply only trusted, read-only implementations.
- **Fail-closed:** malformed or conflicting evidence blocks a successful decision; partial loads do **not** trigger automatic recovery.
- **Gold provenance:** `ligacao_transacional_gold_comprovada=False`. The Gold schema does not prove transaction-level membership of a given load.
- **CSV source verification:** `hash_bytes_csv_recalculado=False`. The SHA-256 from load control was checked for format and consistency with lineage, not recomputed from original file bytes in this validation.
- **Concurrence/idempotency:** the package does not establish cross-table atomicity, concurrent-writer serialization, or production-safe replay.
- **No operational orchestration:** no job scheduling, monitoring service or CI/CD execution is evidenced in the published project.
- **Notebooks:** two untracked notebook files were deliberately excluded from commit `49eceb9`; their contents are not part of the public baseline.

## Roadmap (not implemented)

1. Version and document reproducible isolated Spark fixtures, including cross-load collision and malformed data cases.
2. Add transaction-aware provenance or a documented immutable publication identity for downstream facts.
3. Recalculate the original source-file digest at the ingestion boundary and document the trust model.
4. Consider CI, deployment controls, concurrency testing and a separate, explicitly approved supervised recovery implementation.
5. Add real, redacted Databricks screenshots and a detailed bilingual engineering manual.

## Evidence and project links

- [V3 integration commit](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)
- [Source code and tests](https://github.com/isaias-cmyk/databricks-ingestao-incremental/tree/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental)
- [Validation report and acceptance evidence](docs/validation_report.md)

---

**Evidence scope:** the controlled V3 read-only laboratory scenario was validated using the Databricks notebook output I recorded; four integration-related source/test files were published in the pinned code commit. This documentation does not claim automatic recovery or independent verification of production readiness.
