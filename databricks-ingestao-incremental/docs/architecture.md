# Architecture — Databricks Incremental Ingestion Lab / Recovery V3

**Document:** reference architecture · **Language:** English  
**Audited code baseline:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4) on `main`.  
**Deployment claim:** none. V3 is **read-only assessment**, not an automated recovery or ingestion system.

## 1. Purpose and design boundary

The project examines whether a previously loaded, controlled incremental batch is consistent with its recorded load-control state, Bronze source rows, persisted occurrence lineage, and downstream Silver, Gold and quality-audit rows. It returns a conservative **non-writing decision** for the evidence observed: refrain from reprocessing, require supervised review, or block. The tables already exist in a separate Databricks laboratory. The V3 Python package is not the code that created or populated them.

### Goals

- Validate the status and accounting counters of a known load before any further action.
- Identify each Bronze source occurrence using a stable source namespace, source-file hash and source line number.
- Correlate occurrence metadata against persisted lineage and check expected destination records conservatively.
- Block inconsistent, ambiguous or unsupported evidence rather than guessing.
- Keep the validation workflow in `DRY_RUN` without side effects.
- Support focused mocked unit tests and a separately executed live Spark read-only integration test.

### Non-goals

- Automatic ingestion, retry, rollback, repair, or DML/DDL against Delta.
- Exactly-once transactional guarantees across multiple Delta tables.
- Transaction-level proof of Gold ownership for a given load.
- Recomputing the SHA-256 digest of the raw CSV bytes.
- Creating tables, scheduling jobs, providing CI/CD, or provisioning a Databricks workspace.

## 2. Context diagram

```mermaid
flowchart LR
    Operator[Engineer / notebook operator] -->|id_carga, dry_run=True| EX[Recovery V3 Executor]
    EX --> PF[Preflight V3]
    EX --> EC[Evidence Collector V3]
    PF --> CT[(Load control)]
    PF --> BR[(Bronze)]
    EC --> CT
    EC --> BR
    EC --> LN[(Occurrence lineage)]
    EC --> SI[(Silver)]
    EC --> GO[(Gold)]
    EC --> AU[(Quality audit)]
    EX --> RESULT[Read-only decision report]
    RESULT --> Operator
```

All six data-source relationships above are **reads**. The arrows to data stores do not denote writes or data lineage *produced by* the V3 executor. Gold and Silver were populated in a prior lab workflow.

## 3. Data architecture and scope

| Layer / role | Actual object | Selected fields | Join/identity caveat |
| --- | --- | --- | --- |
| Load control | `workspace.bronze.controle_ingestao_arquivos_lab` | `id_carga`, file metadata, hash, counters, state | Exactly one control row per evaluated load required |
| Bronze | `workspace.bronze.vendas_incremental_lab` | `id_carga`, `id_venda`, `linha_origem`, `arquivo_origem`, product, quantity | Source occurrence is tied to a load and line |
| Persisted lineage | `workspace.bronze.linhagem_ocorrencias_lab` | `id_ocorrencia`, `id_carga`, file hash, source/line, expected destination | Checks metadata consistency, not Gold transaction membership |
| Silver | `workspace.silver.vendas_incremental_lab` | numeric `id_venda`, product, quantity, prices, total, source filename | No `id_carga` field |
| Gold | `workspace.gold.fato_vendas_incremental_lab` | numeric `id_venda`, product, quantity, prices, total | No `id_carga`, `id_ocorrencia` or source filename |
| Quality audit | `workspace.silver.auditoria_qualidade` | textual `id_venda`, product, quantity, rejection reason, source filename | Existing rejection evidence, not created by V3 |

**A critical architectural limitation:** `id_venda` is used as a correlation key at downstream layers. The collector explicitly searches Bronze across batches for reused sale IDs and blocks cross-load ambiguity. Nevertheless, a correlated Gold row is **not proof of a particular Delta transaction's provenance**. The outputs deliberately keep `ligacao_transacional_gold_comprovada=False`.

### The controlled batch

The independently reported live Spark integration (step `40.23.66.2`) used `CARGA_LAB_RECOVERY_V3_001` and returned Bronze **3**, lineage **3**, Silver **2**, Gold **2**, quality audit **1**. Sale IDs `9301` and `9302` had expected destination `GOLD`; `9303` had destination `AUDITORIA`. These are observed results for a small prepared load, not representative of the project's capacity at scale.

## 4. Component boundaries

```mermaid
flowchart TB
    EX[executor_v3.py] -->|1 - evaluate state| PF[preflight_v3.py]
    PF --> RP[recovery_planner_v3.py - pure]
    EX -->|2 - conditional on valid preflight| EC[evidence_collector_v3.py]
    EC --> LI[lineage.py - deterministic identity]
    EC --> RV[recovery_validator_v3.py - pure]
    EX --> DEC[Combined evidence and non-writing decision]
    V2[V2: preflight / reconcile / decision_engine / executor] -.->|maintained separately| EX
```

| Module | Reads Spark? | Writes? | Responsibility |
| --- | --- | --- | --- |
| `config.py` | No | No | Immutable Preflight/Reconcile/Lineage configuration |
| `recovery_planner_v3.py` | No | No | Validate state/counters; return a decision literal |
| `preflight_v3.py` | Yes | No | Inspect control and Bronze aggregates for one `id_carga` |
| `lineage.py` | Its persisted-lineage reader does | No | Stable occurrence-ID hashing and read-only lineage checks |
| `recovery_validator_v3.py` | No | No | Classify an occurrence from verified counts and divergence flag |
| `evidence_collector_v3.py` | Yes (default reader) | No | Read six tables; validate identities, consistency and destinations |
| `executor_v3.py` | Via dependencies | No | Validate contracts, orchestrate evidence, return final report |
| `executor.py` and V2 modules | Some read | No in current package | Historical V2 verification path, not the V3 orchestrator |

**Package interface detail:** the committed `medallion_lab/__init__.py` exports V2 symbols; V3 functions must be imported from their modules directly. This documentation does not change any Python API.

## 5. Runtime sequence and branching

```mermaid
sequenceDiagram
    participant O as Operator
    participant X as Executor V3
    participant P as Preflight V3
    participant E as Evidence Collector V3
    participant D as Six Delta tables
    O->>X: executar_pipeline_v3(spark, id_carga, config_collector)
    X->>X: Validate id_carga, DRY_RUN, callable dependencies
    alt Unsafe arguments
        X-->>O: BLOQUEADO_* / no Spark reads
    else Valid arguments
        X->>P: Read-only preflight
        P->>D: Read control + Bronze
        D-->>P: State, counters
        P-->>X: Preflight report
        alt Preflight inconsistent
            X-->>O: BLOQUEADO_* (collector not called)
        else Preflight admissible
            X->>E: Collect read-only evidence
            E->>D: Read control, Bronze, lineage, Silver, Gold, audit
            D-->>E: Records within bounded reads
            E-->>X: Preliminary evidence + occurrences
            X->>X: Check counts, IDs, destinations, flags, problems
            alt Completed + consistent
                X-->>O: CONCLUIDO_SEM_ESCRITA
            else Partial + admissible
                X-->>O: AGUARDANDO_REVISAO
            else Inconsistent/exception
                X-->>O: BLOQUEADO_* or ERRO
            end
        end
    end
```

The collector is **conditionally invoked**: the executor only advances if `_decidir_resultado_v3()` returns `CONCLUIDO_SEM_REPROCESSAR` or `AGUARDANDO_RECUPERACAO_SUPERVISIONADA`. If a custom preflight is injected without a collector function, the code retains a **legacy mocked-test compatibility path** and marks `evidencias_verificadas=False`. That path is not valid evidence of a real integration test.

## 6. Deterministic occurrence identity

The function `lineage.gerar_id_ocorrencia(fonte, hash_arquivo, linha_origem)`:

1. Rejects a blank source namespace.
2. Requires a 64-digit hexadecimal hash string.
3. Requires `linha_origem` to be a positive integer (not a boolean).
4. Builds compact JSON over `[fonte, hash_arquivo.lower(), linha_origem]`.
5. Computes SHA-256 of that UTF-8 representation.

```mermaid
flowchart LR
    S[Source namespace] --> J[Canonical compact JSON array]
    H[File hash metadata - lowercase] --> J
    L[Positive source line] --> J
    J --> D[SHA-256 digest]
    D --> I[id_ocorrencia]
```

The digest is stable **under stable inputs**. It is not the content hash of the original CSV itself; the code compares the control's reported hash to lineage metadata but does not read raw CSV bytes. A persisted occurrence may be unique even when downstream transactional ownership remains uncertain.

## 7. Evidence collection: controls and trust boundaries

The default collector uses Spark `table()`, `select()`, `filter()`, `limit(max_registros + 1)` and `collect()`. If the selected result is larger than the configured limit, it **raises/blocks** instead of silently truncating for a false success. Configured limits are integers from 1 to 1000. The permitted table-name format is a three-part identifier `catalog.schema.table`; the implementation does not permit arbitrary SQL strings as table names.

Specific checks include:

- Exactly one load-control row and non-empty source-file metadata.
- Valid hexadecimal hash format in control (not independent re-hashing).
- Canonical positive Bronze sale IDs, compatible with BIGINT; unique original lines and source-occurrence identities.
- Reused/ambiguous sale IDs across Bronze loads block ownership assumptions.
- One-to-one expected occurrence IDs in persisted lineage with matching namespace, file hash, source file and source line.
- Distinct expected destinations `GOLD` and `AUDITORIA` and corresponding lineage states.
- Accepted rows have correct Silver and Gold counts, matching product, quantity, price and monetary totals.
- Rejected rows have an audit entry with reason `PRODUTO SEM CADASTRO` and a non-empty lineage rejection reason.
- Any missing, duplicate, contradictory or malformed evidence is a blocker.

**Injected-dependency boundary:** the default `fn_preflight`, `fn_collector` and Spark reader are read-only, but user-supplied callbacks are **not sandboxed or audited for side effects**. Do not inject unknown functions or infer that `dry_run=True` can constrain arbitrary external Python code. Also, the legacy mock-compatible path must not be treated as an integrated result unless `evidencias_verificadas=True`.

**Trust boundary:** read-only inspection of existing tables cannot prove they reflect a single consistent multi-table transaction. Unity Catalog access controls, Delta version consistency, isolated transactions, and source-file immutability are external requirements not supplied by the V3 code. `escritas_delta=0` is a **report field** plus an observed property of the inspected code paths; it is not a workspace-wide audit log.

## 8. Decision contract and failure behavior

| Condition | `status_executor` | `decisao_final` | Safe interpretation |
| --- | --- | --- | --- |
| Completed preflight and consistent evidence | `CONCLUIDO_SEM_ESCRITA` | `CONCLUIDO_SEM_REPROCESSAR` | Do not reprocess this known load |
| Admissible partial preflight, consistent evidence | `AGUARDANDO_REVISAO` | `AGUARDANDO_RECUPERACAO_SUPERVISIONADA` | Human-reviewed recovery planning only |
| Preflight invalid, unsafe config or inconsistent evidence | `BLOQUEADO` | `BLOQUEADO_*` | Investigate without mutation |
| Runtime/dependency exception | `ERRO` | `BLOQUEADO_FALHA_EXECUTOR_V3` | Inspect error report and environment |

The executor checks evidence identity (`id_carga`), strict `dry_run=True`, zero declared writes, explicit false provenance/CSV-byte flags, independent count reconciliation, unique occurrence IDs, all occurrences complete and free of problems, and expected destination distribution. Failures short-circuit before granting a successful decision.

## 9. Tests, live evidence and version history

| Evidence | Recorded result | Nature |
| --- | --- | --- |
| V2 unit tests | 29 passed | Historical output in committed `docs/test_results.txt` |
| V2 + initial V3 | 75 passed | User-reported earlier regression |
| V2 + V3 + Evidence Collector | 99 passed | User-reported stage `40.23.65.9` |
| Full integrated suite | **121 passed** (0 failures, 0 errors, 0 skipped) | User-reported stage `40.23.66.1C`; mocked unit tests |
| Collector live Spark read-only | 3/3 complete occurrences, no reported errors | Stage `40.23.65.8` |
| Integrated executor live Spark | **3.717 s**, completed, `evidencias_verificadas=True` | Stage `40.23.66.2` |
| Git commit and push | `49eceb979796123c56e6a978fe507ff4c473b6d4` on `main` | GitHub-read confirmation |

The 121 tests cover contract validation and negative paths, not 121 independent live Delta scenarios. A single 3-record Spark run is not a performance, concurrency, or recovery benchmark. The first 121-test attempt failed due to a **cached old Python module**; reloading the module and test imports resolved it without changing the code.

## 10. Reproducing the read-only V3 evaluation

**Prerequisites:** existing Databricks workspace, PySpark session `spark`, `SELECT` access to all six configured tables, the specific controlled load already available. The repository does **not** contain sample Delta tables or data-provisioning scripts sufficient to reproduce these exact live counts in a fresh workspace.

From the **inner** project folder, with a PySpark-capable Python 3.10+ runtime, the historical test command is:

```bash
PYTHONPATH=src python -m unittest discover -s tests -p 'test_*.py' -v
```

In a clean Databricks Python notebook:

```python
import sys
from pathlib import Path

# Configure the INNER project path BEFORE importing the package.
PROJECT = Path('/Workspace/Users/<user>/<git-folder>/databricks-ingestao-incremental')
if str(PROJECT / 'src') not in sys.path:
    sys.path.insert(0, str(PROJECT / 'src'))

from medallion_lab.executor_v3 import executar_pipeline_v3
from medallion_lab.evidence_collector_v3 import EvidenceCollectorConfigV3

report = executar_pipeline_v3(
    spark_session=spark,
    id_carga='CARGA_LAB_RECOVERY_V3_001',
    config_collector=EvidenceCollectorConfigV3(
        dry_run=True, max_registros=1000
    ),
)
print(report)
assert report['modo'] == 'DRY_RUN'
assert report['escritas_delta'] == 0
```

Never run entire historical notebooks containing DML/DDL. If the module signature is stale after a file replacement, restart the Python session or `importlib.reload` the module and reload the test imports as needed.

## 11. Evolution roadmap and explicit limitations

- **Identity propagation:** move occurrence/load identifiers downstream and identify the Delta version or transaction involved, then validate with controlled test fixtures.
- **Original bytes:** calculate and compare the digest of the source-file bytes under a stable source/immutability policy.
- **Transactional consistency:** define cross-table snapshot and concurrency semantics; Delta ACID on one table does not automatically create a single atomic transaction across all inspected tables.
- **Supervised recovery specification:** design explicit approvals, audit logging, rollback and idempotency before implementing any write pathway.
- **Integration/load tests:** isolated Spark fixtures for partial failure, duplicates and concurrency, in an environment where writes are separately approved.
- **Automation:** add CI and structured artifacts only after a future change authorization. No published workflow is confirmed at this baseline.
- **Documentation publication:** the reference code commit predates this documentation release; check the document commit separately when citing these pages.

## 12. Traceability and references

- [Published code commit](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)
- [V3 executor source](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/src/medallion_lab/executor_v3.py)
- [Evidence Collector V3 source](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/src/medallion_lab/evidence_collector_v3.py)
- [Historical V2 manual](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/docs/manual_tecnico.md)
- [Historical 29-test output](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/docs/test_results.txt)
- The pinned code commit predates the documentation release, including the V3 README, validation report and this architecture document. Cite the documentation commit separately when available.

---

**Architectural conclusion:** V3 demonstrates disciplined, fail-closed validation of a controlled existing Medallion batch with a separate live Spark check and 121 passing mocked unit tests. It is neither an automated recovery implementation nor proof of transactional lineage or production-scale operation.
