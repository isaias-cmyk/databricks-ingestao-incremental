# Validation Report — Databricks Medallion Read-Only Recovery V3

> **Evidence provenance.** The observations below come from user-reported Databricks execution outputs; the published source baseline was separately inspected in GitHub. This report does not claim independent access to the user's live Databricks tables or logs.

## 1. Report scope and provenance

| Field | Value |
| --- | --- |
| Repository | [`isaias-cmyk/databricks-ingestao-incremental`](https://github.com/isaias-cmyk/databricks-ingestao-incremental) |
| Audited commit | [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4) |
| Branch at publication verification | `main` |
| Controlled V3 load | `CARGA_LAB_RECOVERY_V3_001` |
| Validation mode | `DRY_RUN` / read-only |
| Evidence provenance | User-supplied notebook JSON outputs from stages `40.23.65.7`–`40.23.67.5`, plus read-only GitHub file/commit inspection |
| Production recovery enabled? | **No** |
| Screenshot attachments in the published repository? | **No** (as of audited commit) |

### Evidence grading

- **GitHub-verified:** the commit exists on `main`; it contains the V3 integrated executor, collector, and their two new unit-test modules, with exactly four changed files. Source-level contracts and paths described here were read from that commit.
- **Databricks notebook-reported:** the user provided machine-readable JSON showing 121 passing unit tests, a real Spark evaluation of a controlled load, safety counters, and Git stage/push checks. These outputs were not independently fetched from the user's workspace.
- **Not proven:** cross-table transaction identity, original CSV byte-level integrity, production throughput, concurrent writers, deployment automation, or real automatic recovery.

## 2. Validation objectives and acceptance criteria

1. Preflight must reject unsafe mode and inconsistent load-control/row-counter evidence before any recovery decision.
2. Source rows and persisted occurrence lineage must share deterministic, unambiguous identities.
3. Valid rows must reconcile with the expected Silver and Gold representations; rejected rows must reconcile with quality audit.
4. A completed consistent load must be classified as **do not reprocess**, without executing a write.
5. Partial, inconsistent, malformed or ambiguous states must be blocked or require **supervised** review; no automatic replay.
6. V2 behaviors must remain compatible while the new V3 evidence path is exercised separately.
7. The published Git commit must contain only the four approved source/test changes, with two local notebooks excluded.

## 3. Data contracts exercised

| Dataset | Observed count | Relevant identity / observation |
| --- | ---: | --- |
| `workspace.bronze.vendas_incremental_lab` | 3 | Source `id_carga`, `id_venda`, `arquivo_origem`, `linha_origem` |
| `workspace.bronze.linhagem_ocorrencias_lab` | 3 | Deterministic `id_ocorrencia`, load, source file hash, line, expected destination |
| `workspace.silver.vendas_incremental_lab` | 2 | Accepted records, keyed by canonical sale ID in this controlled load |
| `workspace.gold.fato_vendas_incremental_lab` | 2 | Sales fact; lacks load and occurrence IDs |
| `workspace.silver.auditoria_qualidade` | 1 | Rejected record, with a quality reason |
| `workspace.bronze.controle_ingestao_arquivos_lab` | 1 expected control row for this load | Processing state and count metadata |

The controlled source rows were reported as three distinct occurrences: `9301` and `9302` routed to `GOLD`; `9303` routed to `AUDITORIA`. All three were classified `OCORRENCIA_COMPLETA` with empty problem lists. This classification is **preliminary observable consistency** and not transaction-level proof of Gold ownership.

### Occurrence identity

The published `gerar_id_ocorrencia(fonte, hash_arquivo, linha_origem)` builds a SHA-256 digest from compact JSON containing `[source namespace, lowercase source-file hash, source line number]`. Stability requires a stable source namespace, file content identity, and line numbering. The V3 collector verifies against persisted lineage rather than generating new Delta writes.

## 4. Test suites — 121/121 passed

**Reported notebook stages:** `40.23.66.1B` reloaded the current executor module into Python memory; `40.23.66.1C` executed the consolidated regression successfully. The first attempt (`40.23.66.1`) generated 22 errors because Databricks had cached an older version of `executor_v3.py` without `config_collector`; it was resolved without changing code.

| Test module | Cases | Reported result |
| --- | ---: | --- |
| `test_decision_engine` | 17 | Pass |
| `test_executor` | 5 | Pass |
| `test_lineage` | 7 | Pass |
| `test_recovery_planner_v3` | 12 | Pass |
| `test_recovery_validator_v3` | 12 | Pass |
| `test_preflight_v3` | 8 | Pass |
| `test_executor_v3` | 14 | Pass |
| `test_evidence_collector_v3` | 24 | Pass |
| `test_executor_collector_v3` | 22 | Pass |
| **Total** | **121** | **121 passed; 0 failures, 0 errors, 0 skipped** |

**Reported unittest duration:** 0.009 s. This measures mocked/unit execution and **not Spark runtime**. The committed `docs/test_results.txt` reflects an older 29-case V2 suite and should remain clearly labeled historical until a separate documentation update is approved.

### Negative scenarios represented in the tests

The published test names and sources demonstrate checks for: unsafe `dry_run`, invalid load IDs, absent or duplicate control records, invalid hashes, cross-load collisions, duplicate source lines or sale IDs, missing/tampered lineage, incompatible destinations, duplicate/missing Gold rows, incorrect quantities and totals, inconsistent audit reasons, invalid read limits, incorrect record counts, incomplete occurrences, evidence-report errors, dependency exceptions, and the mocked legacy path that explicitly marks evidence unverified.

**Boundary:** these are mostly simulated failures. The 121 tests do not mean 121 independent Delta/Spark integration scenarios were executed.

## 5. Spark live integration — controlled completed load

**Stage:** `40.23.66.2`  
**Load:** `CARGA_LAB_RECOVERY_V3_001`  
**Reported result:** `EXECUTOR_V3_INTEGRADO_HOMOLOGADO`

| Field | Notebook-reported value |
| --- | --- |
| `modo` | `DRY_RUN` |
| `status_executor` | `CONCLUIDO_SEM_ESCRITA` |
| `decisao_final` | `CONCLUIDO_SEM_REPROCESSAR` |
| `evidencias_verificadas` | `true` |
| Preflight `estado` | `CONCLUIDO` |
| Preflight `decisao` | `BLOQUEAR_REPROCESSAMENTO` |
| Evidence Collector `resultado` | `EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES` |
| Evidence validation | `EVIDENCIAS_CONSISTENTES_PRELIMINARES` |
| Source / lineage / accepted / fact / audit counts | 3 / 3 / 2 / 2 / 1 |
| Complete occurrences | 3 |
| `erros` | `[]` |
| `escritas_delta` | `0` |
| Elapsed time | **3.717 seconds** |

A separate collector-only live Spark run (`40.23.65.8`) reported the same five layer counts and three complete occurrence classifications, with zero collector errors. It also reported no Delta writes. The limitation flags in the integrated executor output remained `ligacao_transacional_gold_comprovada=False` and `hash_bytes_csv_recalculado=False`.

**Interpretation:** the standard V3 executor successfully performed a read-only consistency assessment of an **already-completed** batch and declined to reprocess it. There was no recovery action, ingestion operation, or downstream mutation in this check. The 3.717-second elapsed time is a single run and **not a benchmark or service-level guarantee**.

## 6. Security, governance and Git publication evidence

### Read-only gates

The source code requires `dry_run=True`, checks mode and dependency contracts, and uses `spark_session.table(...).select(...).filter(...).limit(...).collect()` for collection. A failed or ambiguous preflight does not advance to evidence-based completion. The report declares `escritas_delta=0`; the user also reported zero writes in the execution-stage outputs. This does not constitute an independent audit of all possible workspace activity.

### Git process

| Stage | Notebook-reported observation |
| --- | --- |
| `40.23.67.1` | Four file hashes captured; two untracked notebooks observed |
| `40.23.67.2A` | Corrected root-relative diff confirmed 129 lines added and 19 removed in executor; four expected files present |
| `40.23.67.3` | Static pattern scan: 4 files, 949 lines, no alerts; **not** a comprehensive security audit |
| `40.23.67.4` | Local stage and commit validated against expected SHA-256 hashes |
| `40.23.67.5` | Normal, non-force push reported; remote HEAD checked after push |

**Commit:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)  
**Parent:** `6d54ffb0b49c6d252c96fd266e7ca92066e48834`  
**Remote branch:** `main`  
**Independent GitHub confirmation:** commit is present and `main` points to that SHA in the read-only connector inspection.

Exactly these four paths were in the published commit (relative to the Git repository root):

```text
databricks-ingestao-incremental/src/medallion_lab/executor_v3.py
databricks-ingestao-incremental/src/medallion_lab/evidence_collector_v3.py
databricks-ingestao-incremental/tests/test_evidence_collector_v3.py
databricks-ingestao-incremental/tests/test_executor_collector_v3.py
```

Two untracked local notebooks were intentionally **not** included. The GitHub commit does not contain those notebooks or raw notebook screenshot evidence.

## 7. Known limitations and residual risks

| Limitation | Consequence | Honest portfolio wording |
| --- | --- | --- |
| Gold has no `id_carga` or `id_ocorrencia` | Batch-level matching does not prove the specific Gold transaction came from this load | "Preliminary reconciliation; transaction-level provenance not established" |
| Source CSV bytes were not read/re-hashed in V3 validation | SHA-256 in control and lineage is compared, not independently corroborated with raw-file bytes | "Metadata-level hash consistency" |
| Unit tests rely on mocks | They do not test Spark retries, concurrent writes or real partial failure recovery | "121 unit tests plus a separate controlled Spark integration check" |
| Single small controlled load | Does not demonstrate load/performance behavior at scale | "Three-record functional laboratory validation" |
| V3 executes no recovery writes | Recovery remains a recommended supervised process, not an implemented data-repair action | "Read-only recovery decision support" |
| Delta tables are pre-existing | The V3 validation package does not provision, ingest or transform the dataset itself | "Validation of existing Medallion assets" |
| No CI workflow at audited commit | Unit tests were run interactively, not verified in automation | "Reproducible unittest suite; CI on roadmap" |
| Dependency injection is not sandboxed | A caller-supplied `fn_preflight`, `fn_collector` or reader could have side effects beyond the default code path | "Default V3 implementation is read-only; injected dependencies must be trusted" |

## 8. Reproduction checklist

For a reader with a **separately prepared** Databricks laboratory environment:

1. Check out the audited commit and locate the **inner** `databricks-ingestao-incremental/` project directory.
2. Use Python 3.10+ and a PySpark-capable environment. From that inner directory, run `PYTHONPATH=src python -m unittest discover -s tests -p 'test_*.py' -v`.
3. Start a clean Databricks Python session, verify read access to the six named Delta tables and add the inner project's `src` folder to `sys.path`.
4. Import `executar_pipeline_v3` directly from `medallion_lab.executor_v3` and `EvidenceCollectorConfigV3` from `medallion_lab.evidence_collector_v3`; these symbols are **not** re-exported by `medallion_lab.__init__` at this commit.
5. Invoke the default read-only Spark path with `CARGA_LAB_RECOVERY_V3_001`, `dry_run=True`, and `max_registros=1000`, but only if that specific controlled load exists in the environment.
6. Inspect `status_executor`, `decisao_final`, the `evidence_collector` stage, count reconciliation, `evidencias_verificadas`, errors and known limitation flags. Do **not** interpret a different batch's blocked result as proof of a defect.
7. Save a redacted copy of the actual notebook output if additional public evidence is desired; do not invent screenshots or paste credentials.

**Reproduction dependency:** the repository does not ship the six Delta tables or fixture files. A fresh clone alone can run the unit-test suite (given its Python/PySpark requirements) but **cannot reproduce the live Spark counts without separately supplied laboratory data**.

## 9. Recommended subsequent evidence work (not part of this validation)

- Attach a redacted artifact of the actual 121-test suite output and the Spark V3 report, with timestamps and environment metadata.
- Add isolated Spark fixtures for collision/partial-failure integration tests under a separately approved change.
- Define downstream transactional provenance and original-file digest verification before any production-readiness claim.
- Document environment configuration and non-production execution safely, including the historical V2-to-V3 transition.
- Require explicit review and approval for any future documentation commit or push; publishing documents does not authorize code changes or Delta writes.

---

**Conclusion:** The evidence supports a successful **controlled, read-only V3 validation workflow** and 121 passing unit tests with a published four-file integration commit. It does **not** support claims of automatic recovery, production-grade lineage, scale testing, or end-to-end CI/CD.
