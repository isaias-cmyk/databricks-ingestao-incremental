# Portfolio Summary — Databricks Incremental Ingestion Lab / Recovery V3

**Evidence-backed case study | Reference implementation:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)

## The engineering problem

An incremental sales load may be marked as complete while its source rows, accepted facts, rejected rows or persisted lineage do not agree. Blindly replaying a partially processed or ambiguous load risks incorrect attribution or duplicate records. This project focuses on the **validation and decision-support layer** rather than performing the ingestion or automatic recovery itself.

## What I built

I consolidated read-only Medallion validation logic into reusable Python modules and developed a conservative Recovery V3 decision workflow. It combines:

- A **preflight** that checks load-control state, metadata and Bronze accounting counters.
- Deterministic **SHA-256 occurrence identity** using source namespace, source-file hash metadata and source line number.
- An **evidence collector** that reads six existing Delta tables and checks source, lineage, Silver, Gold and rejection-audit consistency.
- A **fail-closed executor** that prevents successful completion on invalid or ambiguous evidence and never initiates a write or automatic recovery on its default path.
- **Unit tests and Git controls** designed to preserve existing V2 behavior while integrating new V3 evidence checks.

## Technologies and engineering practices

**Python 3.10+**, **Databricks**, **PySpark**, existing **Delta Lake** Medallion tables, **SHA-256**, `unittest`, dependency injection for tests, defensive validation, structured evidence reports, and **Git/GitHub** change control.

## Results I can substantiate

| Validation | Recorded evidence |
| --- | --- |
| Consolidated Python tests | **121/121 passing**, zero errors/failures/skips, in a Databricks notebook session |
| Separate live Spark evaluation | **3** Bronze rows; **3** lineage occurrences; **2** Silver; **2** Gold; **1** quality-audit record |
| Integrated executor outcome | `CONCLUIDO_SEM_ESCRITA`, `CONCLUIDO_SEM_REPROCESSAR`, `evidencias_verificadas=True` |
| Observed integration duration | **3.717 seconds**, one controlled run, **not** a benchmark |
| Published change | Git commit [`49eceb9`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4), exactly four authorized files, normal push |

**Provenance:** the GitHub commit and code were inspected separately; Databricks test and run counts are derived from notebook outputs supplied by the project operator. A separate live reproduction with new data has not been conducted for this document.

## Decisions I would explain in an interview

1. **Why read-only first?** Recovery decisions need credible evidence before any potentially irreversible repair.
2. **Why occurrence identity rather than sale ID alone?** A sale ID may be reused; a source namespace, file-hash metadata and line number provide a deterministic occurrence key under stable inputs.
3. **Why block ambiguous batches?** Silver/Gold do not carry a complete occurrence/load identity; cross-load conflicts can make ownership ambiguous.
4. **What do 121 tests demonstrate?** Contract behavior and negative-case handling under mocks; not 121 separate live Spark scenarios.
5. **What comes next?** Original-byte verification, transaction-aware downstream provenance, isolated Spark fixtures and separately approved supervised recovery logic.

## Responsible scope statement

This is a **non-production, read-only validation laboratory**, not an automated recovery engine. In the controlled V3 sample, the source-file SHA-256 was **not recomputed from the original CSV bytes**, and the Gold table did **not** prove transaction-level ownership. Injected callbacks in unit-test paths are not sandboxed and must be trusted to remain read-only.

## CV bullet (English)

> Built a read-only Databricks Medallion validation and supervised-recovery decision workflow in Python/PySpark, with deterministic SHA-256 source-occurrence IDs and six-table evidence checks; validated 121 unit tests and a separate controlled Spark integration scenario.

## LinkedIn-ready short description (English)

> I developed a Databricks incremental-ingestion validation lab using Python, PySpark and existing Bronze/Silver/Gold Delta tables. The Recovery V3 workflow cross-checks load state, deterministic occurrence lineage, accepted sales, quality audit and downstream evidence. The project passed 121 unit tests and one controlled read-only Spark integration test. Its focus is safe, evidence-based recovery decisions — **not** automated repair or production deployment.

**Further detail:** [README](../README.md) · [Architecture](architecture.md) · [Validation report](validation_report.md) · [Technical manual (PT-BR)](manual_tecnico.md)
