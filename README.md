# Databricks Incremental Ingestion Lab — Medallion Validation & Recovery V3

Portfolio project: read-only validation and supervised recovery decision support for an incremental ingestion pipeline on Databricks (Delta Lake, PySpark, Bronze / Silver / Gold, SHA-256 lineage).

**→ The project lives in [`databricks-ingestao-incremental/`](databricks-ingestao-incremental/). Start with its [README](databricks-ingestao-incremental/README.md).**

## At a glance

- **Problem:** an incremental load can be marked as complete while downstream tables, audit records or lineage are inconsistent; re-running it blindly can duplicate or misattribute data.
- **What it does:** inspects six existing Delta tables (load control, Bronze, Silver, quality audit, Gold fact and occurrence lineage), rebuilds deterministic occurrence identifiers from source, file hash and line number, and returns a fail-closed decision: *do not reprocess*, *supervised review* or *block*.
- **What it does not do:** it never writes to the tables and is not an automated recovery or production ingestion engine.
- **Tests:** 121 unit tests (pure Python with mocked data access) passed in my Databricks workspace, plus a separate live Spark read-only check on a controlled three-row batch. See the [validation report](databricks-ingestao-incremental/docs/validation_report.md).

| Folder | Content |
| --- | --- |
| [`src/medallion_lab/`](databricks-ingestao-incremental/src/medallion_lab/) | Python package: preflight, lineage, evidence collector, recovery planner/validator and executors (V2 and V3) |
| [`tests/`](databricks-ingestao-incremental/tests/) | `unittest` suite |
| [`docs/`](databricks-ingestao-incremental/docs/) | Architecture, validation report, technical manual (PT-BR), troubleshooting |

## Author

**Isaias Oliveira** · [LinkedIn](https://www.linkedin.com/in/isaias-oliveira-a4086558/)

## License

[MIT](LICENSE)
