# Loan Loss Provisions Monitoring

> 🚧 **Work in progress.** Built step by step; see the roadmap below.

[Leer en español](README.es.md)

Batch pipeline that calculates **loan loss provisions** with **PySpark**, orchestrated like a **Control-M** job flow, with data reconciliation checks, run logs, reruns and **fault injection** to practice data support and monitoring.

## Why this project

Banks must set aside provisions (reserves) for loans that may not be repaid. In production, this calculation runs as a nightly batch chain owned by Risk and Finance, and a support team keeps it running: they monitor each job, detect failures, fix them and rerun only the failed step. This project reproduces that chain on a single machine so it can be operated, broken on purpose and repaired.

## Planned flow

1. **Generate** simulated loan portfolio data (balances, days past due, cut-off date).
2. **Ingest** the file with PySpark and store it as Parquet partitioned by cut-off date.
3. **Calculate provisions** by days-past-due bucket (0, 1-30, 31-60, 61-90, 90+).
4. **Reconcile**: row counts and amounts must match between stages; results go to an audit table.
5. **Orchestrate**: a YAML-defined job flow with dependencies, OK/NOTOK status, a log per run and rerun from the failed job.

## Stack

Python 3.12 · PySpark 4 · SQL · YAML · Git · uv · HDFS (Docker, planned)

## Roadmap

- [x] Project setup (uv, PySpark, Java 17)
- [ ] Loan portfolio data generator
- [ ] PySpark ingestion and provisions job
- [ ] Reconciliation checks and audit table
- [ ] Control-M-style orchestrator with run logs and rerun
- [ ] Fault injection (random mode with seed)
- [ ] HDFS in Docker
- [ ] Support runbook and incident reports

## Fault scenarios (planned)

Missing file · duplicated loans · volume anomaly · out-of-range values · wrong cut-off date · decimal separator issues · schema change · double execution.

Backlog: nulls in mandatory fields, encoding errors, empty or truncated files, late files (SLA), referential integrity, out of memory, full disk, permissions, missing parameter table.

## Getting started

Requirements: Java 17 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python -c "from pyspark.sql import SparkSession; print(SparkSession.builder.master('local[*]').getOrCreate().version)"
```

## Disclaimer

All data is synthetic. Provision rates are illustrative and do **not** follow the Mexican regulator's (CNBV) methodology, which is based on expected loss (PD × LGD × EAD).
