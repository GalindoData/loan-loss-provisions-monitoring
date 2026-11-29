# Loan Loss Provisions Monitoring

> 🚧 **Work in progress.** Built step by step; see the roadmap below.

[Leer en español](README.es.md)

Batch pipeline that calculates **loan loss provisions** with **PySpark**, orchestrated like a **Control-M** job flow, with data reconciliation checks, run logs, reruns and **fault injection** to practice data support and monitoring.

## Why this project

Banks must set aside provisions (reserves) for loans that may not be repaid. In production, this calculation runs as a nightly batch chain owned by Risk and Finance, and a support team keeps it running: they monitor each job, detect failures, fix them and rerun only the failed step. This project reproduces that chain on a single machine so it can be operated, broken on purpose and repaired.

## Flow

1. **Generate** simulated loan portfolio data (balances, days past due, cut-off date).
2. **Ingest** the file with PySpark and store it as Parquet partitioned by cut-off date.
3. **Calculate provisions** by days-past-due bucket (0, 1-30, 31-60, 61-90, 90+).
4. **Reconcile**: row counts and amounts must match between stages; results go to an audit table.
5. **Orchestrate**: a YAML-defined job flow with dependencies, OK/NOTOK status, a log per run and rerun from the failed job.

## Stack

Python 3.12 · PySpark 4 · SQL · YAML · Git · uv · HDFS (Docker, planned)

## Roadmap

- [x] Project setup (uv, PySpark, Java 17)
- [x] Loan portfolio data generator
- [x] PySpark ingestion and provisions job
- [x] Reconciliation checks and audit table
- [x] Control-M-style orchestrator with run logs and rerun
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

# 1. Simulate the source system delivering the file for a cut-off date
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2026-11-30 --seed 42

# 2. Run the job flow (ingest_loans -> calc_provisions -> reconcile)
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30

# Check the status of each job
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30 --status

# Force a job and its successors to run again
uv run python -m loan_loss_provisions_monitoring.orchestrator --date 2026-11-30 --rerun-job calc_provisions
```

Example of a failed run (missing file) and the rerun after the file arrives:

```text
| START workflow=loan_loss_provisions date=2026-12-31
| RUN   ingest_loans
| END   ingest_loans status=NOTOK exit_code=1 duration=0.2s
| HOLD  calc_provisions (waiting for ingest_loans)
| HOLD  reconcile (waiting for calc_provisions)
| FINISH status=NOTOK pending=ingest_loans, calc_provisions, reconcile

| START workflow=loan_loss_provisions date=2026-12-31
| RUN   ingest_loans
| END   ingest_loans status=OK exit_code=0 duration=12.0s
| RUN   calc_provisions
| END   calc_provisions status=OK exit_code=0 duration=13.2s
| RUN   reconcile
| END   reconcile status=OK exit_code=0 duration=15.5s
| FINISH status=OK
```

## Project structure

```text
config/workflow.yaml                 job flow definition (jobs and dependencies)
src/loan_loss_provisions_monitoring/
  generate_data.py                   synthetic loan file + control file
  spark_session.py                   shared Spark settings
  orchestrator.py                    Control-M-style runner: status, logs, rerun
  jobs/ingest_loans.py               raw CSV -> Parquet (explicit schema, idempotent)
  jobs/calc_provisions.py            provisions by days-past-due bucket
  jobs/reconcile.py                  reconciliation and data quality checks -> audit table
```

## Disclaimer

All data is synthetic. Provision rates are illustrative and do **not** follow the Mexican regulator's (CNBV) methodology, which is based on expected loss (PD × LGD × EAD).
