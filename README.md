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

Python 3.12 · PySpark 4 · SQL · YAML · Bash · Git · uv · Docker · HDFS (Hadoop 3.4)

## Roadmap

- [x] Project setup (uv, PySpark, Java 17)
- [x] Loan portfolio data generator
- [x] PySpark ingestion and provisions job
- [x] Reconciliation checks and audit table
- [x] Control-M-style orchestrator with run logs and rerun
- [x] Fault injection (random mode with seed)
- [x] HDFS in Docker
- [x] Support runbook and incident reports

## Fault injection

The generator can simulate a faulty delivery to practice diagnosis. The injected fault is written to `data/raw/.answers/` so it can be checked after diagnosing.

```bash
# A specific fault
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2026-12-31 --inject missing_file

# Blind drill: a random fault (or none), reproducible with --seed
uv run python -m loan_loss_provisions_monitoring.generate_data --date 2027-01-31 --inject random
```

Where each fault is caught:

- `missing_file`, `schema_change`, `wrong_cut_off_date` → **ingest_loans** fails before writing anything.
- `duplicates`, `out_of_range`, `decimal_separator`, `volume_anomaly` → **reconcile** fails and records the failed check in the audit table.
- Double execution is practiced manually with `--rerun-job`: thanks to dynamic partition overwrite, a second run replaces the partition instead of duplicating it.

Lesson learned: Spark reads `48.133,64` as `48.13` without any error. The file count still matches, but the balance check against the control file fails, which is why both checks exist.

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

## HDFS landing zone

A single-node HDFS cluster (one NameNode, one DataNode) runs in Docker. `scripts/hdfs_landing.sh` plays the file transfer step: it uploads the delivery of a cut-off date (CSV + control file) to `/landing/loans/YYYYMMDD`, compares local and HDFS sizes and exits `0` (OK) or `1` (NOTOK), so an orchestrator can use it.

```bash
# Start the cluster (NameNode web UI: http://localhost:9870)
sudo docker compose -f hdfs/docker-compose.yaml up -d

# Land a delivery in HDFS
scripts/hdfs_landing.sh 2026-11-30

# Health checks
sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs dfsadmin -report
sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs fsck /landing -files -blocks
```

```text
2026-11-30 20:17:26 | START hdfs_landing date=2026-11-30 target=/landing/loans/20261130
2026-11-30 20:17:37 | OK    loans_20261130.csv local=782791 bytes hdfs=782791 bytes
2026-11-30 20:17:41 | OK    loans_20261130.ctl local=100 bytes hdfs=100 bytes
2026-11-30 20:17:43 | FINISH status=OK
```

Note: the Spark jobs still read from the local `data/raw/` folder; reading directly from HDFS is a planned improvement. HDFS data lives inside the containers, so `docker compose down` deletes it (`stop` keeps it).

## Support documentation

- [Support runbook](docs/runbook.md): symptoms, diagnosis and relaunch steps for every failure, with real log lines.
- Incident reports: [missing file (2026-12-31)](docs/incidents/2026-12-31-missing-file.md) · [schema change (2027-01-31)](docs/incidents/2027-01-31-schema-change.md)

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
hdfs/docker-compose.yaml             single-node HDFS cluster (NameNode + DataNode)
hdfs/hadoop.env                      HDFS settings (replication factor 1)
scripts/hdfs_landing.sh              upload a delivery to the HDFS landing zone and verify it
```

## Disclaimer

All data is synthetic. Provision rates are illustrative and do **not** follow the Mexican regulator's (CNBV) methodology, which is based on expected loss (PD × LGD × EAD).
