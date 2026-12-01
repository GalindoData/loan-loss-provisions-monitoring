# Incident report: missing loan file for cut-off 2026-12-31

> Support drill. The fault was injected on purpose (`--inject missing_file`); times and log lines are from the real run.

- **Cut-off date (business date):** 2026-12-31
- **Severity:** medium. The flow stopped before writing anything; no wrong data reached any layer.
- **Detected:** 2026-11-28 20:52:16 (local time) by the orchestrator, `ingest_loans` NOTOK
- **Resolved:** 2026-11-28 20:54:07, flow finished OK
- **Time to resolve:** about 2 minutes

## Summary

The source system delivered the control file (`loans_20261231.ctl`) but not the data file
(`loans_20261231.csv`). `ingest_loans` stopped before starting Spark, and the rest of the flow stayed on hold.

## Timeline (local time)

- **20:52:15** Run `20261128_205215_979` starts for 2026-12-31.
- **20:52:16** `ingest_loans` ends NOTOK in 0.2 s; `calc_provisions` and `reconcile` on HOLD.
- **Between runs** Log reviewed: `ERROR: input file not found: data/raw/loans_20261231.csv`. The data file is then delivered.
- **20:53:26** Resume (run `20261128_205326_603`), without `--rerun-job` because nothing had been written.
- **20:54:07** `FINISH status=OK`. The volume check against the previous cut-off passed.

## Root cause

Incomplete delivery: the control file arrived without its data file.

## What worked

- The file existence check runs before Spark starts, so the failure was fast (0.2 s) and clear.
- Dependent jobs went on HOLD instead of running with no data.
- The state file allowed a resume from the failed job.

## Action items

- Check that the `.ctl` and the `.csv` both exist, and that their row counts agree, at the very start of ingestion (backlog).
- Add an expected arrival time (SLA) per delivery so a late file raises an alert before the flow starts (backlog).
