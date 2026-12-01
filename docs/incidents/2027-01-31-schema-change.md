# Incident report: renamed column in the loan file for cut-off 2027-01-31

> Blind support drill. The fault was picked at random (`--inject random`) and diagnosed from the logs before looking at the answer. Times and log lines are from the real run.

- **Cut-off date (business date):** 2027-01-31
- **Severity:** medium. Ingestion failed before writing; no wrong data reached any layer.
- **Detected:** 2026-11-28 23:28:01 (local time), `ingest_loans` NOTOK
- **Resolved:** 2026-11-28 23:39:44, flow finished OK
- **Time to resolve:** about 12 minutes, including diagnosis

## Summary

The source system renamed the column `outstanding_balance` to `balance` without notice.
Ingestion compares the CSV header against the explicit schema (`enforceSchema=False`) and stopped.

## Timeline (local time)

- **23:27:49** Run `20261128_232749_053` starts for 2027-01-31.
- **23:28:01** `ingest_loans` ends NOTOK; `calc_provisions` and `reconcile` on HOLD.
- **Between runs** Log reviewed. Long Spark stack trace (`FAILED_READ_FILE.NO_HINT`); root cause in the `Caused by` line:
  ```
  CSV header does not conform to the schema.
   Header: ..., original_amount, balance, days_past_due, currency
   Schema: ..., original_amount, outstanding_balance, days_past_due, currency
  Expected: outstanding_balance but found: balance
  ```
- **Between runs** Diagnosis: schema change in the source file. Corrected file requested and delivered.
- **23:39:00** Relaunch (run `20261128_233900_629`).
- **23:39:44** `FINISH status=OK`.

## Root cause

Change to the file contract on the source side (renamed column) with no prior notice.

## What worked

- The explicit schema plus header validation turned a possibly silent error into a loud, early failure.
- Nothing was written, so no cleanup was needed.

## What was hard

- The Spark error repeats the same exception several times; the useful line is the last `Caused by`.

## Action items

- Agree a change notice process with the source system for any change to the file layout.
- Add a short, human-readable message in ingestion for header mismatches, so support does not need to read the stack trace (backlog).
