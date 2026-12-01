# Support Runbook — Loan Loss Provisions

What to do when the nightly flow fails. Every symptom below was reproduced on purpose
with `generate_data --inject` and the log lines are copied from real runs.

## 1. Quick reference

- **Job flow:** `config/workflow.yaml`: `ingest_loans → calc_provisions → reconcile`
- **Job status per date:** `uv run python -m loan_loss_provisions_monitoring.orchestrator --date YYYY-MM-DD --status`
- **State file:** `logs/state_YYYYMMDD.json` (OK / NOTOK / WAITING per job)
- **Log per run** (with each job's stdout/stderr): `logs/run_YYYYMMDD_<run_id>.log`
- **Reconciliation results:** `data/audit/reconciliation` (Parquet, partitioned by cut-off date)
- **Incoming delivery:** `data/raw/loans_YYYYMMDD.csv` + `loans_YYYYMMDD.ctl`

## 2. Triage in five steps

1. **Which job failed?** Read the summary or run `--status`. Jobs after it are on `HOLD`.
2. **Open the log of the right run.** Each run writes its own log; reading an older one is an easy mistake.
   ```bash
   grep -iE "error|fail" $(ls -t logs/run_YYYYMMDD_* | head -1)
   ```
3. **Use the duration as a clue.** `ingest_loans` ending in ~0.2 s means Spark never started (file check failed); ~10 s means Spark read the file and something inside it failed.
4. **Spark stack traces:** skip the `at org.apache...` lines and look for the last `Caused by:`.
   ```bash
   grep -A 3 "Caused by" logs/run_YYYYMMDD_<run_id>.log | head -8
   ```
5. **Find the root cause, not the symptoms.** One bad delivery can fail several checks at once (see duplicates).

## 3. How to relaunch

- **The failed job wrote nothing** (it is NOTOK and the rest are on HOLD): resume with `orchestrator --date D`. Jobs in OK are skipped and the flow restarts from the failed one.
- **A job finished OK but with bad data** (the source resent the file): `orchestrator --date D --rerun-job ingest_loans`. This forces the job that reads the source and all its successors.

Reruns are safe: every job writes with `mode("overwrite").partitionBy("cut_off_date")` and
`spark.sql.sources.partitionOverwriteMode=dynamic`, so a rerun replaces only that date's partition.

**Rule for source data errors:** do not fix or deduplicate the data yourself. Escalate to the
source system with the evidence (log lines, counts, affected `loan_id`s) and wait for a corrected delivery.

## 4. Failures

### 4.1 Missing data file
- **Symptom:** `ingest_loans` NOTOK in ~0.2 s; `calc_provisions` and `reconcile` on HOLD.
  ```
  ERROR: input file not found: data/raw/loans_20261231.csv
  ```
- **Diagnosis:** `ls -l data/raw/ | grep YYYYMMDD`. If the `.ctl` is there but the `.csv` is not, the transfer did not complete.
- **Action:** ask the source / file transfer team for the file. Do not run anything until it arrives.
- **Relaunch:** resume (`orchestrator --date D`).

### 4.2 Wrong cut-off date inside the file
- **Symptom:** `ingest_loans` NOTOK after ~10 s.
  ```
  ERROR: 10000 rows have a cut_off_date different from 2027-05-31; nothing was written
  ```
- **Diagnosis:** see which dates the file really contains (column 5):
  ```bash
  cut -d, -f5 data/raw/loans_YYYYMMDD.csv | sort | uniq -c
  ```
  Real case: `10000 2027-04-30`, so the previous month was sent under the new name.
- **Why it matters:** without the guard, the ingestion would have overwritten the previous (closed) period.
- **Action:** escalate to the source with the date distribution.
- **Relaunch:** resume. Nothing was written, so no `--rerun-job` is needed.

### 4.3 Schema change (renamed column)
- **Symptom:** `ingest_loans` NOTOK with a long Spark stack trace (`FAILED_READ_FILE.NO_HINT`).
- **Diagnosis:** `grep -A 3 "Caused by" <log>`:
  ```
  Caused by: org.apache.spark.SparkIllegalArgumentException: CSV header does not conform to the schema.
   Header: ..., original_amount, balance, days_past_due, currency
   Schema: ..., original_amount, outstanding_balance, days_past_due, currency
  Expected: outstanding_balance but found: balance
  ```
- **Action:** escalate. The source changed the file contract without notice.
- **Relaunch:** resume after the corrected file arrives.

### 4.4 Duplicated records
- **Symptom:** `ingest_loans` and `calc_provisions` OK, `reconcile` NOTOK with three failed checks:
  ```
  [FAIL   ] ctl_vs_staging_count: expected=10000 actual=10200
  [FAIL   ] ctl_vs_staging_balance: expected=4475277244.50 actual=4547856435.47
  [FAIL   ] unique_loan_id: expected=0 actual=200
  ```
- **Diagnosis:** one root cause, three symptoms. `staging_vs_provisions` still passes because both layers carry the same wrong data; only the control file can catch it.
- **Impact:** provisions for that date were already calculated with duplicated loans.
- **Action:** escalate and ask for a resend. Do not deduplicate without an agreed rule.
- **Relaunch:** `--rerun-job ingest_loans` (a plain resume would skip the OK jobs and `reconcile` would fail again).

### 4.5 Values out of range
- **Symptom:** `reconcile` NOTOK:
  ```
  [FAIL   ] days_past_due_in_range: expected=0 actual=100
  ```
- **Impact:** `calc_provisions` does not fail: a loan with `days_past_due = -5` falls into the `1-30` bucket (5%) and `99999` into `90+` (100%). Provisions are wrong without any error.
- **Diagnosis:** list the affected loans from the source file (skip the header with `NR > 1`):
  ```bash
  awk -F, 'NR > 1 && ($8 < 0 || $8 > 3650)' data/raw/loans_YYYYMMDD.csv | wc -l
  ```
  If the count matches `reconcile`, the problem came from the source.
- **Action:** escalate with the list of `loan_id`s. **Relaunch:** `--rerun-job ingest_loans`.

### 4.6 Decimal separator (Latin number format)
- **Symptom:** `reconcile` NOTOK, record count still matches:
  ```
  [FAIL   ] ctl_vs_staging_balance: expected=4475277244.50 actual=4443341736.25
  [FAIL   ] not_null_outstanding_balance: expected=0 actual=9
  ```
- **Diagnosis:** some balances arrived as `48.133,64` instead of `48133.64`. Spark does not reject them:
  - one thousands dot (`48.133,64`) is read as `48.13`, silently wrong (caught by the balance check);
  - two dots, balances over one million (`1.341.773,83`), cannot be parsed and become null (caught by `not_null`).
  ```bash
  grep -cE '"[0-9]+\.[0-9]+\.[0-9]+,' data/raw/loans_YYYYMMDD.csv
  ```
- **Rule of thumb:** balance check fails but count passes → suspect number format.
- **Action:** escalate. **Relaunch:** `--rerun-job ingest_loans`.

### 4.7 Volume anomaly
- **Symptom:** `reconcile` NOTOK, all control file checks pass:
  ```
  [FAIL   ] volume_vs_previous: expected=10000 (+/-20%) actual=6000
  ```
- **Diagnosis:** the source sent fewer loans and its control file agrees, so only the comparison with the previous cut-off catches it. With no previous cut-off this check is `SKIPPED`.
- **Action:** **confirm with the source / business before relaunching.** A drop can be legitimate (portfolio sale, migration). If it is an error, ask for a resend and use `--rerun-job ingest_loans`. If it is legitimate, it needs a documented approval (the orchestrator has no "set to OK" yet).

### 4.8 Double execution (preventive)
- **Scenario:** someone relaunches a date that had already finished OK.
- **Expected result:** nothing changes. Drill on 2027-06-30: after a second `--rerun-job ingest_loans`, `ctl_vs_staging_count: expected=10000 actual=10000`.
- **Why it is safe:** dynamic partition overwrite (see section 3). The orchestrator's skip of OK jobs is an extra layer, not the guarantee.

## 5. HDFS (landing zone)

- **Check health:**
  ```bash
  sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs dfsadmin -report
  sudo docker compose -f hdfs/docker-compose.yaml exec namenode hdfs fsck /landing -files -blocks
  ```
  Look at `Live datanodes` and at `Missing`, `Corrupt` and `Under-replicated` blocks.
- **DataNode not registered (`Configured Capacity: 0`)**
  - Diagnosis: `sudo docker compose -f hdfs/docker-compose.yaml logs datanode | grep -i incompatible` shows `Incompatible clusterIDs`.
  - Cause: the NameNode was re-formatted on start (its `ENSURE_NAMENODE_DIR` did not match the real name directory), so it got a new clusterID the DataNode did not know.
  - Fix: point `ENSURE_NAMENODE_DIR` to `/tmp/hadoop-hadoop/dfs/name`, then `down` and `up -d`.
- **`stop` vs `down`:** `stop` keeps the containers and the HDFS data; `down` deletes them (there are no persistent volumes yet).
- **Landing failed:** `scripts/hdfs_landing.sh YYYY-MM-DD` exits 1 and logs which file is missing or which sizes differ.

## 6. Gotchas

- The orchestrator log uses local time; HDFS (`hdfs dfs -ls`) shows UTC (6 hours ahead of Mexico City).
- `grep` is case sensitive; use `-i` when unsure.
- A count that is off by one usually means the header line was included.
- "OK" in the state file means the job finished, not that its data is right. When the source changes, relaunch from the first job that reads it.
