"""Job 3: reconciliation and data quality checks for one cut-off date.

Compares the control file, the staging layer and the provisions output.
Every check is written to an audit table. The job exits with code 1 if
any check fails, so the orchestrator marks it NOTOK.
"""

import argparse
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import functions as F

from loan_loss_provisions_monitoring.spark_session import get_spark

MANDATORY_COLUMNS = [
    "loan_id",
    "customer_id",
    "product_type",
    "origination_date",
    "outstanding_balance",
    "days_past_due",
]
MAX_DAYS_PAST_DUE = 3650
VOLUME_TOLERANCE = 0.20  # max allowed change in loan count vs previous cut-off


def read_control_file(path: Path) -> dict:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip()
    return values


def main() -> int:
    parser = argparse.ArgumentParser(description="Reconcile and validate one cut-off date.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--staging-dir", type=Path, default=Path("data/staging/loans"))
    parser.add_argument("--provisions-dir", type=Path, default=Path("data/curated/provisions"))
    parser.add_argument("--audit-dir", type=Path, default=Path("data/audit/reconciliation"))
    args = parser.parse_args()

    ctl_path = args.raw_dir / f"loans_{args.date:%Y%m%d}.ctl"
    if not ctl_path.exists():
        print(f"ERROR: control file not found: {ctl_path}", file=sys.stderr)
        return 1
    ctl = read_control_file(ctl_path)

    spark = get_spark("reconcile")
    results = []

    def check(name: str, passed: bool | None, expected, actual) -> None:
        status = "SKIPPED" if passed is None else ("PASS" if passed else "FAIL")
        results.append((name, status, str(expected), str(actual)))

    try:
        staging_all = spark.read.parquet(str(args.staging_dir))
        staging = staging_all.where(F.col("cut_off_date") == F.lit(args.date))
        provisions = spark.read.parquet(str(args.provisions_dir)).where(F.col("cut_off_date") == F.lit(args.date))

        stg = staging.agg(F.count("*").alias("n"), F.sum("outstanding_balance").alias("bal")).first()
        prv = provisions.agg(F.count("*").alias("n"), F.sum("outstanding_balance").alias("bal")).first()
        stg_bal = stg["bal"] or Decimal("0")
        prv_bal = prv["bal"] or Decimal("0")

        # 1. Control file vs staging (catches missing, duplicated or lost records).
        check("ctl_vs_staging_count", int(ctl["record_count"]) == stg["n"], ctl["record_count"], stg["n"])
        check("ctl_vs_staging_balance", Decimal(ctl["total_balance"]) == stg_bal, ctl["total_balance"], stg_bal)

        # 2. Staging vs provisions output (nothing lost in the calculation).
        check("staging_vs_provisions_count", stg["n"] == prv["n"], stg["n"], prv["n"])
        check("staging_vs_provisions_balance", stg_bal == prv_bal, stg_bal, prv_bal)

        # 3. Unique loan ids.
        dupes = staging.groupBy("loan_id").count().where("count > 1").count()
        check("unique_loan_id", dupes == 0, 0, dupes)

        # 4. Mandatory fields without nulls (catches unparseable values like 1.500,00).
        for col in MANDATORY_COLUMNS:
            nulls = staging.where(F.col(col).isNull()).count()
            check(f"not_null_{col}", nulls == 0, 0, nulls)

        # 5. Values in a valid range.
        bad_dpd = staging.where((F.col("days_past_due") < 0) | (F.col("days_past_due") > MAX_DAYS_PAST_DUE)).count()
        check("days_past_due_in_range", bad_dpd == 0, 0, bad_dpd)
        bad_bal = staging.where(
            (F.col("outstanding_balance") < 0) | (F.col("outstanding_balance") > F.col("original_amount"))
        ).count()
        check("balance_in_range", bad_bal == 0, 0, bad_bal)

        # 6. Volume vs the previous cut-off date (catches silent drops in volume).
        previous = (
            staging_all.where(F.col("cut_off_date") < F.lit(args.date))
            .agg(F.max("cut_off_date").alias("d"))
            .first()["d"]
        )
        if previous is None:
            check("volume_vs_previous", None, "no previous cut-off", stg["n"])
        else:
            prev_n = staging_all.where(F.col("cut_off_date") == F.lit(previous)).count()
            change = abs(stg["n"] - prev_n) / prev_n if prev_n else 1.0
            check("volume_vs_previous", change <= VOLUME_TOLERANCE, f"{prev_n} (+/-{VOLUME_TOLERANCE:.0%})", stg["n"])

        checked_at = datetime.now().isoformat(timespec="seconds")
        audit = spark.createDataFrame(
            [(args.date, checked_at, *r) for r in results],
            "cut_off_date date, checked_at string, check_name string, status string, expected string, actual string",
        )
        audit.write.mode("overwrite").partitionBy("cut_off_date").parquet(str(args.audit_dir))
    finally:
        spark.stop()

    print(f"Reconciliation for {args.date}:")
    for name, status, expected, actual in results:
        print(f"  [{status:7}] {name}: expected={expected} actual={actual}")

    failed = [r for r in results if r[1] == "FAIL"]
    if failed:
        print(f"ERROR: {len(failed)} check(s) failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
