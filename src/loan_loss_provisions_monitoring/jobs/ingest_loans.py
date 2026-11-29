"""Job 1: ingest the raw loan file for one cut-off date into the staging layer.

Reads data/raw/loans_YYYYMMDD.csv with an explicit schema (the data contract)
and writes Parquet partitioned by cut_off_date. Rerunning the same date
overwrites only that partition, so the job is idempotent.
"""

import argparse
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from loan_loss_provisions_monitoring.spark_session import get_spark

LOANS_SCHEMA = StructType(
    [
        StructField("loan_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("product_type", StringType(), nullable=False),
        StructField("origination_date", DateType(), nullable=False),
        StructField("cut_off_date", DateType(), nullable=False),
        StructField("original_amount", DecimalType(18, 2), nullable=False),
        StructField("outstanding_balance", DecimalType(18, 2), nullable=False),
        StructField("days_past_due", IntegerType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
    ]
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest raw loan file into staging.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--input-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/staging/loans"))
    args = parser.parse_args()

    input_file = args.input_dir / f"loans_{args.date:%Y%m%d}.csv"
    if not input_file.exists():
        print(f"ERROR: input file not found: {input_file}", file=sys.stderr)
        return 1

    spark = get_spark("ingest_loans")
    try:
        loans = (
            spark.read.option("header", True)
            # Compare the file header against the schema: a renamed column fails here.
            .option("enforceSchema", False)
            .schema(LOANS_SCHEMA)
            .csv(str(input_file))
        )

        # Guard: every row must belong to the requested cut-off date. Without this,
        # a stale file would overwrite the partition of another date.
        wrong_date = loans.where(~F.col("cut_off_date").eqNullSafe(F.lit(args.date))).count()
        if wrong_date > 0:
            print(
                f"ERROR: {wrong_date} rows have a cut_off_date different from {args.date}; nothing was written",
                file=sys.stderr,
            )
            return 1

        loans.write.mode("overwrite").partitionBy("cut_off_date").parquet(str(args.output_dir))

        written = spark.read.parquet(str(args.output_dir)).where(f"cut_off_date = '{args.date}'").count()
        print(f"Ingested {written} loans for {args.date} into {args.output_dir}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
