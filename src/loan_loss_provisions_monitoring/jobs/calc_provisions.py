"""Job 2: calculate loan loss provisions for one cut-off date.

Assigns each loan to a days-past-due bucket, applies an illustrative
provision rate and writes the result partitioned by cut_off_date.
"""

import argparse
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from loan_loss_provisions_monitoring.spark_session import get_spark

# Illustrative rates, NOT the CNBV methodology.
PROVISION_RATES = {
    "0": 0.01,
    "1-30": 0.05,
    "31-60": 0.20,
    "61-90": 0.50,
    "90+": 1.00,
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Calculate loan loss provisions.")
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--input-dir", type=Path, default=Path("data/staging/loans"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/curated/provisions"))
    args = parser.parse_args()

    spark = get_spark("calc_provisions")
    try:
        loans = spark.read.parquet(str(args.input_dir)).where(F.col("cut_off_date") == F.lit(args.date))

        dpd = F.col("days_past_due")
        bucket = (
            F.when(dpd == 0, "0")
            .when(dpd <= 30, "1-30")
            .when(dpd <= 60, "31-60")
            .when(dpd <= 90, "61-90")
            .otherwise("90+")
        )
        rate = F.coalesce(*[F.when(bucket == b, F.lit(r)) for b, r in PROVISION_RATES.items()])

        provisions = (
            loans.withColumn("dpd_bucket", bucket)
            .withColumn("provision_rate", rate.cast("decimal(5,4)"))
            .withColumn(
                "provision_amount",
                F.round(F.col("outstanding_balance") * F.col("provision_rate"), 2).cast("decimal(18,2)"),
            )
        )

        provisions.write.mode("overwrite").partitionBy("cut_off_date").parquet(str(args.output_dir))

        summary = (
            spark.read.parquet(str(args.output_dir))
            .where(F.col("cut_off_date") == F.lit(args.date))
            .groupBy("dpd_bucket", "provision_rate")
            .agg(
                F.count("*").alias("loans"),
                F.sum("outstanding_balance").alias("balance"),
                F.sum("provision_amount").alias("provision"),
            )
            .orderBy("provision_rate")
        )
        print(f"Provisions for {args.date}:")
        summary.show(truncate=False)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
