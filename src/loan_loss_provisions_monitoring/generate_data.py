"""Generate a synthetic loan portfolio file for one cut-off date.

Writes two files, like a source system would deliver them:
  - loans_YYYYMMDD.csv : one row per loan
  - loans_YYYYMMDD.ctl : control file with row count and total balance
"""

import argparse
import csv
import random
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

PRODUCTS = {
    # product: (min amount, max amount, max term in months)
    "consumer": (5_000, 150_000, 48),
    "credit_card": (1_000, 80_000, 36),
    "mortgage": (500_000, 4_000_000, 240),
}

# Share of loans in each days-past-due bucket (illustrative).
DPD_BUCKETS = [
    ((0, 0), 0.80),
    ((1, 30), 0.08),
    ((31, 60), 0.04),
    ((61, 90), 0.03),
    ((91, 720), 0.05),
]

COLUMNS = [
    "loan_id",
    "customer_id",
    "product_type",
    "origination_date",
    "cut_off_date",
    "original_amount",
    "outstanding_balance",
    "days_past_due",
    "currency",
]


def random_days_past_due(rng: random.Random) -> int:
    ranges = [r for r, _ in DPD_BUCKETS]
    weights = [w for _, w in DPD_BUCKETS]
    low, high = rng.choices(ranges, weights=weights, k=1)[0]
    return rng.randint(low, high)


def generate_loans(cut_off: date, rows: int, rng: random.Random) -> list[dict]:
    loans = []
    for i in range(1, rows + 1):
        product = rng.choice(list(PRODUCTS))
        min_amt, max_amt, max_term = PRODUCTS[product]
        original = Decimal(rng.randint(min_amt, max_amt))
        months_old = rng.randint(1, max_term)
        origination = cut_off - timedelta(days=30 * months_old)
        paid_share = Decimal(str(round(rng.uniform(0, 0.9), 4)))
        balance = (original * (1 - paid_share)).quantize(Decimal("0.01"))

        loans.append(
            {
                "loan_id": f"L{i:08d}",
                "customer_id": f"C{rng.randint(1, rows):08d}",
                "product_type": product,
                "origination_date": origination.isoformat(),
                "cut_off_date": cut_off.isoformat(),
                "original_amount": f"{original:.2f}",
                "outstanding_balance": f"{balance:.2f}",
                "days_past_due": random_days_past_due(rng),
                "currency": "MXN",
            }
        )
    return loans


def write_files(loans: list[dict], cut_off: date, output_dir: Path) -> tuple[Path, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    stem = f"loans_{cut_off:%Y%m%d}"
    data_path = output_dir / f"{stem}.csv"
    ctl_path = output_dir / f"{stem}.ctl"

    with data_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(loans)

    total = sum(Decimal(loan["outstanding_balance"]) for loan in loans)
    with ctl_path.open("w", encoding="utf-8") as f:
        f.write(f"file_name={data_path.name}\n")
        f.write(f"cut_off_date={cut_off.isoformat()}\n")
        f.write(f"record_count={len(loans)}\n")
        f.write(f"total_balance={total:.2f}\n")

    return data_path, ctl_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a synthetic loan portfolio.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="Cut-off date, YYYY-MM-DD")
    parser.add_argument("--rows", type=int, default=10_000, help="Number of loans")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducible data")
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    loans = generate_loans(args.date, args.rows, rng)
    data_path, ctl_path = write_files(loans, args.date, args.output_dir)
    print(f"Wrote {len(loans)} loans to {data_path}")
    print(f"Wrote control file to {ctl_path}")


if __name__ == "__main__":
    main()
