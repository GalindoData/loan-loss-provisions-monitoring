"""Generate a synthetic loan portfolio file for one cut-off date.

Writes two files, like a source system would deliver them:
  - loans_YYYYMMDD.csv : one row per loan
  - loans_YYYYMMDD.ctl : control file with row count and total balance

With --inject it can also simulate a faulty delivery, to practice support.
The injected fault is written to data/raw/.answers/ so it can be checked
after the diagnosis, not before.
"""

import argparse
import csv
import random
from collections.abc import Callable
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


def write_data_file(loans: list[dict], path: Path, columns: list[str] = COLUMNS) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(loans)


def write_control_file(loans: list[dict], data_name: str, cut_off: date, path: Path) -> None:
    total = sum(Decimal(loan["outstanding_balance"]) for loan in loans)
    with path.open("w", encoding="utf-8") as f:
        f.write(f"file_name={data_name}\n")
        f.write(f"cut_off_date={cut_off.isoformat()}\n")
        f.write(f"record_count={len(loans)}\n")
        f.write(f"total_balance={total:.2f}\n")


# ---------------------------------------------------------------------------
# Fault injection. Each fault receives the clean loans and returns
# (loans to write in the data file, loans the control file reports,
#  columns of the data file, whether the data file is delivered).
# ---------------------------------------------------------------------------
Delivery = tuple[list[dict], list[dict], list[str], bool]


def fault_missing_file(loans, cut_off, rng) -> Delivery:
    # The control file arrives, the data file does not.
    return loans, loans, COLUMNS, False


def fault_duplicates(loans, cut_off, rng) -> Delivery:
    dupes = rng.sample(loans, k=max(1, len(loans) // 50))  # ~2% duplicated
    return loans + [dict(d) for d in dupes], loans, COLUMNS, True


def fault_volume_anomaly(loans, cut_off, rng) -> Delivery:
    # The source sends 40% fewer loans, and its control file agrees.
    kept = loans[: int(len(loans) * 0.6)]
    return kept, kept, COLUMNS, True


def fault_out_of_range(loans, cut_off, rng) -> Delivery:
    for loan in rng.sample(loans, k=max(1, len(loans) // 100)):
        loan["days_past_due"] = rng.choice([-5, 99999])
    return loans, loans, COLUMNS, True


def fault_wrong_cut_off_date(loans, cut_off, rng) -> Delivery:
    # The file name says this cut-off, but the content is from the previous month.
    previous = (cut_off.replace(day=1) - timedelta(days=1)).isoformat()
    stale = [{**loan, "cut_off_date": previous} for loan in loans]
    return stale, loans, COLUMNS, True


def fault_decimal_separator(loans, cut_off, rng) -> Delivery:
    # Some balances come in Latin format: 1.234,56 instead of 1234.56
    broken = [dict(loan) for loan in loans]
    for loan in rng.sample(broken, k=max(1, len(broken) // 100)):
        integer, cents = loan["outstanding_balance"].split(".")
        loan["outstanding_balance"] = f"{int(integer):,}".replace(",", ".") + "," + cents
    return broken, loans, COLUMNS, True


def fault_schema_change(loans, cut_off, rng) -> Delivery:
    # The source renamed a column without notice.
    renamed = [{("balance" if k == "outstanding_balance" else k): v for k, v in loan.items()} for loan in loans]
    columns = ["balance" if c == "outstanding_balance" else c for c in COLUMNS]
    return renamed, loans, columns, True


FAULTS: dict[str, Callable] = {
    "missing_file": fault_missing_file,
    "duplicates": fault_duplicates,
    "volume_anomaly": fault_volume_anomaly,
    "out_of_range": fault_out_of_range,
    "wrong_cut_off_date": fault_wrong_cut_off_date,
    "decimal_separator": fault_decimal_separator,
    "schema_change": fault_schema_change,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate a synthetic loan portfolio.")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="Cut-off date, YYYY-MM-DD")
    parser.add_argument("--rows", type=int, default=10_000, help="Number of loans")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducible data")
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    parser.add_argument(
        "--inject",
        choices=["none", "random", *FAULTS],
        default="none",
        help="Simulate a faulty delivery. 'random' may also pick no fault at all.",
    )
    args = parser.parse_args()

    rng = random.Random(args.seed)
    loans = generate_loans(args.date, args.rows, rng)

    fault = args.inject
    if fault == "random":
        fault = rng.choice(["none", *FAULTS])

    if fault == "none":
        data_loans, ctl_loans, columns, delivered = loans, loans, COLUMNS, True
    else:
        data_loans, ctl_loans, columns, delivered = FAULTS[fault](loans, args.date, rng)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    stem = f"loans_{args.date:%Y%m%d}"
    data_path = args.output_dir / f"{stem}.csv"
    ctl_path = args.output_dir / f"{stem}.ctl"

    data_path.unlink(missing_ok=True)  # never leave an older file behind
    if delivered:
        write_data_file(data_loans, data_path, columns)
        print(f"Wrote {len(data_loans)} loans to {data_path}")
    write_control_file(ctl_loans, data_path.name, args.date, ctl_path)
    print(f"Wrote control file to {ctl_path}")

    # Keep the answer out of sight until the diagnosis is done.
    answers = args.output_dir / ".answers"
    answers.mkdir(exist_ok=True)
    (answers / f"{stem}.txt").write_text(f"injected_fault={fault}\n", encoding="utf-8")
    if args.inject != "none":
        print(f"Delivery simulated. Answer saved in {answers}/ (open it after diagnosing).")


if __name__ == "__main__":
    main()
