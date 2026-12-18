"""Generate synthetic sample files (no real customer data). Deterministic via a fixed seed."""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "sample_data"
rng = random.Random(42)
CATEGORIES = ["grocery", "travel", "fuel", "restaurants", "online_retail", ""]


def card_transactions(path: Path, rows: int = 250, ds: str = "2026-12-01") -> None:
    start = datetime.fromisoformat(f"{ds}T00:00:00+00:00")
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            ["txn_id", "account_id", "txn_ts", "amount", "currency", "merchant_category", "is_international"]
        )
        for i in range(rows):
            ts = start + timedelta(seconds=rng.randint(0, 86_399))
            w.writerow(
                [
                    f"T{ds.replace('-', '')}{i:06d}",
                    f"A{rng.randint(1, 400):05d}",
                    ts.isoformat(),
                    f"{rng.uniform(1, 900):.2f}",
                    "USD",
                    rng.choices(CATEGORIES, weights=[25, 10, 15, 20, 28, 2])[0],
                    rng.choice(["true", "false", "false", "false"]),
                ]
            )


def drifted_card_transactions(path: Path) -> None:
    """Same feed after an upstream change: a renamed column and a new one."""
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "txn_id",
                "account_id",
                "txn_timestamp",
                "amount",
                "currency",
                "merchant_category",
                "is_international",
                "channel",
            ]
        )
        w.writerow(["T1", "A00001", "2026-12-02T10:00:00+00:00", "12.50", "USD", "fuel", "false", "pos"])


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    card_transactions(OUT / "card_transactions_2026-12-01.csv")
    drifted_card_transactions(OUT / "card_transactions_2026-12-02_drifted.csv")
    print(f"wrote sample files to {OUT}")
