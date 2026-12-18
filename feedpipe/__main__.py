"""Validate a local file against its feed contract, exactly as the DAG would.

python -m feedpipe card_transactions sample_data/card_transactions_2026-12-01.csv
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from feedpipe.config import load_feeds
from feedpipe.validation import load_schema, validate_csv_text

ROOT = Path(__file__).resolve().parents[1]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="feedpipe", description=__doc__.splitlines()[0])
    parser.add_argument("feed", help="feed name from config/feeds.yaml")
    parser.add_argument("file", type=Path, help="CSV file to validate")
    parser.add_argument("--config", type=Path, default=ROOT / "config" / "feeds.yaml")
    args = parser.parse_args(argv)

    feeds = {f.name: f for f in load_feeds(args.config)}
    if args.feed not in feeds:
        parser.error(f"unknown feed {args.feed!r}; known: {', '.join(sorted(feeds))}")
    feed = feeds[args.feed]

    report = validate_csv_text(
        feed.name,
        args.file.read_text(encoding="utf-8-sig"),
        load_schema(ROOT / feed.schema_file),
        min_rows=feed.min_rows,
        max_null_ratio=feed.max_null_ratio,
    )
    print(report.summary())
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
