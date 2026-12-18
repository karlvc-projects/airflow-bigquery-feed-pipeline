"""File-level checks that run BEFORE anything is loaded into BigQuery.

A bad file should fail loudly in Airflow, not land quietly in the warehouse.
Checks:
  * schema drift   - missing, unexpected or reordered columns vs. the contract
  * row count      - at least `min_rows`
  * types          - every value parses as its BigQuery type
  * required       - REQUIRED columns are never empty
  * null ratio     - per-column ceiling on empty values
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

MAX_ERRORS_REPORTED = 20


@dataclass(frozen=True)
class Column:
    name: str
    type: str  # BigQuery type: STRING, INTEGER, NUMERIC, FLOAT, BOOLEAN, DATE, TIMESTAMP
    mode: str = "NULLABLE"  # NULLABLE or REQUIRED


def load_schema(path: str | Path) -> list[Column]:
    """Read a BigQuery JSON schema file (the same file the load job uses)."""
    raw = json.loads(Path(path).read_text())
    return [Column(c["name"], c["type"].upper(), c.get("mode", "NULLABLE").upper()) for c in raw]


@dataclass
class DriftReport:
    missing: list[str] = field(default_factory=list)
    unexpected: list[str] = field(default_factory=list)
    reordered: bool = False

    @property
    def has_drift(self) -> bool:
        return bool(self.missing or self.unexpected or self.reordered)

    def describe(self) -> str:
        parts = []
        if self.missing:
            parts.append(f"missing columns: {', '.join(self.missing)}")
        if self.unexpected:
            parts.append(f"unexpected columns: {', '.join(self.unexpected)}")
        if self.reordered:
            parts.append("columns are in a different order than the schema")
        return "; ".join(parts) or "no drift"


def detect_schema_drift(schema: list[Column], header: list[str]) -> DriftReport:
    expected = [c.name for c in schema]
    actual = [h.strip() for h in header]
    report = DriftReport(
        missing=[c for c in expected if c not in actual],
        unexpected=[c for c in actual if c not in expected],
    )
    if not report.missing and not report.unexpected:
        report.reordered = actual != expected
    return report


def _parse(value: str, bq_type: str) -> None:
    """Raise ValueError if `value` is not a valid `bq_type`."""
    if bq_type == "STRING":
        return
    if bq_type in ("INTEGER", "INT64"):
        int(value)
    elif bq_type in ("NUMERIC", "BIGNUMERIC"):
        try:
            Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(value) from exc
    elif bq_type in ("FLOAT", "FLOAT64"):
        float(value)
    elif bq_type in ("BOOLEAN", "BOOL"):
        if value.lower() not in ("true", "false", "1", "0"):
            raise ValueError(value)
    elif bq_type == "DATE":
        date.fromisoformat(value)
    elif bq_type == "TIMESTAMP":
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"unsupported type {bq_type}")


@dataclass
class ValidationReport:
    feed: str
    row_count: int = 0
    drift: DriftReport = field(default_factory=DriftReport)
    errors: list[str] = field(default_factory=list)
    null_ratios: dict[str, float] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.errors and not self.drift.has_drift

    def summary(self) -> str:
        status = "PASSED" if self.ok else "FAILED"
        lines = [f"[{self.feed}] validation {status}: {self.row_count} rows"]
        if self.drift.has_drift:
            lines.append(f"  schema drift: {self.drift.describe()}")
        lines += [f"  - {e}" for e in self.errors[:MAX_ERRORS_REPORTED]]
        if len(self.errors) > MAX_ERRORS_REPORTED:
            lines.append(f"  ... and {len(self.errors) - MAX_ERRORS_REPORTED} more")
        return "\n".join(lines)


def validate_rows(
    feed: str,
    schema: list[Column],
    header: list[str],
    rows: Iterable[list[str]],
    min_rows: int = 1,
    max_null_ratio: dict[str, float] | None = None,
) -> ValidationReport:
    report = ValidationReport(feed=feed, drift=detect_schema_drift(schema, header))
    if report.drift.missing or report.drift.unexpected:
        # Column mapping is unreliable; type checks would only add noise. Count rows only.
        report.row_count = sum(1 for _ in rows)
        return report

    index = {name.strip(): i for i, name in enumerate(header)}
    nulls = {c.name: 0 for c in schema}

    for line_no, row in enumerate(rows, start=2):  # line 1 is the header
        report.row_count += 1
        if len(row) != len(header):
            report.errors.append(f"line {line_no}: expected {len(header)} fields, got {len(row)}")
            continue
        for col in schema:
            value = row[index[col.name]].strip()
            if value == "":
                nulls[col.name] += 1
                if col.mode == "REQUIRED":
                    report.errors.append(f"line {line_no}: {col.name} is REQUIRED but empty")
                continue
            try:
                _parse(value, col.type)
            except ValueError:
                report.errors.append(f"line {line_no}: {col.name}={value!r} is not a valid {col.type}")

    if report.row_count < min_rows:
        report.errors.append(f"row count {report.row_count} is below minimum {min_rows}")

    if report.row_count:
        report.null_ratios = {k: v / report.row_count for k, v in nulls.items()}
        for col, ceiling in (max_null_ratio or {}).items():
            ratio = report.null_ratios.get(col)
            if ratio is not None and ratio > ceiling:
                report.errors.append(f"{col}: {ratio:.1%} empty, above the {ceiling:.0%} limit")

    return report


def validate_csv_text(
    feed: str,
    text: str,
    schema: list[Column],
    min_rows: int = 1,
    max_null_ratio: dict[str, float] | None = None,
) -> ValidationReport:
    reader = csv.reader(io.StringIO(text))
    try:
        header = next(reader)
    except StopIteration:
        report = ValidationReport(feed=feed)
        report.errors.append("file is empty (no header row)")
        return report
    return validate_rows(feed, schema, header, reader, min_rows, max_null_ratio)
