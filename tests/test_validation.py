from pathlib import Path

import pytest

from feedpipe.__main__ import main
from feedpipe.validation import Column, detect_schema_drift, validate_csv_text

ROOT = Path(__file__).resolve().parents[1]

SCHEMA = [
    Column("id", "STRING", "REQUIRED"),
    Column("ts", "TIMESTAMP", "REQUIRED"),
    Column("amount", "NUMERIC"),
    Column("qty", "INTEGER"),
    Column("flag", "BOOLEAN"),
    Column("day", "DATE"),
]
HEADER = "id,ts,amount,qty,flag,day\n"


def test_clean_file_passes():
    text = HEADER + "a,2026-12-01T10:00:00Z,10.50,3,true,2026-12-01\n"
    report = validate_csv_text("t", text, SCHEMA)
    assert report.ok, report.summary()
    assert report.row_count == 1


def test_drift_detects_missing_and_unexpected_columns():
    drift = detect_schema_drift(SCHEMA, ["id", "timestamp", "amount", "qty", "flag", "day", "channel"])
    assert drift.missing == ["ts"]
    assert drift.unexpected == ["timestamp", "channel"]
    assert drift.has_drift


def test_drift_detects_reordering_only():
    drift = detect_schema_drift(SCHEMA, ["ts", "id", "amount", "qty", "flag", "day"])
    assert drift.reordered and not drift.missing and not drift.unexpected


@pytest.mark.parametrize(
    "row, message",
    [
        (",2026-12-01T10:00:00Z,1,1,true,2026-12-01", "id is REQUIRED but empty"),
        ("a,yesterday,1,1,true,2026-12-01", "not a valid TIMESTAMP"),
        ("a,2026-12-01T10:00:00Z,ten,1,true,2026-12-01", "not a valid NUMERIC"),
        ("a,2026-12-01T10:00:00Z,1,1.5,true,2026-12-01", "not a valid INTEGER"),
        ("a,2026-12-01T10:00:00Z,1,1,maybe,2026-12-01", "not a valid BOOLEAN"),
        ("a,2026-12-01T10:00:00Z,1,1,true,01/12/2026", "not a valid DATE"),
        ("a,2026-12-01T10:00:00Z,1", "expected 6 fields, got 3"),
    ],
)
def test_bad_values_are_reported_with_line_numbers(row, message):
    report = validate_csv_text("t", HEADER + row + "\n", SCHEMA)
    assert not report.ok
    assert any(message in e and e.startswith("line 2") for e in report.errors), report.errors


def test_min_rows_and_null_ratio():
    rows = "".join(f"r{i},2026-12-01T10:00:00Z,,1,true,2026-12-01\n" for i in range(4))
    report = validate_csv_text("t", HEADER + rows, SCHEMA, min_rows=10, max_null_ratio={"amount": 0.5})
    assert "row count 4 is below minimum 10" in report.errors
    assert any("amount: 100.0% empty" in e for e in report.errors)


def test_empty_file():
    report = validate_csv_text("t", "", SCHEMA)
    assert not report.ok and "file is empty" in report.errors[0]


def test_cli_on_sample_files(capsys):
    good = ROOT / "sample_data" / "card_transactions_2026-12-01.csv"
    drifted = ROOT / "sample_data" / "card_transactions_2026-12-02_drifted.csv"
    assert main(["card_transactions", str(good)]) == 0
    assert main(["card_transactions", str(drifted)]) == 1
    assert "missing columns: txn_ts" in capsys.readouterr().out
