from pathlib import Path

import pytest

from feedpipe.alerts import LATE_FEED, build_alert, send_alert
from feedpipe.config import ConfigError, load_feeds
from feedpipe.scheduling import partition_decorator, sensor_timeout_seconds
from feedpipe.validation import load_schema

ROOT = Path(__file__).resolve().parents[1]


def test_repo_config_is_valid_and_schemas_exist():
    feeds = load_feeds(ROOT / "config" / "feeds.yaml")
    assert {f.name for f in feeds} == {"card_transactions", "customer_snapshot"}
    for feed in feeds:
        columns = {c.name for c in load_schema(ROOT / feed.schema_file)}
        assert feed.partition_field in columns
        assert set(feed.max_null_ratio) <= columns


def _write(tmp_path, body: str) -> Path:
    path = tmp_path / "feeds.yaml"
    path.write_text(body)
    return path


BASE = """
  - name: {name}
    gcs_bucket: b
    gcs_prefix: "x/{{ds}}/"
    schema_file: s.json
    bq_project: p
    bq_dataset: d
    bq_table: t
    partition_field: ts
"""


def test_prefix_renders_logical_date(tmp_path):
    feed = load_feeds(_write(tmp_path, "feeds:" + BASE.format(name="feed_a")))[0]
    assert feed.prefix_for("2026-12-01") == "x/2026-12-01/"
    assert feed.table_id == "p.d.t"


@pytest.mark.parametrize(
    "body, message",
    [
        ("feeds: []", "non-empty 'feeds' list"),
        ("feeds:" + BASE.format(name="feed_a") + BASE.format(name="feed_a"), "duplicate feed name"),
        ("feeds:" + BASE.format(name="Bad-Name"), "name must be lowercase"),
        ("feeds:" + BASE.format(name="feed_a") + "    expected_by_utc: '25:00'\n", "HH:MM"),
        ("feeds:" + BASE.format(name="feed_a") + "    max_null_ratio: {x: 2}\n", "between 0 and 1"),
        ("feeds:" + BASE.format(name="feed_a") + "    typo_field: 1\n", "unknown field"),
        ("feeds:\n  - name: a\n", "missing required field"),
    ],
)
def test_invalid_config_is_rejected_with_a_clear_message(tmp_path, body, message):
    with pytest.raises(ConfigError, match=message):
        load_feeds(_write(tmp_path, body))


def test_sensor_timeout():
    assert sensor_timeout_seconds("05:30") == 5 * 3600 + 30 * 60
    assert sensor_timeout_seconds("00:00") == 24 * 3600  # midnight deadline = next day


def test_partition_decorator():
    assert partition_decorator("p.d.t", "2026-12-01") == "p.d.t$20261201"


def test_alert_without_webhook_is_logged_not_raised(monkeypatch, caplog):
    monkeypatch.delenv("FEEDPIPE_ALERT_WEBHOOK", raising=False)
    payload = build_alert("card_transactions", LATE_FEED, "2026-12-01", "no file")
    assert payload["kind"] == LATE_FEED and "card_transactions" in payload["text"]
    assert send_alert(payload) is False
    assert "no file" in caplog.text
