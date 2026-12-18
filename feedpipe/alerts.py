"""Alerting for late feeds and failed validations.

Alerts go to a webhook (Slack incoming webhook, Splunk HEC, Teams, etc.) set in the
FEEDPIPE_ALERT_WEBHOOK environment variable. With no webhook configured, the alert is
logged instead, so local runs never fail because of alerting.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger(__name__)

LATE_FEED = "late_feed"
VALIDATION_FAILED = "validation_failed"
ROW_COUNT_MISMATCH = "row_count_mismatch"


def build_alert(feed: str, kind: str, ds: str, details: str, owner: str = "data-eng") -> dict:
    return {
        "source": "feedpipe",
        "feed": feed,
        "kind": kind,
        "logical_date": ds,
        "owner": owner,
        "details": details,
        "raised_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "text": f":rotating_light: [{kind}] {feed} ({ds}) - {details}",
    }


def send_alert(payload: dict, webhook: str | None = None, timeout: float = 10.0) -> bool:
    """Send an alert. Returns True if it was delivered to a webhook."""
    webhook = webhook or os.environ.get("FEEDPIPE_ALERT_WEBHOOK")
    if not webhook:
        log.warning("ALERT (no webhook configured): %s", payload["text"])
        return False
    req = urllib.request.Request(
        webhook,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - URL is operator config
            return 200 <= resp.status < 300
    except OSError:
        # Never let a broken alert channel hide the original failure.
        log.exception("Could not deliver alert: %s", payload["text"])
        return False
