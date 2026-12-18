"""Feed configuration: one YAML entry per incoming file feed.

Adding a new feed to the platform means adding one entry to config/feeds.yaml.
No new DAG code is written per feed; the DAG factory reads this config.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")


class ConfigError(ValueError):
    """Raised when feeds.yaml is invalid. The message names the feed and field."""


@dataclass(frozen=True)
class FeedConfig:
    name: str
    gcs_bucket: str
    gcs_prefix: str  # may contain {ds} -> execution date, e.g. "transactions/{ds}/"
    schema_file: str
    bq_project: str
    bq_dataset: str
    bq_table: str
    partition_field: str
    schedule: str = "@daily"
    expected_by_utc: str = "06:00"  # file must land by this time, else a late-feed alert
    min_rows: int = 1
    max_null_ratio: dict[str, float] = field(default_factory=dict)
    owner: str = "data-eng"
    tags: tuple[str, ...] = ()

    def prefix_for(self, ds: str) -> str:
        return self.gcs_prefix.format(ds=ds)

    @property
    def table_id(self) -> str:
        return f"{self.bq_project}.{self.bq_dataset}.{self.bq_table}"


_REQUIRED = (
    "name",
    "gcs_bucket",
    "gcs_prefix",
    "schema_file",
    "bq_project",
    "bq_dataset",
    "bq_table",
    "partition_field",
)


def _parse_feed(raw: dict, index: int) -> FeedConfig:
    label = raw.get("name", f"feeds[{index}]")
    missing = [k for k in _REQUIRED if not raw.get(k)]
    if missing:
        raise ConfigError(f"{label}: missing required field(s): {', '.join(missing)}")

    if not _NAME_RE.match(raw["name"]):
        raise ConfigError(
            f"{label}: name must be lowercase letters, digits and underscores (got {raw['name']!r})"
        )

    expected_by = str(raw.get("expected_by_utc", "06:00"))
    if not _HHMM_RE.match(expected_by):
        raise ConfigError(f"{label}: expected_by_utc must be HH:MM (got {expected_by!r})")

    min_rows = raw.get("min_rows", 1)
    if not isinstance(min_rows, int) or min_rows < 0:
        raise ConfigError(f"{label}: min_rows must be a non-negative integer")

    ratios = raw.get("max_null_ratio", {}) or {}
    for col, ratio in ratios.items():
        if not isinstance(ratio, (int, float)) or not 0 <= ratio <= 1:
            raise ConfigError(f"{label}: max_null_ratio.{col} must be between 0 and 1")

    known = set(FeedConfig.__dataclass_fields__)
    unknown = set(raw) - known
    if unknown:
        raise ConfigError(f"{label}: unknown field(s): {', '.join(sorted(unknown))}")

    return FeedConfig(
        **{
            **raw,
            "expected_by_utc": expected_by,
            "max_null_ratio": {k: float(v) for k, v in ratios.items()},
            "tags": tuple(raw.get("tags", ())),
        }
    )


def load_feeds(path: str | Path) -> list[FeedConfig]:
    """Load and validate every feed in a YAML file."""
    data = yaml.safe_load(Path(path).read_text()) or {}
    raw_feeds = data.get("feeds")
    if not isinstance(raw_feeds, list) or not raw_feeds:
        raise ConfigError("feeds.yaml must contain a non-empty 'feeds' list")

    feeds = [_parse_feed(raw, i) for i, raw in enumerate(raw_feeds)]

    names = [f.name for f in feeds]
    dupes = sorted({n for n in names if names.count(n) > 1})
    if dupes:
        raise ConfigError(f"duplicate feed name(s): {', '.join(dupes)}")
    return feeds
