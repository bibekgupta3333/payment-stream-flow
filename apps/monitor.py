"""Read a single publication from one Prometheus instant query."""

import json
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from http.client import HTTPException
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

FRESHNESS = "payment_gold_freshness_seconds"
COMMIT = "payment_gold_commit_timestamp_seconds"
SIZE = "payment_gold_sample_size"


def http_url(value: str) -> str:
    try:
        parts = urlsplit(value)
        if parts.scheme in ("http", "https") and parts.hostname and not parts.username:
            return value.rstrip("/")
    except ValueError:
        pass
    return ""


@dataclass(frozen=True)
class Gold:
    status: str
    latency: str = ""
    percent: float = 0
    committed: str = ""
    size: int = 0


class Monitor:
    def __init__(self, endpoint: str, clock: Callable[[], float] = time.time):
        self.endpoint = http_url(endpoint)
        self.clock = clock

    def read(self) -> Gold:
        unavailable = Gold("Gold monitoring unavailable")
        if not self.endpoint:
            return unavailable
        query = urlencode({"query": f'{{__name__=~"{FRESHNESS}|{COMMIT}|{SIZE}"}}'})
        try:
            with urlopen(
                f"{self.endpoint}/api/v1/query?{query}", timeout=2
            ) as response:
                data = json.loads(response.read(65536))
            if data["status"] != "success":
                return unavailable
            results = data["data"]["result"]
            if not results:
                return Gold("No publication yet")
            if len(results) != 3:
                return unavailable
            # Never merge metrics from unrelated environments into one verdict.
            labels = [sample["metric"].copy() for sample in results]
            values = {
                label.pop("__name__"): float(sample["value"][1])
                for label, sample in zip(labels, results)
            }
            if not labels[0] == labels[1] == labels[2]:
                return unavailable
            latency, commit, size = values[FRESHNESS], values[COMMIT], values[SIZE]
            if not all(
                math.isfinite(value) and value >= 0 for value in values.values()
            ):
                return unavailable
            if not size:
                return Gold("No publication yet")
            age = self.clock() - commit
            if not size.is_integer() or age < 0:
                return unavailable
            verdict = "Within target" if latency < 3600 else "Over target"
            minutes, seconds = divmod(int(latency), 60)
            return Gold(
                "Stale" if age > 600 else verdict,
                f"{minutes}m {seconds:02}s",
                min(latency / 36, 100),
                datetime.fromtimestamp(commit, UTC).strftime("%Y-%m-%d %H:%M:%S UTC"),
                int(size),
            )
        except (
            OSError,
            HTTPException,
            LookupError,
            TypeError,
            ValueError,
            AttributeError,
            OverflowError,
        ):
            return unavailable
