from collections import deque
from dataclasses import dataclass, field
from statistics import mean
from threading import Lock
from time import time

try:
    import psutil
except ImportError:  
    psutil = None


@dataclass
class Metrics:
    events_detected: int = 0
    notifications_attempted: int = 0
    notifications_succeeded: int = 0
    notifications_failed: int = 0
    notifications_dropped: int = 0
    latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=100000))
    drops_by_subscriber: dict[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self._lock = Lock()
        self._started_at = time()
        self._last_snapshot_time = self._started_at
        self._last_events_detected = 0
        self._last_notifications_succeeded = 0
        self._process = psutil.Process() if psutil is not None else None

    def record_event(self) -> None:
        with self._lock:
            self.events_detected += 1

    def record_attempt(self, count: int = 1) -> None:
        with self._lock:
            self.notifications_attempted += count

    def record_success(self, latency_ms: float, count: int = 1) -> None:
        with self._lock:
            self.notifications_succeeded += count
            for _ in range(count):
                self.latencies_ms.append(latency_ms)

    def record_failure(self, count: int = 1) -> None:
        with self._lock:
            self.notifications_failed += count

    def record_drop(self, subscriber_id: str | None = None, count: int = 1) -> None:
        with self._lock:
            self.notifications_dropped += count

            if subscriber_id is not None:
                self.drops_by_subscriber[subscriber_id] = (
                    self.drops_by_subscriber.get(subscriber_id, 0) + count
                )

    def snapshot(self) -> dict:
        now = time()

        with self._lock:
            elapsed = max(now - self._started_at, 0.001)
            interval_elapsed = max(now - self._last_snapshot_time, 0.001)

            interval_events = self.events_detected - self._last_events_detected
            interval_notifications = (
                self.notifications_succeeded - self._last_notifications_succeeded
            )

            self._last_snapshot_time = now
            self._last_events_detected = self.events_detected
            self._last_notifications_succeeded = self.notifications_succeeded

            latencies = list(self.latencies_ms)
            events = self.events_detected
            attempted = self.notifications_attempted
            succeeded = self.notifications_succeeded
            failed = self.notifications_failed
            dropped = self.notifications_dropped
            drops_by_subscriber = dict(self.drops_by_subscriber)

        cpu_percent = self._process.cpu_percent(interval=None) if self._process else 0
        memory_mb = self._process.memory_info().rss / 1024 / 1024 if self._process else 0

        return {
            "runtime_seconds": round(elapsed, 3),
            "events_detected": events,
            "notifications_attempted": attempted,
            "notifications_succeeded": succeeded,
            "notifications_failed": failed,
            "notifications_dropped": dropped,
            "event_throughput_per_sec": round(interval_events / interval_elapsed, 2),
            "notification_throughput_per_sec": round(
                interval_notifications / interval_elapsed,
                2,
            ),
            "lifetime_events_per_sec": round(events / elapsed, 2),
            "lifetime_notifications_per_sec": round(succeeded / elapsed, 2),
            "avg_latency_ms": round(mean(latencies), 3) if latencies else 0,
            "p95_latency_ms": round(_percentile(latencies, 95), 3) if latencies else 0,
            "max_latency_ms": round(max(latencies), 3) if latencies else 0,
            "cpu_percent": cpu_percent,
            "memory_mb": round(memory_mb, 2),
            "drops_by_subscriber": drops_by_subscriber,
        }


def _percentile(values: list[float], percentile: int) -> float:
    if not values:
        return 0

    sorted_values = sorted(values)
    index = int(round((percentile / 100) * (len(sorted_values) - 1)))
    return sorted_values[index]
