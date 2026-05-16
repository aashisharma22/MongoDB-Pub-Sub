import os
from dataclasses import dataclass

from dotenv import load_dotenv


load_dotenv()


def _int_from_env(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default

    try:
        value = int(raw)
    except ValueError:
        return default

    return max(value, minimum)


@dataclass(frozen=True)
class Config:
    mongo_uri: str
    mongo_db: str
    mongo_collection: str
    mongo_transition_log_collection: str
    poll_interval_ms: int
    poll_batch_size: int
    dispatcher_queue_size: int
    router_workers: int
    per_subscriber_queue_size: int
    subscriber_batch_size: int
    subscriber_batch_timeout_ms: int
    subscriber_group_size: int
    enable_slow_client: bool
    slow_client_count: int
    slow_client_delay_ms: int
    benchmark_target_updates_per_second: int
    benchmark_duration_seconds: int
    print_client_events: bool

    @staticmethod
    def from_env() -> "Config":
        return Config(
            mongo_uri=os.getenv("MONGO_URI", "mongodb://localhost:27017"),
            mongo_db=os.getenv("MONGO_DB", "event_notifier"),
            mongo_collection=os.getenv("MONGO_COLLECTION", "documents"),
            mongo_transition_log_collection=os.getenv(
                "MONGO_TRANSITION_LOG_COLLECTION",
                "state_transition_log",
            ),
            poll_interval_ms=_int_from_env("POLL_INTERVAL_MS", 50),
            poll_batch_size=_int_from_env("POLL_BATCH_SIZE", 5000),
            dispatcher_queue_size=_int_from_env("DISPATCHER_QUEUE_SIZE", 100000),
            router_workers=_int_from_env("ROUTER_WORKERS", 4),
            per_subscriber_queue_size=_int_from_env("PER_SUBSCRIBER_QUEUE_SIZE", 1000),
            subscriber_batch_size=_int_from_env("SUBSCRIBER_BATCH_SIZE", 100),
            subscriber_batch_timeout_ms=_int_from_env("SUBSCRIBER_BATCH_TIMEOUT_MS", 10),
            subscriber_group_size=_int_from_env("SUBSCRIBER_GROUP_SIZE", 10),
            enable_slow_client=os.getenv("ENABLE_SLOW_CLIENT", "0") == "1",
            slow_client_count=_int_from_env("SLOW_CLIENT_COUNT", 3),
            slow_client_delay_ms=_int_from_env("SLOW_CLIENT_DELAY_MS", 300),
            benchmark_target_updates_per_second=_int_from_env(
                "BENCHMARK_TARGET_UPDATES_PER_SECOND",
                5000,
            ),
            benchmark_duration_seconds=_int_from_env("BENCHMARK_DURATION_SECONDS", 10),
            print_client_events=os.getenv("PRINT_CLIENT_EVENTS", "0") == "1",
        )
