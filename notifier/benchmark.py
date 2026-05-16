import argparse
import random
import time

from pymongo import InsertOne, MongoClient, UpdateOne

from notifier.config import Config
from notifier.models import State, now_ns


VALID_TRANSITIONS = [
    (State.PENDING.value, State.UPLOADED.value),
    (State.UPLOADED.value, State.VERIFIED.value),
    (State.VERIFIED.value, State.PROCESSING.value),
    (State.PROCESSING.value, State.COMPLETED.value),
    (State.COMPLETED.value, State.PENDING.value),
]


def run_benchmark(
    updates: int | None = None,
    *,
    target_rate: int | None = None,
    duration_seconds: int | None = None,
    batch_interval_seconds: float = 0.1,
) -> None:
    config = Config.from_env()
    target_rate = target_rate or config.benchmark_target_updates_per_second
    duration_seconds = duration_seconds or config.benchmark_duration_seconds

    if updates is None:
        updates = target_rate * duration_seconds

    if updates <= 0:
        raise ValueError("updates must be greater than 0")

    client = MongoClient(config.mongo_uri)
    database = client[config.mongo_db]
    collection = database[config.mongo_collection]
    transition_log = database[config.mongo_transition_log_collection]

    docs = list(collection.find({}, {"_id": 1, "state": 1, "version": 1}).limit(max(updates, 1000)))

    if not docs:
        raise RuntimeError("No documents found. Run: python -m notifier.seed")

    total_written = 0
    started = time.perf_counter()
    deadline = started + duration_seconds if target_rate else None
    batch_size = max(1, int(target_rate * batch_interval_seconds)) if target_rate else updates

    print(f"Target rate: {target_rate} updates/sec")
    print(f"Duration: {duration_seconds}s")
    print(f"Planned updates: {updates}")

    while total_written < updates:
        if deadline is not None and time.perf_counter() >= deadline:
            break

        loop_started = time.perf_counter()
        remaining = updates - total_written
        current_batch_size = min(batch_size, remaining)

        _write_batch(
            collection,
            transition_log,
            docs,
            current_batch_size,
        )
        total_written += current_batch_size

        if target_rate:
            elapsed = time.perf_counter() - loop_started
            sleep_for = max(0, batch_interval_seconds - elapsed)

            if sleep_for > 0:
                time.sleep(sleep_for)

    elapsed = time.perf_counter() - started
    print(f"Applied {total_written} updates in {elapsed:.3f}s")
    print(f"Actual write throughput: {total_written / max(elapsed, 0.001):.2f} updates/sec")


def _write_batch(collection, transition_log, docs: list[dict], updates: int) -> None:
    document_updates = []
    transition_inserts = []
    selected_docs = (
        random.sample(docs, k=updates)
        if updates <= len(docs)
        else [random.choice(docs) for _ in range(updates)]
    )

    for doc in selected_docs:
        old_state = doc.get("state", State.PENDING.value)
        next_state = _next_state(old_state)
        next_version = int(doc.get("version", 1)) + 1
        updated_at_ns = now_ns()

        document_updates.append(
            UpdateOne(
                {"_id": doc["_id"]},
                {
                    "$set": {
                        "state": next_state,
                        "state_updated_at_ns": updated_at_ns,
                    },
                    "$inc": {"version": 1},
                },
            )
        )
        transition_inserts.append(
            InsertOne(
                {
                    "document_id": doc["_id"],
                    "old_state": old_state,
                    "new_state": next_state,
                    "document_version": next_version,
                    "created_at_ns": updated_at_ns,
                }
            )
        )
        doc["state"] = next_state
        doc["version"] = next_version

    collection.bulk_write(document_updates, ordered=False)
    transition_log.bulk_write(transition_inserts, ordered=False)


def _next_state(old_state: str) -> str:
    for source, target in VALID_TRANSITIONS:
        if source == old_state:
            return target

    return State.PENDING.value


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run MongoDB state update benchmark.")
    parser.add_argument(
        "updates",
        nargs="?",
        type=int,
        help="Optional total updates. If omitted, rate * duration is used.",
    )
    parser.add_argument("--rate", type=int, help="Target updates per second.")
    parser.add_argument("--duration", type=int, help="Benchmark duration in seconds.")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_benchmark(
        args.updates,
        target_rate=args.rate,
        duration_seconds=args.duration,
    )
