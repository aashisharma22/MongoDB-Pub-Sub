import asyncio
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING
from pymongo.errors import PyMongoError

from notifier.dispatcher import Dispatcher
from notifier.models import State, StateChangeEvent, now_ns


class MongoTransitionLogPoller:
   

    def __init__(
        self,
        transition_log_collection,
        dispatcher: Dispatcher,
        *,
        poll_interval_ms: int,
        poll_batch_size: int,
    ) -> None:
        self.transition_log_collection = transition_log_collection
        self.dispatcher = dispatcher
        self.poll_interval = poll_interval_ms / 1000
        self.poll_batch_size = poll_batch_size
        self._last_seen_created_at_ns = 0
        self._seen_ids_at_checkpoint: set[Any] = set()
        self._running = False

    async def ensure_indexes(self) -> None:
        await self.transition_log_collection.create_index(
            [("created_at_ns", ASCENDING), ("_id", ASCENDING)]
        )
        await self.transition_log_collection.create_index([("document_id", ASCENDING)])
        await self.transition_log_collection.create_index(
            [("old_state", ASCENDING), ("new_state", ASCENDING)]
        )

    async def initialize_checkpoint(self) -> None:
        latest = await self.transition_log_collection.find_one(
            {},
            {"created_at_ns": 1},
            sort=[("created_at_ns", -1)],
        )

        if latest is not None:
            self._last_seen_created_at_ns = _safe_int(latest.get("created_at_ns"), default=0)
            cursor = self.transition_log_collection.find(
                {"created_at_ns": self._last_seen_created_at_ns},
                {"_id": 1},
            )
            self._seen_ids_at_checkpoint = {row["_id"] async for row in cursor}

        print(
            "[poller] initialized transition-log checkpoint at "
            f"{self._last_seen_created_at_ns}"
        )

    async def start(self) -> None:
        self._running = True
        await self.ensure_indexes()
        await self.initialize_checkpoint()

        while self._running:
            try:
                rows_seen = await self.poll_once()
            except PyMongoError as exc:
                print(f"[poller] MongoDB error: {exc}")
                await asyncio.sleep(min(self.poll_interval * 5, 2))
                continue
            except Exception as exc:
                print(f"[poller] unexpected error: {exc}")
                await asyncio.sleep(min(self.poll_interval * 5, 2))
                continue

            if rows_seen == 0:
                await asyncio.sleep(self.poll_interval)

    async def stop(self) -> None:
        self._running = False

    async def poll_once(self) -> int:
        cursor = (
            self.transition_log_collection.find(
                {"created_at_ns": {"$gte": self._last_seen_created_at_ns}},
                {
                    "document_id": 1,
                    "old_state": 1,
                    "new_state": 1,
                    "document_version": 1,
                    "created_at_ns": 1,
                },
            )
            .sort([("created_at_ns", ASCENDING), ("_id", ASCENDING)])
            .limit(self.poll_batch_size)
        )

        max_seen = self._last_seen_created_at_ns
        ids_at_max_seen: set[Any] = set()
        rows_seen = 0

        async for row in cursor:
            transition_id = row["_id"]
            created_at_ns = _safe_int(row.get("created_at_ns"), default=0)

            if (
                created_at_ns == self._last_seen_created_at_ns
                and transition_id in self._seen_ids_at_checkpoint
            ):
                continue

            rows_seen += 1
            old_state = row.get("old_state")
            new_state = row.get("new_state")

            if not State.is_valid(old_state) or not State.is_valid(new_state):
                continue

            event = StateChangeEvent(
                document_id=row.get("document_id"),
                old_state=old_state,
                new_state=new_state,
                document_version=_safe_int(row.get("document_version"), default=0),
                detected_at_ns=now_ns(),
                source_updated_at_ns=created_at_ns,
                transition_id=transition_id,
            )
            await self.dispatcher.publish(event)

            if created_at_ns > max_seen:
                max_seen = created_at_ns
                ids_at_max_seen = {transition_id}
            elif created_at_ns == max_seen:
                ids_at_max_seen.add(transition_id)

        if max_seen > self._last_seen_created_at_ns:
            self._last_seen_created_at_ns = max_seen
            self._seen_ids_at_checkpoint = ids_at_max_seen
        elif ids_at_max_seen:
            self._seen_ids_at_checkpoint.update(ids_at_max_seen)

        return rows_seen


async def get_database(mongo_uri: str, db_name: str):
    client = AsyncIOMotorClient(
        mongo_uri,
        serverSelectionTimeoutMS=3000,
        connectTimeoutMS=3000,
        socketTimeoutMS=3000,
        maxPoolSize=100,
    )
    await client.admin.command("ping")
    return client[db_name]


def _safe_int(value: Any, *, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default
