from pymongo import MongoClient, UpdateOne

from notifier.config import Config
from notifier.models import State, now_ns


def seed_documents(total: int = 10000) -> None:
    if total <= 0:
        raise ValueError("total must be greater than 0")

    config = Config.from_env()
    client = MongoClient(config.mongo_uri)
    database = client[config.mongo_db]
    collection = database[config.mongo_collection]
    transition_log = database[config.mongo_transition_log_collection]

    transition_log.delete_many({})

    operations = []

    for index in range(total):
        operations.append(
            UpdateOne(
                {"external_id": f"doc-{index}"},
                {
                    "$set": {
                        "external_id": f"doc-{index}",
                        "state": State.PENDING.value,
                        "version": 1,
                        "state_updated_at_ns": now_ns(),
                    }
                },
                upsert=True,
            )
        )

    result = collection.bulk_write(operations, ordered=False)
    print(
        f"Seeded {total} documents "
        f"(upserted={result.upserted_count}, modified={result.modified_count}); "
        "cleared transition log"
    )


if __name__ == "__main__":
    seed_documents()
