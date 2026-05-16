import asyncio
import random

from notifier.models import StateChangeEvent


def make_mock_client(
    name: str,
    *,
    print_events: bool = False,
    min_delay_ms: int = 0,
    max_delay_ms: int = 0,
):
    async def client(events: list[StateChangeEvent]) -> None:
        delay = random.randint(min_delay_ms, max_delay_ms) / 1000

        if delay > 0:
            await asyncio.sleep(delay)

        if print_events:
            for event in events:
                print(
                    f"[{name}] document={event.document_id} "
                    f"{event.old_state}->{event.new_state} "
                    f"version={event.document_version}"
                )

    return client


def make_slow_client(name: str, *, print_events: bool = False, delay_ms: int = 250):
    async def client(events: list[StateChangeEvent]) -> None:
        await asyncio.sleep(delay_ms / 1000)

        if print_events:
            for event in events:
                print(f"[{name}] slow client handled document={event.document_id}")

    return client
