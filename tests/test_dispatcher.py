import asyncio
import unittest

from notifier.dispatcher import Dispatcher
from notifier.metrics import Metrics
from notifier.models import State, StateChangeEvent, now_ns
from notifier.subscriptions import SubscriptionRegistry


class DispatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_fan_out_to_multiple_matching_subscribers(self) -> None:
        received: list[str] = []

        async def any_client(events: list[StateChangeEvent]) -> None:
            received.append("any")

        async def transition_client(events: list[StateChangeEvent]) -> None:
            received.append("transition")

        async def non_matching_client(events: list[StateChangeEvent]) -> None:
            received.append("non-matching")

        registry = SubscriptionRegistry()
        registry.subscribe(any_client, any_state_change=True)
        registry.subscribe(
            transition_client,
            from_state=State.PENDING.value,
            to_state=State.UPLOADED.value,
        )
        registry.subscribe(
            non_matching_client,
            from_state=State.UPLOADED.value,
            to_state=State.VERIFIED.value,
        )

        dispatcher = Dispatcher(
            registry,
            Metrics(),
            queue_size=10,
            router_workers=2,
            per_subscriber_queue_size=10,
            subscriber_batch_size=10,
            subscriber_batch_timeout_ms=1,
        )

        await dispatcher.start()

        event = StateChangeEvent(
            document_id="doc-1",
            old_state=State.PENDING.value,
            new_state=State.UPLOADED.value,
            document_version=2,
            detected_at_ns=now_ns(),
        )

        await dispatcher.publish(event)
        await asyncio.wait_for(dispatcher.wait_until_idle(), timeout=1)
        await dispatcher.stop()

        self.assertCountEqual(received, ["any", "transition"])


if __name__ == "__main__":
    unittest.main()
