import unittest

from notifier.models import State, StateChangeEvent, now_ns
from notifier.subscriptions import SubscriptionRegistry


async def noop_client(events: list[StateChangeEvent]) -> None:
    return None


class SubscriptionRegistryTests(unittest.TestCase):
    def test_matches_only_relevant_subscribers(self) -> None:
        registry = SubscriptionRegistry()

        any_id = registry.subscribe(noop_client, any_state_change=True)
        pending_uploaded_id = registry.subscribe(
            noop_client,
            from_state=State.PENDING.value,
            to_state=State.UPLOADED.value,
        )
        uploaded_verified_id = registry.subscribe(
            noop_client,
            from_state=State.UPLOADED.value,
            to_state=State.VERIFIED.value,
        )
        completed_id = registry.subscribe(
            noop_client,
            to_state=State.COMPLETED.value,
        )

        event = StateChangeEvent(
            document_id="doc-1",
            old_state=State.PENDING.value,
            new_state=State.UPLOADED.value,
            document_version=2,
            detected_at_ns=now_ns(),
        )

        matched_ids = {sub.id for sub in registry.match(event)}

        self.assertIn(any_id, matched_ids)
        self.assertIn(pending_uploaded_id, matched_ids)
        self.assertNotIn(uploaded_verified_id, matched_ids)
        self.assertNotIn(completed_id, matched_ids)

    def test_unsubscribe_removes_subscriber(self) -> None:
        registry = SubscriptionRegistry()
        subscription_id = registry.subscribe(noop_client, any_state_change=True)

        self.assertTrue(registry.unsubscribe(subscription_id))
        self.assertFalse(registry.unsubscribe(subscription_id))

        event = StateChangeEvent(
            document_id="doc-1",
            old_state=State.PENDING.value,
            new_state=State.UPLOADED.value,
            document_version=2,
            detected_at_ns=now_ns(),
        )

        self.assertEqual(registry.match(event), [])

    def test_rejects_invalid_state_filter(self) -> None:
        registry = SubscriptionRegistry()

        with self.assertRaises(ValueError):
            registry.subscribe(
                noop_client,
                from_state="UNKNOWN",
                to_state=State.UPLOADED.value,
            )


if __name__ == "__main__":
    unittest.main()
