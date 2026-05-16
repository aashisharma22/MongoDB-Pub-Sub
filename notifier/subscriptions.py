from dataclasses import dataclass
from uuid import uuid4

from notifier.models import ClientCallback, State, StateChangeEvent


@dataclass(frozen=True)
class Subscription:
    id: str
    name: str
    callback: ClientCallback
    from_state: str | None = None
    to_state: str | None = None
    any_state_change: bool = False

    def matches(self, event: StateChangeEvent) -> bool:
        if self.any_state_change:
            return True

        if self.from_state is not None and self.from_state != event.old_state:
            return False

        if self.to_state is not None and self.to_state != event.new_state:
            return False

        return True


class SubscriptionRegistry:
    def __init__(self) -> None:
        self._all_state_change: dict[str, Subscription] = {}
        self._transition_exact: dict[tuple[str, str], dict[str, Subscription]] = {}
        self._to_state: dict[str, dict[str, Subscription]] = {}
        self._from_state: dict[str, dict[str, Subscription]] = {}

    def subscribe(
        self,
        callback: ClientCallback,
        *,
        name: str | None = None,
        from_state: str | None = None,
        to_state: str | None = None,
        any_state_change: bool = False,
    ) -> str:
        if callback is None:
            raise ValueError("callback is required")

        if not any_state_change and from_state is None and to_state is None:
            raise ValueError("subscription needs a filter or any_state_change=True")

        if from_state is not None and not State.is_valid(from_state):
            raise ValueError(f"invalid from_state: {from_state}")

        if to_state is not None and not State.is_valid(to_state):
            raise ValueError(f"invalid to_state: {to_state}")

        subscription_id = str(uuid4())
        sub = Subscription(
            id=subscription_id,
            name=name or subscription_id,
            callback=callback,
            from_state=from_state,
            to_state=to_state,
            any_state_change=any_state_change,
        )

        if any_state_change:
            self._all_state_change[sub.id] = sub
        elif from_state is not None and to_state is not None:
            self._transition_exact.setdefault((from_state, to_state), {})[sub.id] = sub
        elif to_state is not None:
            self._to_state.setdefault(to_state, {})[sub.id] = sub
        elif from_state is not None:
            self._from_state.setdefault(from_state, {})[sub.id] = sub

        return sub.id

    def unsubscribe(self, subscription_id: str) -> bool:
        removed = self._all_state_change.pop(subscription_id, None) is not None

        for bucket in self._transition_exact.values():
            removed = bucket.pop(subscription_id, None) is not None or removed

        for bucket in self._to_state.values():
            removed = bucket.pop(subscription_id, None) is not None or removed

        for bucket in self._from_state.values():
            removed = bucket.pop(subscription_id, None) is not None or removed

        return removed

    def match(self, event: StateChangeEvent) -> list[Subscription]:
        matched: dict[str, Subscription] = {}

        matched.update(self._all_state_change)
        matched.update(self._transition_exact.get(event.transition_key, {}))
        matched.update(self._to_state.get(event.new_state, {}))
        matched.update(self._from_state.get(event.old_state, {}))

        return list(matched.values())
