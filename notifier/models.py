from dataclasses import dataclass
from enum import Enum
from time import time_ns
from typing import Any, Awaitable, Callable


class State(str, Enum):
    PENDING = "PENDING"
    UPLOADED = "UPLOADED"
    VERIFIED = "VERIFIED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"

    @classmethod
    def values(cls) -> set[str]:
        return {state.value for state in cls}

    @classmethod
    def is_valid(cls, value: Any) -> bool:
        return isinstance(value, str) and value in cls.values()


@dataclass(frozen=True)
class StateChangeEvent:
    document_id: Any
    old_state: str
    new_state: str
    document_version: int
    detected_at_ns: int
    source_updated_at_ns: int | None = None
    transition_id: Any | None = None

    @property
    def transition_key(self) -> tuple[str, str]:
        return self.old_state, self.new_state


ClientCallback = Callable[[list[StateChangeEvent]], Awaitable[None] | None]


def now_ns() -> int:
    return time_ns()
