from dataclasses import dataclass, field

from .models import Event


@dataclass
class FakeClock:
    now: int = 1704067200

    def __call__(self) -> float:
        return float(self.now)

    def advance(self, seconds: int = 60) -> None:
        self.now += seconds


@dataclass
class Recorder:
    events: list[Event] = field(default_factory=list)

    async def __call__(self, event: Event) -> None:
        self.events.append(event)
