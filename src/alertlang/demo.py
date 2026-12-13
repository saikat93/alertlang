"""Exercise the real scheduler and delivery path using a fixed compiler response."""

import asyncio
from decimal import Decimal

from . import (
    AlertEngine,
    Expression,
    FixtureCompiler,
    MemoryStore,
    Metric,
    Proposal,
    Reading,
    Request,
    Scope,
)
from .testing import FakeClock, Recorder

PROMPT = "Notify me when more than 20 orders fail in the last 10 minutes."
EXAMPLE = Expression.model_validate(
    {
        "schema_version": 1,
        "metric": "failed_orders",
        "metric_version": 1,
        "filters": {},
        "unit": "orders",
        "window": {"kind": "rolling", "seconds": 600},
        "comparison": {"kind": "threshold", "operator": "gt", "value": "20"},
    }
)


async def main() -> None:
    clock = FakeClock()
    store = MemoryStore(clock)
    compiler = FixtureCompiler({PROMPT: Proposal(status="draft", expression=EXAMPLE)})
    engine = AlertEngine(store=store, compiler=compiler)
    scope = Scope(tenant_id="demo", actor_id="alice")
    sender = Recorder()

    async def read(scope: Scope, requests: list[Request]) -> dict[str, Reading]:
        return {r.id: Reading(value=Decimal(count), as_of=r.end) for r in requests}

    engine.register(Metric("failed_orders", "Failed orders in interval", "count", "orders", read))
    print("Offline demo (fixture compiler)\n" + PROMPT)
    draft = await engine.draft(PROMPT, scope=scope)
    print(draft.preview)
    assert draft.confirmation_token
    await engine.confirm(
        token=draft.confirmation_token,
        scope=scope,
        destination_id="console",
        idempotency_key="demo",
    )
    for count in [20, 21, 25, 18, 22]:
        await engine.evaluate_due(worker_id="demo")
        sent = await engine.dispatch_pending(send=sender)
        print(f"{count} failed orders   " + ("OPEN" if sent else "—"))
        clock.advance()
    print(f"{len(sender.events)} opening notifications")
    store.close()


if __name__ == "__main__":
    asyncio.run(main())
