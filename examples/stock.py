"""No key required. Run with python examples/stock.py"""

import asyncio
from decimal import Decimal

from alertlang import AlertEngine, EnglishCompiler, Metric, Reading, Scope


async def inventory(scope, requests):
    # Replace with one batched lookup scoped to scope.tenant_id and scope.actor_id.
    return {r.id: Reading(value=Decimal("7"), as_of=r.end) for r in requests}


async def send(event):
    print(event.kind, event.metric, event.value, event.unit)


async def main():
    engine = AlertEngine(compiler=EnglishCompiler())
    engine.register(Metric("stock", "Available inventory", "gauge", "items", inventory))
    scope = Scope(tenant_id="shop", actor_id="owner")
    draft = await engine.draft("Alert me when stock is below 10", scope=scope)
    print(draft.preview)
    # In a real app, wait for the authenticated user to approve this preview.
    await engine.confirm(
        scope=scope,
        token=draft.confirmation_token,
        destination_id="console",
        idempotency_key="stock-1",
    )
    await engine.evaluate_due(worker_id="local")
    await engine.dispatch_pending(send=send)


if __name__ == "__main__":
    asyncio.run(main())
