"""Demo factory for an isolated PostgreSQL database containing only test rules."""

import asyncio
import os
from uuid import uuid4

from alertlang import AlertEngine, EnglishCompiler, Metric, PostgresStore, Scope
from examples.stock import inventory, send

SCOPE = Scope(tenant_id="shop", actor_id="owner")


def build(store):
    def permitted(access):
        return (
            access.scope == SCOPE
            and access.metric in (None, "stock")
            and access.destination_id in (None, "console")
        )

    engine = AlertEngine(store=store, compiler=EnglishCompiler(), authorize=permitted, spread=False)
    engine.register(Metric("stock", "Inventory", "gauge", "items", inventory))
    return engine, send


async def seed():
    store = PostgresStore(os.environ["ALERTLANG_DSN"], local=os.getenv("ALERTLANG_LOCAL") == "1")
    await store.open()
    try:
        engine, _ = build(store)
        draft = await engine.draft("Stock below 10", scope=SCOPE)
        print(draft.preview)
        rule = await engine.confirm(
            scope=SCOPE,
            token=draft.confirmation_token,
            destination_id="console",
            idempotency_key=uuid4().hex,
        )
        print("Created", rule.id)
    finally:
        await store.close()


if __name__ == "__main__":
    asyncio.run(seed())
