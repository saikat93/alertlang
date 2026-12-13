"""Exercise real PostgreSQL claims, checks, outbox and dispatch in a fresh disposable database."""

import argparse
import asyncio
import json
import os
import random
import time
from collections import Counter
from decimal import Decimal
from uuid import uuid4

from alertlang import AlertEngine, Metric, Policy, PostgresStore, Reading, Scope
from alertlang.demo import EXAMPLE
from alertlang.workers import WorkerConfig, run_workers


async def main(args):
    store = PostgresStore(os.environ["ALERTLANG_BENCH_DSN"], local=True, max_size=args.pool_size)
    await store.open()
    try:
        await store.migrate()
        async with store.tx() as tx:
            if await tx.query("SELECT 1 FROM al_rules LIMIT 1"):
                raise SystemExit("Use an empty disposable database")
            await tx.query(
                "CREATE TABLE bench_counts(tenant TEXT PRIMARY KEY, count_value INTEGER)"
            )
            for i in range(args.tenants):
                await tx.query("INSERT INTO bench_counts VALUES(?,21)", str(i))
        calls = Counter()

        def observe(key, value):
            calls[key] += value

        async def read(scope, requests):
            calls["reads"] += 1
            if args.latency:
                await asyncio.sleep(args.latency)
            if (
                args.error_fraction
                and scope.tenant_id == "0"
                and random.random() < args.error_fraction
            ):
                raise TimeoutError()
            value = 21
            if args.database_reads:
                async with store.tx() as tx:
                    value = (
                        await tx.query(
                            "SELECT count_value FROM bench_counts WHERE tenant=?", scope.tenant_id
                        )
                    )[0]["count_value"]
            return {r.id: Reading(value=Decimal(value), as_of=r.end) for r in requests}

        async def send(event):
            calls["sends"] += 1

        engine = AlertEngine(store=store, authorize=lambda a: True, observe=observe, spread=False)
        engine.register(Metric("failed_orders", "Failures", "count", "orders", read))

        async def seed(i):
            tenant = 0 if args.hot and i % 2 == 0 else i % args.tenants
            scope = Scope(tenant_id=str(tenant), actor_id="benchmark")
            draft = await engine.draft_json(
                EXAMPLE, scope=scope, policy=Policy(cadence=args.cadence)
            )
            await engine.confirm(
                scope=scope,
                token=draft.confirmation_token,
                idempotency_key=uuid4().hex,
                destination_id="bench",
            )

        for i in range(0, args.rules, 50):
            await asyncio.gather(*(seed(n) for n in range(i, min(args.rules, i + 50))))
        async with store.tx() as tx:
            now = await tx.now()
            await tx.query(
                "UPDATE al_rules SET due=? + mod(abs(hashtext(id)::bigint),cadence)"
                if args.spread
                else "UPDATE al_rules SET due=?",
                now,
            )
        config = WorkerConfig(
            workers=args.workers,
            pool_size=args.pool_size,
            eval_batch=args.batch,
            delivery_batch=args.batch,
            poll_seconds=0.01,
        )
        start = time.monotonic()
        if args.duration:
            stop = asyncio.Event()
            asyncio.get_running_loop().call_later(args.duration, stop.set)
            await run_workers(engine, config, send=send, stop=stop)
        else:
            for _ in range(args.rules + 10):
                await run_workers(engine, config, send=send, once=True)
                async with store.tx() as tx:
                    if not await tx.query(
                        """SELECT 1 FROM al_rules WHERE due<=?
                        UNION ALL SELECT 1 FROM al_outbox WHERE status='pending' LIMIT 1""",
                        now,
                    ):
                        break
        elapsed = time.monotonic() - start
        async with store.tx() as tx:
            result = (
                await tx.query(
                    """SELECT count(*) AS checks,
                percentile_disc(0.95) WITHIN GROUP(ORDER BY completed-slot) AS p95_seconds,
                percentile_disc(0.99) WITHIN GROUP(ORDER BY completed-slot) AS p99_seconds,
                pg_database_size(current_database()) AS database_bytes,
                (SELECT count(*) FROM al_outbox WHERE status='pending') AS pending,
                (SELECT count(*) FROM al_rules WHERE due<=?) AS overdue FROM al_evaluations""",
                    await tx.now(),
                )
            )[0]
        print(
            json.dumps(
                dict(
                    result,
                    seconds=round(elapsed, 3),
                    checks_per_second=round(result["checks"] / elapsed, 2),
                    counters=dict(calls),
                    settings=vars(args),
                ),
                indent=2,
            )
        )
    finally:
        await store.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for name, default in {
        "rules": 500,
        "tenants": 10,
        "workers": 4,
        "pool-size": 8,
        "batch": 25,
        "cadence": 300,
        "latency": 0.0,
        "duration": 0,
        "error-fraction": 0.0,
    }.items():
        parser.add_argument("--" + name, type=type(default), default=default)
    for flag in ["hot", "database-reads", "spread"]:
        parser.add_argument("--" + flag, action="store_true")
    options = parser.parse_args()
    if options.spread and not options.duration:
        parser.error("Use --duration when spreading the initial slots")
    asyncio.run(main(options))
