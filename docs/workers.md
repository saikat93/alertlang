# Running and tuning workers

Your host owns the schedule. Choose a recurring service, one bounded invocation per scheduled job, or your own Python loop. The package does nothing in the background on import.

## Run the PostgreSQL example

Start from the repository root with a fresh local test database. Use your own PostgreSQL login and an empty database dedicated to this example. This example assumes local credentials are already configured.

```bash
python -m pip install ".[postgres]"
createdb -h localhost alertlang_demo
export ALERTLANG_DSN="postgresql://localhost/alertlang_demo"
export ALERTLANG_LOCAL=1
python -m alertlang.migrate
python -m examples.worker_app
PYTHONPATH=. alertlang-worker examples.worker_app:build --role evaluate --workers 4 --once
PYTHONPATH=. alertlang-worker examples.worker_app:build --role deliver --workers 2 --once
```

The first command after migration inserts a demo rule. Evaluation records an incident. Delivery prints `opening stock 7 items`. Running delivery again prints nothing. Omit `--once` for continuous polling. `PYTHONPATH=.` is only needed for uninstalled example modules. Run `alertlang-worker --help` to see all flags.

For a real deployment, unset `ALERTLANG_LOCAL`. Provide an authenticated PostgreSQL DSN with a trusted root certificate. The adapter uses `sslmode=verify-full` by default. Run migrations separately with a database owner account.

## Supply your own factory

An importable, trusted `module:function` receives the open PostgreSQL store. Return an engine and an async sender. All worker replicas must register compatible metric versions. Do not load third-party module names from user input.

```python
from alertlang import AlertEngine, Metric
from myapp import permissions, transactions, messaging


def build(store):
    engine = AlertEngine(store=store, authorize=permissions.check, production=True)
    engine.register(
        Metric(
            "failed_orders",
            "Order failures",
            "count",
            "orders",
            transactions.failures,
            batch_size=50,
        )
    )
    return engine, messaging.deliver
```

`permissions.check` is a synchronous function receiving an Access object. `transactions.failures` is an async batch reader. `messaging.deliver` is an async function of a single Event. Evaluation-only workers may return `None` for the sender. See [contracts](integration.md).

## Worker settings

| Flag | Default | Meaning |
| --- | --- | --- |
| `--workers` | 1 | Async loops per process, 1–128. Run additional processes or replicas separately. |
| `--role` | both | `evaluate` reads metrics, `deliver` drains the outbox, `both` does each in order. |
| `--poll-seconds` | 1 | Sleep after each loop. Rule cadence is configured separately. |
| `--eval-batch` | 20 | Maximum rules claimed per worker tick, 1–1000. |
| `--delivery-batch` | 20 | Maximum events claimed per tick, 1–1000. |
| `--tenant-batch` | 50 | Upper bound for one tenant in each claim. This is local fairness within the candidate window. |
| `--concurrency` | 8 | Shared maximum concurrent provider and sender operations per process. |
| `--provider-concurrency` | 4 | Maximum parallel batches per metric and version in this process. |
| `--pool-size` | 8 | Maximum PostgreSQL connections per CLI process. In Python set `PostgresStore(max_size=...)` separately. |
| `--timeout` | 5 | Seconds allowed per read attempt or delivery call. |
| `--lease-seconds` | 90 | Recovery interval after worker loss. Must exceed three timeouts. |
| `--prefix` | worker | Log and lease ID prefix. Each process run adds a random suffix. |
| `--once` | off | Run one bounded tick per worker, then exit. |

## Configure in Python

```python
from alertlang.workers import WorkerConfig, run_workers


async def serve(engine, sender, shutdown_event):
    config = WorkerConfig(
        workers=4,
        role="both",
        poll_seconds=2,
        eval_batch=20,
        delivery_batch=10,
        tenant_batch=10,
        concurrency=12,
        provider_concurrency=4,
        timeout=3,
        lease_seconds=120,
    )
    await run_workers(engine, config, send=sender, stop=shutdown_event)
```

Each runner sets its engine’s concurrency budgets before work starts. Use a dedicated engine per runner. Set an `asyncio.Event` for graceful shutdown. The CLI stops claiming work on SIGINT or SIGTERM after the current bounded iteration. Run under a supervisor. If killed mid-task, workers reclaim expired leases.

### Sizing

For four processes each with `--pool-size 8`, reserve at most 32 database connections for workers plus the web and migration budgets. Worker count controls concurrent claims. It does not multiply the process-wide connection pool. Size leases for the whole batch, including queue wait, read retries and commits. Large batches with slow providers can exhaust a lease. Reduce batch size or increase the lease before adding more workers. Read batches have a deadline at 75% of the lease. Unfinished reads become unknown.

Watch queue age, provider errors and discarded leases. Separate delivery if slow external sends delay evaluations. Enforce tenant quotas across processes in the host when required. A worker name is an operational label, never an authentication credential.
