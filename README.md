# AlertLang

Turn plain English into alert rules your users can review. Evaluate those rules against **your own Python metrics** with zero model calls at runtime.

[Download the alpha](https://github.com/saikat93/alertlang/releases/tag/v0.1.0a1) · [Worker configuration](docs/workers.md) · [API guide](docs/integration.md) · [Deployment and benchmarks](docs/operations.md)

> “Notify me when failed orders exceed 20 in the last ten minutes.”

An application registers what “failed orders” means. A compiler proposes a condition. After approval, workers fetch counts and open an incident when the count crosses the threshold. Your application decides where notifications go.

| Failed orders | 20 | 21 | 25 | 18 | 22 |
| --- | --- | --- | --- | --- | --- |
| Action | Stay clear | **Notify** | Already open | Reset | **Notify** |

## Try it in a minute

Use Python 3.11 or newer in a virtual environment. Install the versioned wheel directly from GitHub. This alpha is distributed via GitHub Releases.

```bash
python -m pip install https://github.com/saikat93/alertlang/releases/download/v0.1.0a1/alertlang-0.1.0a1-py3-none-any.whl
python -m alertlang.demo
```

The demo uses a fixed compiler response and a fake clock. You should see **2 opening notifications**. It needs no account, model key, database server or external sender.

## Build your first alert

Save this as `stock_alert.py` and run `python stock_alert.py`. Change the sentence or the inventory reading to experiment with the offline English grammar.

```python
import asyncio
from decimal import Decimal
from alertlang import AlertEngine, EnglishCompiler, Metric, Reading, Scope


async def inventory(scope, requests):
    # Replace 7 with your tenant-scoped stock lookup at each requested time.
    return {r.id: Reading(value=Decimal("7"), as_of=r.end) for r in requests}


async def notify(event):
    print(event.kind, event.metric, event.value, event.unit)


async def main():
    engine = AlertEngine(compiler=EnglishCompiler())
    engine.register(Metric("stock", "Available inventory", "gauge", "items", inventory))
    scope = Scope(actor_id="owner")
    draft = await engine.draft("Alert me when stock is below 10", scope=scope)
    if draft.needs_clarification:
        print(draft.question)
        return
    print(draft.preview)
    if input("Activate this alert? [y/N] ").strip().lower() != "y":
        return
    await engine.confirm(
        scope=scope,
        token=draft.confirmation_token,
        destination_id="console",
        idempotency_key="stock-1",
    )
    await engine.evaluate_due(worker_id="local")
    await engine.dispatch_pending(send=notify)


asyncio.run(main())
```

The example runs one check and prints `opening stock 7 items`. In-memory rules disappear when the process exits. For ongoing monitoring use [PostgreSQL and configurable workers](docs/workers.md) or invoke the two async methods from your own scheduler.

**Tenant IDs are optional.** Use `Scope(actor_id="owner")` for a single organization or personal project. In a multi-tenant application, use `Scope(actor_id="owner", tenant_id="shop")`. An omitted tenant has its own isolated namespace and never means all tenants.

## Choose how users create rules

| Interface | Good fit |
| --- | --- |
| `EnglishCompiler()` | Offline thresholds such as “stock below 10”, “spend above 100 today” or “failed orders above 20 in the last 10 minutes”. Use registered metric names with spaces or underscores. |
| `OpenAICompiler(...)` | Flexible natural language, filters and period comparisons. Includes an optional compatible-server URL. [Preview example](examples/ai.py). |
| `engine.draft_json(...)` | Existing rule editors, forms or service integrations. See the [expression schema](src/alertlang/expression.schema.json). |
| Custom `Compiler` | Bring your own model or parser. Return a typed proposal, clarification or unsupported result. |

The AI adapter sends the redacted instruction and permitted metric definitions to your configured model during drafting. Provider charges may apply. Users should review every draft before activating it. Evaluation and delivery work with the compiler disconnected.

## Get the source and optional features

[Download the source ZIP](https://github.com/saikat93/alertlang/archive/refs/tags/v0.1.0a1.zip) or clone the release.

```bash
git clone --branch v0.1.0a1 https://github.com/saikat93/alertlang.git
cd alertlang
python -m pip install ".[postgres,openai,telemetry]"
python -m examples.stock
alertlang-worker --help
```

Install only the extras you need. To try the optional model example, supply `OPENAI_API_KEY` and `ALERTLANG_MODEL` through your environment, then run `python -m examples.ai`.

## Configure background workers

Start evaluation and delivery independently or combine both roles. Here is a split deployment with a host-supplied factory and a migrated database.

```bash
alertlang-worker myapp.alerts:build --role evaluate --workers 4 --eval-batch 25 --poll-seconds 2
alertlang-worker myapp.alerts:build --role deliver --workers 2 --delivery-batch 10
```

See the [runnable worker example](docs/workers.md) to configure concurrency, connection pools, per-tenant limits, timeouts, leases, and graceful shutdown.

**Status · 0.1.0a1** — Early release for evaluation. Review the [measured limits and outstanding qualification work](docs/operations.md) before deploying. Delivery is at least once. Use the event ID to deduplicate external effects.

Apache-2.0 · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)
