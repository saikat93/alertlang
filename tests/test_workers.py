import asyncio

import pytest

from alertlang import AlertEngine, EnglishCompiler, MemoryStore, Metric, Scope
from alertlang.testing import FakeClock, Recorder
from alertlang.workers import WorkerConfig, run_workers
from benchmarks.prompts import cases, catalog
from examples.stock import inventory


@pytest.mark.parametrize("text,expected", list(cases()))
async def test_offline(text, expected):
    answer = await EnglishCompiler().compile(text, catalog())
    assert answer.model_dump(exclude_none=True, exclude={"question"}) == expected


async def test_split_and_limits():
    e = AlertEngine(store=MemoryStore(FakeClock()), compiler=EnglishCompiler())
    e.register(Metric("stock", "Count", "gauge", "items", inventory))
    s = Scope(tenant_id="x", actor_id="y")
    for i in range(4):
        d = await e.draft("stock below 10", scope=s)
        await e.confirm(
            scope=s, token=d.confirmation_token, destination_id="console", idempotency_key=str(i)
        )
    rec = Recorder()
    await run_workers(e, WorkerConfig(workers=2, eval_batch=1, role="evaluate"), once=True)
    assert not rec.events
    await run_workers(
        e, WorkerConfig(workers=2, delivery_batch=1, role="deliver"), send=rec, once=True
    )
    assert len(rec.events) == 2
    await run_workers(e, WorkerConfig(workers=1, concurrency=1), send=rec, once=True)
    assert len(rec.events) == 4


async def test_shutdown():
    e = AlertEngine()
    stop = asyncio.Event()
    task = asyncio.create_task(
        run_workers(e, WorkerConfig(role="evaluate", poll_seconds=120), stop=stop)
    )
    await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 1)


@pytest.mark.parametrize(
    "change",
    [
        {"workers": 0},
        {"role": "other"},
        {"eval_batch": 2000},
        {"timeout": 31},
        {"pool_size": 0},
        {"poll_seconds": 0},
    ],
)
def test_invalid_workers(change):
    with pytest.raises(ValueError):
        WorkerConfig(**change)
