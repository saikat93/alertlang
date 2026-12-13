import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from importlib.resources import files
from uuid import uuid4

import pytest
from hypothesis import given
from hypothesis import strategies as st

from alertlang import (
    AlertEngine,
    Comparison,
    Expression,
    FixtureCompiler,
    MemoryStore,
    Metric,
    OpenAICompiler,
    PermanentFailure,
    Policy,
    PostgresStore,
    Proposal,
    Reading,
    RetryLater,
    Scope,
)
from alertlang.demo import EXAMPLE, PROMPT
from alertlang.evaluation import compare, intervals
from alertlang.models import Plan
from alertlang.testing import FakeClock, Recorder

A = Scope(tenant_id="one", actor_id="sam")
B = Scope(tenant_id="two", actor_id="sam")


class Source:
    def __init__(self):
        self.value = 21
        self.age = 0
        self.calls = []
        self.complete = True

    async def read(self, scope, requests):
        self.calls.append((scope, len(requests)))
        if isinstance(self.value, Exception):
            raise self.value
        return {
            r.id: Reading(
                value=Decimal(self.value),
                as_of=r.end - timedelta(seconds=self.age),
                complete=self.complete,
            )
            for r in requests
        }


def setup(**opts):
    clock = FakeClock()
    source = Source()
    engine = AlertEngine(store=MemoryStore(clock), **opts)
    engine.register(Metric("failed_orders", "Order failures", "count", "orders", source.read))
    return engine, source, clock


async def create(engine, scope=A, **kwargs):
    d = await engine.draft_json(EXAMPLE, scope=scope, **kwargs)
    return await engine.confirm(
        token=d.confirmation_token,
        scope=scope,
        destination_id="console",
        idempotency_key=uuid4().hex,
    )


async def test_incidents():
    e, s, c = setup()
    rule = await create(e)
    send = Recorder()
    for n in [20, 21, 25, 18, 22]:
        s.value = n
        assert await e.evaluate_due(worker_id="w") == 1
        assert await e.evaluate_due(worker_id="w") == 0
        await e.dispatch_pending(send=send)
        c.advance()
    assert [m.value for m in send.events] == ["21", "22"]
    assert len(await e.history(A, rule.id)) == 5


async def test_batch_and_scopes():
    e, s, c = setup()
    for scope in [A, A, B]:
        await create(e, scope)
    assert await e.evaluate_due(worker_id="x") == 3
    assert sorted((a.tenant_id, n) for a, n in s.calls) == [("one", 1), ("two", 1)]
    c.advance(180)
    await e.evaluate_due(worker_id="x")
    rows = await e.history(A, (await e.list_rules(A))[0].id)
    assert rows[0]["skipped"] == 2


async def test_unknown_and_reminder():
    e, s, c = setup()
    r = await create(e, policy=Policy(reminder=120, recovery=True))
    send = Recorder()
    for value, age, complete in [
        (21, 0, True),
        (0, 301, True),
        (0, 0, False),
        (TimeoutError(), 0, True),
        (31, 0, True),
        (0, 0, True),
    ]:
        s.value, s.age, s.complete = value, age, complete
        await e.evaluate_due(worker_id="w")
        await e.dispatch_pending(send=send)
        c.advance()
    assert [x.kind for x in send.events] == ["opening", "reminder", "recovery"]
    assert len({x.incident_id for x in send.events}) == 1
    assert [x["outcome"] for x in await e.history(A, r.id)].count("unknown") == 3


@pytest.mark.parametrize(
    "operator,expected", [("gt", False), ("gte", True), ("eq", True), ("lt", False), ("lte", True)]
)
def test_threshold(operator, expected):
    assert (
        compare(Comparison(kind="threshold", operator=operator, value="0.1"), Decimal("0.10"))
        is expected
    )


@given(st.integers(0, 100000), st.integers(-5, 100000))
def test_percent(n, b):
    comp = Comparison(kind="percentage_change", operator="gt", value="20")
    assert compare(comp, Decimal(n), Decimal(b)) == (None if b <= 0 else 100 * (n - b) > 20 * b)


@pytest.mark.parametrize(
    "date,hours", [((2024, 3, 11), 23), ((2024, 11, 4), 25), ((2024, 3, 1), 24)]
)
def test_calendar(date, hours):
    data = EXAMPLE.model_dump()
    data["window"] = {"kind": "previous_day"}
    data["comparison"]["kind"] = "percentage_change"
    plan = Plan(
        expression=Expression.model_validate(data), policy=Policy(timezone="America/New_York")
    )
    (start, end), (_, prior) = intervals(plan, int(datetime(*date, 12, tzinfo=UTC).timestamp()))
    assert end - start == timedelta(hours=hours)
    assert start == prior


def test_schema_and_intervals():
    assert (
        json.loads(files("alertlang").joinpath("expression.schema.json").read_text())
        == Expression.model_json_schema()
    )
    [(a, b)] = intervals(Plan(expression=EXAMPLE, policy=Policy()), 600)
    assert (a.timestamp(), b.timestamp()) == (0, 600)
    with pytest.raises(ValueError):
        Reading(value=Decimal("NaN"), as_of=b)
    with pytest.raises(ValueError):
        AlertEngine(production=True)


async def test_confirmation():
    allowed = {"discover", "draft", "confirm"}
    e, s, c = setup(authorize=lambda access: access.action in allowed)
    draft = await e.draft_json(EXAMPLE, scope=A)
    args = dict(token=draft.confirmation_token, idempotency_key="req1", destination_id="ok")
    with pytest.raises(PermissionError):
        await e.confirm(scope=B, **args)
    allowed.remove("confirm")
    with pytest.raises(PermissionError):
        await e.confirm(scope=A, **args)
    allowed.add("confirm")
    rule = await e.confirm(scope=A, **args)
    assert await e.confirm(scope=A, **args) == rule
    with pytest.raises(ValueError):
        await e.confirm(scope=A, **{**args, "idempotency_key": "req2"})
    await e.evaluate_due(worker_id="w")
    assert not s.calls


async def test_bad_drafts():
    e, s, c = setup()
    for change in [
        dict(unit="USD"),
        dict(metric_version=2),
        dict(filters={"other": "x"}),
        dict(sql="x"),
        dict(window={"kind": "rolling", "seconds": -1}),
    ]:
        with pytest.raises(ValueError):
            await e.draft_json({**EXAMPLE.model_dump(), **change}, scope=A)
    for tamper in [True, False]:
        draft = await e.draft_json(EXAMPLE, scope=A)
        if tamper:
            async with e.store.tx() as tx:
                await tx.query("UPDATE al_drafts SET plan='{}'")
        else:
            c.advance(901)
        with pytest.raises(ValueError):
            await e.confirm(
                token=draft.confirmation_token, scope=A, destination_id="d", idempotency_key="k"
            )


async def test_lifecycle_and_fencing():
    e, s, c = setup()
    r = await create(e)
    old = (await e._claim("w", 1, delivery=False))[0]
    old["rule"] = r
    assert not await e.list_rules(B)
    with pytest.raises(LookupError):
        await e.pause(B, r.id)
    await e.pause(A, r.id)
    assert not await e._commit(old, "w", Decimal(23), None)
    assert await e.evaluate_due(worker_id="w") == 0
    await e.resume(A, r.id)
    await e.evaluate_due(worker_id="w")
    revised = await create(e, replaces=r.id)
    assert revised.revision == 2
    assert await e.dispatch_pending(send=Recorder()) == 0
    await e.delete(A, r.id)
    assert not await e.list_rules(A)


async def test_worker_crash():
    e, s, c = setup()
    r = await create(e)
    stale = (await e._claim("old", 1, delivery=False))[0]
    stale["rule"] = r
    c.advance(91)
    assert await e.evaluate_due(worker_id="new") == 1
    assert not await e._commit(stale, "old", Decimal(23), None)
    observed = []

    async def crash(event):
        observed.append(event.id)
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await e.dispatch_pending(send=crash)
    c.advance(91)
    send = Recorder()
    await e.dispatch_pending(send=send)
    assert observed == [send.events[0].id]


async def test_retry_review_and_replay():
    e, s, c = setup()
    r = await create(e)
    await e.evaluate_due(worker_id="w")

    async def retry(event):
        raise RetryLater(10)

    async def fail(event):
        raise PermanentFailure()

    assert not await e.dispatch_pending(send=retry)
    assert not await e.dispatch_pending(send=Recorder())
    c.advance(10)
    await e.dispatch_pending(send=fail)
    [item] = await e.review(A, r.id)
    await e.replay(A, r.id, item["event_id"])
    send = Recorder()
    assert await e.dispatch_pending(send=send) == 1
    assert send.events[0].id == item["event_id"]


async def test_real_adapter_with_mock_http(monkeypatch):
    import httpx

    async def post(self, url, headers, json):
        assert "private" not in str(json)
        assert "failed_orders" in str(json)
        result = Proposal(status="draft", expression=EXAMPLE)
        return httpx.Response(
            200,
            request=httpx.Request("POST", url),
            json={"choices": [{"message": {"content": result.model_dump_json()}}]},
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    e, s, c = setup(
        compiler=OpenAICompiler(api_key="fake", model="fake"),
        redact=lambda x: x.replace("private", ""),
    )
    d = await e.draft(PROMPT + "private", scope=A)
    assert "20 orders" in d.preview


async def test_clarification():
    e, s, c = setup(
        compiler=FixtureCompiler({"high": Proposal(status="clarification", question="How high?")})
    )
    assert (await e.draft("high", scope=A)).needs_clarification
    assert (await e.draft("unknown", scope=A)).status == "unsupported"
    assert not await e.list_rules(A)


@pytest.mark.skipif(
    not os.getenv("ALERTLANG_TEST_DSN"), reason="needs a disposable PostgreSQL database"
)
async def test_postgres_competing_workers():
    store = PostgresStore(os.environ["ALERTLANG_TEST_DSN"], local=True)
    await store.open()
    try:
        await store.migrate()
        await store.migrate()
        s = Source()
        engines = [
            AlertEngine(store=store, authorize=lambda a: True, spread=False) for _ in range(8)
        ]
        for e in engines:
            e.register(Metric("failed_orders", "Failed", "count", "orders", s.read))
        scope = Scope(tenant_id=uuid4().hex, actor_id="alice")
        rules = [await create(engines[0], scope) for i in range(32)]

        async def compete(i, e):
            return await e.evaluate_due(worker_id=str(i), limit=5)

        for _ in range(8):
            await asyncio.gather(*(compete(i, e) for i, e in enumerate(engines)))
        sender = Recorder()
        for _ in range(3):
            await asyncio.gather(*(e.dispatch_pending(send=sender) for e in engines))
        assert sorted(x.rule_id for x in sender.events if x.scope == scope) == sorted(
            r.id for r in rules
        )
        for r in rules:
            assert len(await engines[0].history(scope, r.id)) == 1
            await engines[0].delete(scope, r.id)
    finally:
        await store.close()


@pytest.mark.parametrize("postgres", [False, True])
async def test_optional_tenant(postgres):
    if postgres and not os.getenv("ALERTLANG_TEST_DSN"):
        pytest.skip("needs a disposable PostgreSQL database")
    if postgres:
        store = PostgresStore(os.environ["ALERTLANG_TEST_DSN"], local=True)
        await store.open()
        await store.migrate()
    else:
        store = MemoryStore(FakeClock())
    try:
        actor = uuid4().hex
        simple = Scope(actor_id=actor)
        explicit = Scope(actor_id=actor, tenant_id="default")
        assert simple.tenant_id is None
        with pytest.raises(ValueError):
            Scope(actor_id=actor, tenant_id="")
        source = Source()
        engine = AlertEngine(store=store, authorize=lambda access: True, spread=False)
        engine.register(Metric("failed_orders", "Failures", "count", "orders", source.read))
        draft = await engine.draft_json(EXAMPLE, scope=simple)
        with pytest.raises(PermissionError):
            await engine.confirm(
                token=draft.confirmation_token,
                scope=explicit,
                destination_id="console",
                idempotency_key="same",
            )
        first = await engine.confirm(
            token=draft.confirmation_token,
            scope=simple,
            destination_id="console",
            idempotency_key="same",
        )
        second = await create(engine, explicit)
        assert await engine.list_rules(simple) == [first]
        assert await engine.list_rules(explicit) == [second]
        with pytest.raises(LookupError):
            await engine.pause(simple, second.id)
        await engine.evaluate_due(worker_id="isolated")
        send = Recorder()
        await engine.dispatch_pending(send=send)
        assert {event.scope for event in send.events if event.scope.actor_id == actor} == {
            simple,
            explicit,
        }
        assert {scope for scope, n in source.calls if scope.actor_id == actor} == {simple, explicit}
        assert len(await engine.history(simple, first.id)) == 1
        await engine.delete(simple, first.id)
        await engine.delete(explicit, second.id)
    finally:
        if postgres:
            await store.close()
        else:
            store.close()
