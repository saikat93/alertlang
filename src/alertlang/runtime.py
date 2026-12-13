"""Short transaction leases, batched reads and a transactional delivery queue."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal
from uuid import uuid4

from .evaluation import compare, intervals, usable
from .models import (
    Access,
    Authorize,
    Event,
    Metric,
    PermanentFailure,
    Reading,
    Request,
    RetryLater,
    Rule,
    Scope,
)
from .storage import Row, Store, Tx

logger = logging.getLogger("alertlang")
Group = tuple[Scope, str, int]


class Runtime:
    store: Store
    metrics: dict[tuple[str, int], Metric]
    authorize: Authorize
    observe: Callable[[str, float], None] | None
    capacity: asyncio.Semaphore
    providers: dict[tuple[str, int], asyncio.Semaphore]
    tenant_batch: int
    lease: int
    timeout: float

    def emit(self, key: str, value: float) -> None:
        if self.observe:
            try:
                self.observe(key, value)
            except Exception:
                logger.warning("telemetry_hook_failed")

    @staticmethod
    def bound(limit: int) -> int:
        if not 1 <= limit <= 1000:
            raise ValueError("Limit must be 1..1000")
        return limit

    def require(self, access: Access) -> None:
        if self.authorize(access) is not True:
            raise PermissionError("Operation denied")

    @staticmethod
    def access(rule: Rule, action: str, worker_id: str | None = None) -> Access:
        e = rule.plan.expression
        return Access(action, rule.scope, e.metric, rule.destination_id, e, worker_id)

    async def _claim(self, worker: str, limit: int, *, delivery: bool) -> list[Row]:
        """Rank candidate work by tenant, then lock only available rows."""
        table = "al_outbox" if delivery else "al_rules"
        key = "event_id" if delivery else "id"
        predicate = (
            """r.status='pending' AND NOT EXISTS
            (SELECT 1 FROM al_outbox o WHERE o.tenant=r.tenant AND o.id=r.id
            AND o.slot<r.slot AND o.status IN ('pending','review'))"""
            if delivery
            else "r.status='active'"
        )
        async with self.store.tx() as tx:
            now = await tx.now()
            sql = (
                f"""WITH candidates AS (
                SELECT r.tenant,r.{key},r.due FROM {table} r
                WHERE {predicate} AND r.due<=? AND r.expiry<=? ORDER BY r.due,r.tenant,r.{key} LIMIT ?
            ), ranked AS (
                SELECT *,row_number() OVER (PARTITION BY tenant ORDER BY due,{key}) AS pos FROM candidates
            )
            SELECT r.*,v.body AS rule_body FROM {table} r JOIN ranked c ON r.tenant=c.tenant AND r.{key}=c.{key}
            JOIN al_revisions v ON v.tenant=r.tenant AND v.id=r.id AND v.revision=r.revision
            WHERE c.pos<=? AND r.expiry<=? AND r.due<=? AND {predicate}
            ORDER BY c.pos,r.due,r.tenant,r.{key} LIMIT ?"""
                + tx.skip
            )
            rows = await tx.query(sql, now, now, limit * 8, self.tenant_batch, now, now, limit)
            for row in rows:
                row["generation"] += 1
                if delivery:
                    await tx.query(
                        "UPDATE al_outbox SET generation=?,expiry=? WHERE tenant=? AND event_id=?",
                        row["generation"],
                        now + self.lease,
                        row["tenant"],
                        row["event_id"],
                    )
                else:
                    row["skipped"] = (now - row["due"]) // row["cadence"]
                    row["slot"] = row["due"] + row["skipped"] * row["cadence"]
                    await tx.query(
                        "UPDATE al_rules SET owner=?,generation=?,expiry=? WHERE tenant=? AND id=?",
                        worker,
                        row["generation"],
                        now + self.lease,
                        row["tenant"],
                        row["id"],
                    )
            return rows

    async def _fetch(
        self, group: Group, requests: list[Request], values: dict[str, Decimal | None]
    ) -> None:
        scope, name, version = group
        metric = self.metrics[name, version]
        async with self.providers[name, version], self.capacity:
            for attempt in range(2):
                try:
                    self.emit("provider_batch", len(requests))
                    start = time.monotonic()
                    readings = await asyncio.wait_for(
                        metric.read_many(scope, requests), self.timeout
                    )
                    self.emit("read_seconds", time.monotonic() - start)
                    for req in requests:
                        item = readings.get(req.id)
                        values[req.id] = usable(
                            metric, req, item if isinstance(item, Reading) else None
                        )
                    return
                except (TimeoutError, ConnectionError):
                    if not attempt:
                        await asyncio.sleep(random.uniform(0.02, 0.12))
                except Exception:
                    break
            self.emit("provider_failure", 1)

    async def evaluate_due(self, *, worker_id: str, limit: int = 200) -> int:
        if not worker_id:
            raise ValueError("Worker ID required")
        rows = await self._claim(worker_id, self.bound(limit), delivery=False)
        batches: dict[Group, dict[tuple[object, ...], Request]] = defaultdict(dict)
        values: dict[str, Decimal | None] = {}
        for row in rows:
            rule = Rule.model_validate_json(row["rule_body"])
            row["rule"] = rule
            e = rule.plan.expression
            ids: list[str] = []
            row["ids"] = ids
            if self.authorize(self.access(rule, "evaluate", worker_id)) is not True:
                self.emit("denied", 1)
                continue
            metric = self.metrics.get((e.metric, e.metric_version))
            if not metric or e.unit != metric.unit or not set(e.filters) <= set(metric.dimensions):
                self.emit("metric_unavailable", 1)
                continue
            group = (rule.scope, e.metric, e.metric_version)
            for start, end in intervals(rule.plan, row["slot"]):
                key = (start, end, tuple(sorted(e.filters.items())))
                if key not in batches[group]:
                    batches[group][key] = Request(
                        id=uuid4().hex,
                        metric=e.metric,
                        version=e.metric_version,
                        filters=e.filters,
                        start=start,
                        end=end,
                    )
                ids.append(batches[group][key].id)
        jobs = []
        for group, items in batches.items():
            requests = list(items.values())
            size = self.metrics[group[1], group[2]].batch_size
            for offset in range(0, len(requests), size):
                jobs.append(self._fetch(group, requests[offset : offset + size], values))
        # Leave time for state commits even when providers stall behind a semaphore.
        try:
            async with asyncio.timeout(self.lease * 0.75):
                await asyncio.gather(*jobs)
        except TimeoutError:
            self.emit("read_deadline", 1)
        completed = 0
        for row in rows:
            observed = [values.get(i) for i in row["ids"]] + [None, None]
            if await self._commit(row, worker_id, observed[0], observed[1]):
                completed += 1
        return completed

    async def _commit(
        self, row: Row, worker: str, value: Decimal | None, baseline: Decimal | None
    ) -> bool:
        rule: Rule = row["rule"]
        slot = row["slot"]
        key = (row["tenant"], rule.id, rule.revision)
        p = rule.plan.policy
        result = compare(rule.plan.expression.comparison, value, baseline)
        outcome = "unknown" if result is None else "true" if result else "false"
        async with self.store.tx() as tx:
            locked = await tx.query(
                """SELECT expiry FROM al_rules WHERE tenant=? AND id=? AND revision=?
                AND status='active' AND owner=? AND generation=? AND due=?"""
                + tx.lock,
                *key,
                worker,
                row["generation"],
                row["due"],
            )
            now = await tx.now()
            if not locked or locked[0]["expiry"] <= now:
                self.emit("discarded_lease", 1)
                return False
            inserted = await tx.query(
                """INSERT INTO al_evaluations VALUES(?,?,?,?,?,?,?,?,?)
                ON CONFLICT DO NOTHING RETURNING slot""",
                *key,
                slot,
                outcome,
                str(value) if value is not None else None,
                str(baseline) if baseline is not None else None,
                row["skipped"],
                now,
            )
            if inserted:
                await self._transition(tx, rule, slot, result, value, baseline, now)
            await tx.query(
                "UPDATE al_rules SET due=?,expiry=0,owner=NULL WHERE tenant=? AND id=? AND revision=?",
                slot + p.cadence,
                *key,
            )
        self.emit("lag_seconds", now - slot)
        self.emit("skipped", row["skipped"])
        self.emit("evaluation_" + outcome, 1)
        return bool(inserted)

    async def _transition(
        self,
        tx: Tx,
        rule: Rule,
        slot: int,
        result: bool | None,
        value: Decimal | None,
        baseline: Decimal | None,
        now: int,
    ) -> None:
        key = (rule.scope.storage_tenant, rule.id, rule.revision)
        state = (
            await tx.query("SELECT * FROM al_state WHERE tenant=? AND id=? AND revision=?", *key)
        )[0]
        incident, last = state["incident"], state["last_notice"]
        policy = rule.plan.policy
        kind: Literal["opening", "recovery", "reminder"] | None = None
        if result is True:
            if not incident:
                incident = uuid4().hex
                kind = "opening"
            elif policy.reminder and slot - last >= policy.reminder:
                kind = "reminder"
        elif result is False and incident and policy.recovery:
            kind = "recovery"
        if kind:
            e = rule.plan.expression
            event = Event(
                id=uuid4().hex,
                scope=rule.scope,
                rule_id=rule.id,
                revision=rule.revision,
                incident_id=incident,
                kind=kind,
                destination_id=rule.destination_id,
                slot=datetime.fromtimestamp(slot, UTC),
                metric=e.metric,
                value=str(value),
                unit=e.unit,
                baseline=str(baseline) if baseline is not None else None,
                comparison=e.comparison,
            )
            await tx.query(
                """INSERT INTO al_outbox(tenant,id,revision,slot,event_id,body,status,due)
                VALUES(?,?,?,?,?,?,'pending',?)""",
                *key,
                slot,
                event.id,
                event.model_dump_json(),
                now,
            )
            last = slot
        if result is False:
            incident, last = None, None
        await tx.query(
            "UPDATE al_state SET slot=?,incident=?,last_notice=? WHERE tenant=? AND id=? AND revision=?",
            slot,
            incident,
            last,
            *key,
        )

    async def dispatch_pending(
        self,
        *,
        send: Callable[[Event], Awaitable[None]],
        limit: int = 100,
        worker_id: str = "delivery",
    ) -> int:
        rows = await self._claim(worker_id, self.bound(limit), delivery=True)
        return sum(await asyncio.gather(*(self._deliver(row, send, worker_id) for row in rows)))

    async def _deliver(
        self, row: Row, send: Callable[[Event], Awaitable[None]], worker: str
    ) -> int:
        event = Event.model_validate_json(row["body"])
        rule = Rule.model_validate_json(row["rule_body"])
        key = (row["tenant"], row["event_id"], row["generation"])
        async with self.capacity:
            async with self.store.tx() as tx:
                if not await tx.query(
                    """SELECT 1 FROM al_outbox WHERE tenant=? AND event_id=? AND generation=?
                       AND status='pending' AND expiry>?""",
                    *key,
                    await tx.now(),
                ):
                    return 0
            status = "sent"
            attempt = row["attempts"] + 1
            delay = 0
            if self.authorize(self.access(rule, "send", worker)) is not True:
                status = "review"
            else:
                try:
                    await asyncio.wait_for(send(event), self.timeout)
                except PermanentFailure:
                    status = "review"
                except Exception as exc:
                    status = "review" if attempt >= 6 else "pending"
                    delay = random.randint(1, min(3600, 2**attempt))
                    if isinstance(exc, RetryLater):
                        delay = max(delay, exc.seconds)
            async with self.store.tx() as tx:
                now = await tx.now()
                changed = await tx.query(
                    """UPDATE al_outbox SET status=?,attempts=?,due=?,expiry=0
                    WHERE tenant=? AND event_id=? AND generation=? AND status='pending' AND expiry>? RETURNING event_id""",
                    status,
                    attempt,
                    now + delay,
                    *key,
                    now,
                )
            self.emit("delivery_" + status, 1)
            self.emit("delivery_lag_seconds", now - row["slot"])
            return int(bool(changed) and status == "sent")
