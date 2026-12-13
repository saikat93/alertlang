"""Application-facing authoring and rule management API."""

from __future__ import annotations

import asyncio
import hashlib
import secrets
from collections.abc import Callable
from uuid import uuid4

from pydantic import TypeAdapter

from .evaluation import preview
from .models import (
    Access,
    Authorize,
    Compiler,
    Draft,
    Expression,
    Identifier,
    Metric,
    Name,
    Plan,
    Policy,
    Proposal,
    Rule,
    Scope,
)
from .runtime import Runtime
from .storage import MemoryStore, PostgresStore, Row, Store, Tx


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def identifier(value: str) -> str:
    return TypeAdapter(Identifier).validate_python(value, strict=True)


async def audit(tx: Tx, rule: Rule, operation: str) -> None:
    await tx.query(
        "INSERT INTO al_audit VALUES(?,?,?,?,?,?)",
        rule.scope.storage_tenant,
        rule.scope.actor_id,
        rule.id,
        rule.revision,
        operation,
        await tx.now(),
    )


async def current(tx: Tx, scope: Scope, rid: str, lock: bool = False) -> Rule:
    rows = await tx.query(
        """SELECT v.body,r.status FROM al_rules r JOIN al_revisions v USING(tenant,id,revision)
        WHERE r.tenant=? AND r.actor=? AND r.id=?"""
        + (tx.lock if lock else ""),
        scope.storage_tenant,
        scope.actor_id,
        rid,
    )
    if not rows or rows[0]["status"] == "deleted":
        raise LookupError("No such rule")
    return Rule.model_validate_json(rows[0]["body"]).model_copy(
        update={"status": rows[0]["status"]}
    )


class AlertEngine(Runtime):
    def __init__(
        self,
        *,
        store: Store | None = None,
        compiler: Compiler | None = None,
        authorize: Authorize | None = None,
        production: bool = False,
        redact: Callable[[str], str] = lambda text: text,
        observe: Callable[[str, float], None] | None = None,
        concurrency: int = 8,
        tenant_batch: int = 50,
        lease_seconds: int = 90,
        timeout: float = 5.0,
        spread: bool | None = None,
    ):
        store = store if store is not None else MemoryStore()
        if store.durable and authorize is None:
            raise ValueError("Durable stores require an authorization callback")
        if production and (not store.durable or isinstance(store, PostgresStore) and store.local):
            raise ValueError("Production requires durable storage with verified transport")
        if (
            not 1 <= concurrency <= 128
            or not 1 <= tenant_batch <= 1000
            or not 0 < timeout < lease_seconds / 3
        ):
            raise ValueError("Invalid worker bounds")
        self.store = store
        self.authorize = authorize if authorize is not None else lambda access: True
        self.compiler = compiler
        self.redact = redact
        self.metrics = {}
        self.observe = observe
        self.capacity = asyncio.Semaphore(concurrency)
        self.providers = {}
        self.provider_concurrency = 2
        self.tenant_batch = tenant_batch
        self.lease = lease_seconds
        self.timeout = timeout
        self.spread = store.durable if spread is None else spread

    def register(self, metric: Metric) -> None:
        key = (metric.name, metric.version)
        for name in (metric.name, *metric.dimensions):
            TypeAdapter(Name).validate_python(name)
        if (
            key in self.metrics
            or metric.version < 1
            or not metric.unit
            or len(metric.unit) > 40
            or metric.freshness < 0
            or not 1 <= metric.batch_size <= 1000
        ):
            raise ValueError("Invalid or duplicate metric")
        if metric.kind not in ("count", "sum", "gauge") or not callable(metric.read_many):
            raise ValueError("Invalid metric provider")
        self.metrics[key] = metric
        self.providers[key] = asyncio.Semaphore(self.provider_concurrency)

    def validate(self, e: Expression) -> None:
        metric = self.metrics.get((e.metric, e.metric_version))
        if metric is None or e.unit != metric.unit or not set(e.filters) <= set(metric.dimensions):
            raise ValueError("Unknown metric, version, unit or dimension")
        if (metric.kind == "gauge") != (e.window.kind == "instant") or (
            metric.windows and e.window.kind not in metric.windows
        ):
            raise ValueError("Unsupported metric window")

    async def draft(
        self,
        text: str,
        *,
        scope: Scope,
        timezone: str = "UTC",
        cadence: int = 60,
        recovery: bool = False,
        reminder: int | None = None,
        replaces: str | None = None,
    ) -> Draft:
        if not self.compiler:
            raise ValueError("Provide a compiler or use draft_json")
        allowed = [
            m.catalog()
            for m in self.metrics.values()
            if self.authorize(Access("discover", scope, m.name)) is True
        ]
        if not allowed:
            raise PermissionError("No authorized metrics")
        text = self.redact(text)
        if not 1 <= len(text.strip()) <= 4000:
            raise ValueError("Instruction length must be between 1 and 4000")
        self.emit("compiler_calls", 1)
        result = await asyncio.wait_for(self.compiler.compile(text, allowed), 20)
        proposal = Proposal.model_validate_json(result.model_dump_json())
        if not proposal.expression:
            return Draft(status=proposal.status, question=proposal.question)
        return await self.draft_json(
            proposal.expression,
            scope=scope,
            policy=Policy(timezone=timezone, cadence=cadence, recovery=recovery, reminder=reminder),
            replaces=replaces,
        )

    async def draft_json(
        self,
        expression: Expression | dict[str, object],
        *,
        scope: Scope,
        policy: Policy = Policy(),
        replaces: str | None = None,
    ) -> Draft:
        e = (
            Expression.model_validate_json(expression.model_dump_json())
            if isinstance(expression, Expression)
            else Expression.model_validate(expression)
        )
        self.validate(e)
        self.require(Access("discover", scope, e.metric))
        self.require(Access("draft", scope, e.metric, expression=e))
        nonce = secrets.token_urlsafe(32)
        async with self.store.tx() as tx:
            base = 0
            if replaces:
                previous = await current(tx, scope, replaces)
                self.require(self.access(previous, "revise"))
                base = previous.revision
            plan = Plan(expression=e, policy=policy, replaces=replaces, base_revision=base)
            body = plan.model_dump_json()
            token = nonce + "." + digest(body)
            await tx.query(
                "INSERT INTO al_drafts(tenant,actor,token,digest,plan,expires) VALUES(?,?,?,?,?,?)",
                scope.storage_tenant,
                scope.actor_id,
                digest(token),
                digest(body),
                body,
                await tx.now() + 900,
            )
        self.emit("drafts", 1)
        return Draft(status="draft", preview=preview(plan), confirmation_token=token)

    async def confirm(
        self, *, token: str, scope: Scope, destination_id: str, idempotency_key: str
    ) -> Rule:
        tenant, actor = scope.storage_tenant, scope.actor_id
        identifier(destination_id)
        identifier(idempotency_key)
        async with self.store.tx() as tx:
            rows = await tx.query(
                "SELECT * FROM al_drafts WHERE tenant=? AND actor=? AND token=?" + tx.lock,
                tenant,
                actor,
                digest(token),
            )
            if not rows:
                raise PermissionError("Invalid confirmation")
            d = rows[0]
            if d["result"]:
                original = Rule.model_validate_json(d["result"])
                if d["request_key"] != idempotency_key or original.destination_id != destination_id:
                    raise ValueError("Token already used")
                self.require(self.access(original, "confirm"))
                return original
            now = await tx.now()
            if (
                d["expires"] <= now
                or digest(d["plan"]) != d["digest"]
                or not token.endswith("." + d["digest"])
            ):
                raise ValueError("Expired or changed draft")
            if await tx.query(
                "SELECT token FROM al_drafts WHERE tenant=? AND actor=? AND request_key=?",
                tenant,
                actor,
                idempotency_key,
            ):
                raise ValueError("Request ID already used")
            plan = Plan.model_validate_json(d["plan"])
            self.validate(plan.expression)
            self.require(Access("discover", scope, plan.expression.metric))
            rid = plan.replaces or uuid4().hex
            rule = Rule(
                id=rid,
                scope=scope,
                revision=plan.base_revision + 1,
                plan=plan,
                destination_id=destination_id,
            )
            self.require(self.access(rule, "confirm"))
            cadence = plan.policy.cadence
            due = now + (int(digest(rid)[:8], 16) % cadence if self.spread else 0)
            if plan.replaces:
                old = await current(tx, scope, rid, True)
                self.require(self.access(old, "revise"))
                if old.revision != plan.base_revision or old.status != "active":
                    raise ValueError("Rule changed. Preview again")
                await tx.query(
                    "UPDATE al_rules SET revision=?,due=?,cadence=?,generation=generation+1,expiry=0,owner=NULL WHERE tenant=? AND id=?",
                    rule.revision,
                    due,
                    cadence,
                    tenant,
                    rid,
                )
                await self.cancel(tx, rule)
            else:
                await tx.query(
                    "INSERT INTO al_rules(tenant,actor,id,revision,status,due,cadence) VALUES(?,?,?,1,'active',?,?)",
                    tenant,
                    actor,
                    rid,
                    due,
                    cadence,
                )
            body = rule.model_dump_json()
            await tx.query(
                "INSERT INTO al_revisions VALUES(?,?,?,?)", tenant, rid, rule.revision, body
            )
            await tx.query(
                "INSERT INTO al_state(tenant,id,revision) VALUES(?,?,?)", tenant, rid, rule.revision
            )
            await tx.query(
                "UPDATE al_drafts SET request_key=?,result=? WHERE tenant=? AND actor=? AND token=?",
                idempotency_key,
                body,
                tenant,
                actor,
                digest(token),
            )
            await audit(tx, rule, "revise" if plan.replaces else "create")
            return rule

    @staticmethod
    async def cancel(tx: Tx, rule: Rule) -> None:
        await tx.query(
            "UPDATE al_outbox SET status='cancelled',generation=generation+1 WHERE tenant=? AND id=? AND status IN ('pending','review')",
            rule.scope.storage_tenant,
            rule.id,
        )

    async def list_rules(self, scope: Scope, *, after: str = "", limit: int = 100) -> list[Rule]:
        self.require(Access("list", scope))
        async with self.store.tx() as tx:
            rows = await tx.query(
                """SELECT v.body,r.status FROM al_rules r JOIN al_revisions v USING(tenant,id,revision)
                WHERE r.tenant=? AND r.actor=? AND r.status!='deleted' AND r.id>? ORDER BY r.id LIMIT ?""",
                scope.storage_tenant,
                scope.actor_id,
                after,
                self.bound(limit),
            )
            rules = [
                Rule.model_validate_json(r["body"]).model_copy(update={"status": r["status"]})
                for r in rows
            ]
            return [r for r in rules if self.authorize(self.access(r, "read")) is True]

    async def _change(self, scope: Scope, rid: str, status: str) -> None:
        async with self.store.tx() as tx:
            rule = await current(tx, scope, rid, True)
            self.require(self.access(rule, status))
            if rule.status == status:
                return
            await tx.query(
                "UPDATE al_rules SET status=?,expiry=0,owner=NULL,generation=generation+1,due=? WHERE tenant=? AND id=?",
                status,
                await tx.now(),
                scope.storage_tenant,
                rid,
            )
            if status != "active":
                await self.cancel(tx, rule)
            else:
                await tx.query(
                    "UPDATE al_state SET incident=NULL,last_notice=NULL WHERE tenant=? AND id=? AND revision=?",
                    scope.storage_tenant,
                    rid,
                    rule.revision,
                )
            await audit(tx, rule, status)

    async def pause(self, scope: Scope, rule_id: str) -> None:
        await self._change(scope, rule_id, "paused")

    async def resume(self, scope: Scope, rule_id: str) -> None:
        await self._change(scope, rule_id, "active")

    async def delete(self, scope: Scope, rule_id: str) -> None:
        await self._change(scope, rule_id, "deleted")

    async def history(self, scope: Scope, rule_id: str, *, limit: int = 100) -> list[Row]:
        async with self.store.tx() as tx:
            rule = await current(tx, scope, rule_id)
            self.require(self.access(rule, "history"))
            return await tx.query(
                "SELECT id,revision,slot,outcome,observed,baseline,skipped,completed FROM al_evaluations WHERE tenant=? AND id=? AND revision=? ORDER BY slot DESC LIMIT ?",
                scope.storage_tenant,
                rule_id,
                rule.revision,
                self.bound(limit),
            )

    async def review(self, scope: Scope, rule_id: str) -> list[Row]:
        async with self.store.tx() as tx:
            rule = await current(tx, scope, rule_id)
            self.require(self.access(rule, "review"))
            return await tx.query(
                "SELECT event_id,attempts,slot FROM al_outbox WHERE tenant=? AND id=? AND status='review' ORDER BY slot LIMIT 100",
                scope.storage_tenant,
                rule_id,
            )

    async def replay(self, scope: Scope, rule_id: str, event_id: str) -> None:
        async with self.store.tx() as tx:
            rule = await current(tx, scope, rule_id, True)
            self.require(self.access(rule, "replay"))
            if rule.status != "active" or not await tx.query(
                """UPDATE al_outbox SET status='pending',due=?,expiry=0,attempts=0,generation=generation+1
                WHERE tenant=? AND id=? AND revision=? AND event_id=? AND status='review' RETURNING event_id""",
                await tx.now(),
                scope.storage_tenant,
                rule_id,
                rule.revision,
                event_id,
            ):
                raise LookupError("No replayable event")
            await audit(tx, rule, "replay")
