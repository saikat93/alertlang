# Integrating AlertLang

## Choose a scope

Use `Scope(actor_id="owner")` for a personal or single-tenant application. Your callbacks receive `scope.tenant_id is None`. Use `Scope(tenant_id="shop", actor_id="owner")` for a named tenant. Both paths support the same workers, storage, confirmation and delivery APIs. The unnamed scope cannot see or modify rules under any named tenant, including a tenant called `default`. Empty tenant strings are invalid.

For a multi-tenant product reject missing tenant identities at your authentication boundary. Never interpret a missing tenant as permission to query all tenant data. Keep the actor ID stable across requests.

## Register metrics

Create a `Metric(name, description, kind, unit, read_many)`. Optional fields include `version`, `dimensions`, `windows`, `freshness` in seconds and `batch_size`. Use stable lowercase names and increment the version when semantics change. Keep old readers available until affected users approve new rules.

The provider receives a trusted `Scope` and a list of `Request` objects. Return a dictionary keyed by request ID. Each request contains a metric name, version, equality filters, and aware UTC timestamps. Use parameterized queries and tenant and actor filters on every lookup.

- Counts and sums use the half-open interval `[start, end)`. Only an authoritative empty count should return zero.
- A gauge has `start=None`. Return the latest measurement at or before `end`.
- Return a `Reading` with a `Decimal` value and an aware `as_of` timestamp indicating coverage. Historical readings should cover the requested endpoint. Missing keys, partial coverage, stale or future timestamps and failed requests produce an unknown result. The last incident state is preserved.
- The engine groups identical reads only within one claim and the same scope, metric version, filters and interval. The host handles queries and aggregations. Report missing data explicitly with `Reading(value=None, status="missing", as_of=r.end)`.

## Draft and confirm

Register one or more metrics and supply `EnglishCompiler`, `OpenAICompiler`, your own async `compile(text, metrics)` adapter or a hand-authored expression. The optional OpenAI-compatible adapter expects JSON mode and a model supporting the supplied chat parameters. It makes one bounded call during authoring. Keep credentials in your host and use `redact=...` to remove private input before transmission.

```python
from alertlang import Policy

draft = await engine.draft_json(
    {
        "schema_version": 1,
        "metric": "spend",
        "metric_version": 1,
        "unit": "USD",
        "filters": {},
        "window": {"kind": "today"},
        "comparison": {"kind": "percentage_change", "operator": "gt", "value": "20"},
    },
    scope=scope,
    policy=Policy(timezone="Asia/Kolkata", cadence=300, recovery=True, reminder=3600),
)
```

Register a `spend` sum in USD first. This example compares today's spend with yesterday up to the same local time. A positive baseline of 100 with current spend 120 does not exceed 20%. A current value of 121 does. A nonpositive baseline returns unknown.

- `rolling` requires 60–604800 seconds in whole minutes. Percentage comparisons use the immediately preceding window.
- `today` uses local midnight to the scheduled instant. `previous_day` uses the last complete local day. Calendar windows can have 23 or 25 hours. Use the earlier repeated wall time and move a missing time forward by the size of the clock gap.
- `instant` supports thresholds on gauges. Supported operators are `gt`, `gte`, `lt`, `lte`, `eq`. Use strings for decimal thresholds. Keep the base metric unit even for a signed percentage change.
- Compound expressions and arbitrary code are unsupported. For unclear or unsupported requests, display `draft.question`. Treat all generated text as untrusted. Have users check the metric, thresholds, time range and destination. Schema validation cannot guarantee correct interpretation.

The host supplies the authenticated actor and optional tenant on each request. Bind the confirmation request to the same session. Tokens expire after 15 minutes and are single use. A repeated confirmation with the same token, destination and idempotency key returns the saved result. Use a unique request ID for each new approval. Store a reference to an approved destination rather than credentials.

## Manage rules

```python
rules = await engine.list_rules(scope, limit=100)
history = await engine.history(scope, rule.id)
await engine.pause(scope, rule.id)
await engine.resume(scope, rule.id)
revision = await engine.draft("stock below 5", scope=scope, replaces=rule.id)
# Confirm the revised preview using a fresh idempotency key.
```

Use `engine.delete(scope, rule.id)` to retire a rule. Creation and revision use the same confirmation path. Rule lists are actor-specific, with an optional `after` cursor. History returns the current revision. Editing an active rule supersedes the old revision and starts fresh state. Pause and deletion cancel unsent events. Resume clears the incident and schedules a new check. In-flight deliveries can finish.

## Authorization

Durable stores require a synchronous `authorize(access) -> bool` callback. Use explicit decisions for `discover`, `draft`, `confirm`, `list`, `read`, `history`, `revise`, `paused`, `active` (resume), `deleted`, `evaluate`, `send`, `review` and `replay`. Inspect the supplied scope, metric, expression, destination and worker ID where applicable. Deny by default. Never derive scope from the prompt.

Run all workers with a trusted service identity authorized to process the shared database. An evaluation denial skips provider reads and records unknown. A delivery denial moves the item to review. Workers with disjoint permission sets should use separate databases. Do not expose the SQL store or arbitrary worker factories to end users.

## Deliver events

The async sender receives a typed `Event` including a stable `id`, scope, rule revision, incident, kind, slot, observation, optional baseline, comparison and destination reference. Persist the ID with the external effect or pass it as an idempotency key. An acknowledgment can be lost after an external send.

Return normally on success. Raise `RetryLater(seconds)` for throttling or `PermanentFailure` to stop retrying. Other exceptions retry with jitter up to six attempts. An event in review blocks subsequent events for that rule until resolved.

```python
items = await engine.review(scope, rule.id)
# After diagnosing the failure and verifying authorization:
await engine.replay(scope, rule.id, items[0]["event_id"])
```
