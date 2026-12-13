# Operational notes and release evidence

## What has been measured

Local smoke test on Apple Silicon, Python 3.13, PostgreSQL 16.14 over a private Unix socket. One process, four async workers, eight pool connections, batches of 25. The test used 1,000 simultaneous rules across 50 tenants, a database-backed synthetic count provider with 5 ms additional latency and a no-op external sender. Seeding was excluded.

| Measurement | Observed |
| --- | --- |
| Checks completed | 1,000 in 1.185 s |
| Dispatch acknowledgments | 1,000 |
| Distinct provider batches | 555 |
| Pending deliveries / overdue rules at finish | 0 / 0 |
| p99 scheduled-to-completed lag, integer seconds | 1 s |

This single burst measures local scheduling, reads, state changes and dispatch bookkeeping. Real notification latency and sustained capacity are unmeasured. Provider calls vary with scheduling. Run your own workload.

```bash
# Supply ALERTLANG_BENCH_DSN for a new, dedicated local test database per run.
python -m benchmarks.load --database-reads --rules 1000 --tenants 50 --latency 0.005
python -m benchmarks.load --help
```

Use `--spread --duration 3600 --cadence 300 --rules 100000 --tenants 1000` for a sustained trial after sizing resources. Use `--hot` for skewed workloads and `--error-fraction 0.1` to inject timeouts for tenant zero. Track incoming workload, overdue count, queue age, memory and disk externally. A database processing 100,000 rules every five minutes can accumulate 28.8 million evaluation rows per day.

**Outstanding qualification** includes the 100,000-rule hour, sustained burst recovery, tenant fairness under skew, provider degradation, infrastructure failure drills, backup restore, real-model accuracy and a 24-hour soak. Target 99% completion within 30 seconds of due time, zero unexplained gaps and no growing backlog. Measure before relying on these targets. The initial release has no automatic retention, historical backfill, database row policies or global tenant quota manager. Build those controls in the host where needed.

## Deployment checklist

1. Use separate databases for testing and production. Back up the database. Run `python -m alertlang.migrate` once per upgrade using an owner role. The migration is transactional and serialized. Grant runtime roles only the required read and mutation rights on AlertLang tables. Keep the schema search path trusted.
2. Provide approved metric readers, authorization, sender and destination mapping. Restrict credentials and enforce data retention. Configure the application and workers with the same metric versions. Check transport verification, connection budgets and callback deadlines.
3. Deploy one worker against test rules. Compare previews with expected thresholds and verify event ID deduplication. Increase worker count gradually. A rolling upgrade requires compatible schema and rule versions.
4. Monitor due lag, outstanding deliveries, review events and database resources. Use `observe=callback` on the engine. The callback receives a bounded metric name and number. With the telemetry extra, pass `observe=alertlang.telemetry.prometheus(registry)` after importing the telemetry module. Register once per registry.
5. Use separate deployments for drafting and evaluation if desired. Only drafting needs model credentials. Alert on unexpected compiler calls in worker deployments.

## Recovery

- **Provider outage** — Reads retry transient connection errors once. Inspect unknown results before assuming a recovery. Workers skip missed slots after downtime and check the latest due slot. Short incidents can be missed between checks.
- **Worker loss** — Wait for lease expiry and restart a worker. The generation check rejects stale commits. Review discarded leases before increasing concurrency. If sending is slow, reduce batches or separate the delivery role.
- **Stalled notifications** — Inspect review events and the downstream receipt using the event ID. Fix credentials or permissions and replay that ID. A sender that cannot deduplicate can receive duplicates.
- **Account suspension** — Revoke access at the host and pause the affected rules. In-flight operations may still complete. Do not rely on prompt text to express permissions.
- **Growth** — Archive acknowledged outbox rows before their referenced evaluations. Retain receipts beyond all retry and replay windows. Preserve immutable rule revisions and audit records according to policy. Clean expired drafts only after the required idempotency window. Test cleanup on a copy first.
- **Rollback** — Stop workers and writes, take a snapshot, restore a compatible backup in isolation and verify rule counts, incident state, schema and receipts. Reconcile external sends before restarting. Pin the previous compatible distribution. This initial schema has no destructive down migration.
