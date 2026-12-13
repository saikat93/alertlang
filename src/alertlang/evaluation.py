"""Pure UTC interval and comparison functions."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from operator import eq, ge, gt, le, lt
from zoneinfo import ZoneInfo

from .models import Comparison, Metric, Plan, Reading, Request

OPS = {"gt": gt, "gte": ge, "lt": lt, "lte": le, "eq": eq}
SYMBOLS = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<=", "eq": "=="}


def preview(plan: Plan) -> str:
    e, p = plan.expression, plan.policy
    c, w = e.comparison, e.window
    label = {
        "today": "today so far",
        "instant": "latest value",
        "previous_day": "last complete local day",
        "rolling": f"last {(w.seconds or 0) // 60} minutes",
    }[w.kind]
    if c.kind == "percentage_change":
        label = (
            "percentage change in "
            + label
            + " vs "
            + (
                "yesterday to the same local time"
                if w.kind == "today"
                else (
                    "the preceding local day"
                    if w.kind == "previous_day"
                    else "the preceding interval"
                )
            )
        )
    filters = "".join(f" [{k}={v!r}]" for k, v in sorted(e.filters.items()))
    suffix = "%" if c.kind == "percentage_change" else e.unit
    reminder = (
        f"repeat every {p.reminder}s while open" if p.reminder else "notify once per incident"
    )
    recovery = "send recovery" if p.recovery else "silent recovery"
    return f"Every {p.cadence}s ({p.timezone}), {e.metric}{filters} ({label}) {SYMBOLS[c.operator]} {c.value} {suffix}. {reminder.capitalize()}, {recovery}."


def intervals(plan: Plan, slot: int) -> Sequence[tuple[datetime | None, datetime]]:
    end = datetime.fromtimestamp(slot, UTC)
    w = plan.expression.window
    compare = plan.expression.comparison.kind == "percentage_change"
    if w.kind == "instant":
        return [(None, end)]
    if w.seconds:
        delta = timedelta(seconds=w.seconds)
        return [(end - delta, end)] + ([(end - 2 * delta, end - delta)] if compare else [])
    local = end.astimezone(ZoneInfo(plan.policy.timezone))
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0, fold=0)
    day = timedelta(days=1)
    # fold=0 chooses the earlier repeat; nonexistent wall times shift forward by the gap.
    midnight0, midnight1, midnight2 = [(midnight - i * day).astimezone(UTC) for i in range(3)]
    if w.kind == "previous_day":
        return [(midnight1, midnight0)] + ([(midnight2, midnight1)] if compare else [])
    return [(midnight0, end)] + ([(midnight1, (local - day).astimezone(UTC))] if compare else [])


def usable(metric: Metric, req: Request, result: Reading | None) -> Decimal | None:
    if not result or result.status != "ok" or not result.complete or result.value is None:
        return None
    if req.start is not None and req.start >= req.end:
        return None
    age = (req.end - result.as_of).total_seconds()
    if age < 0 or age > metric.freshness:
        return None
    n = result.value
    if metric.kind == "count" and (n < 0 or n != n.to_integral_value()):
        return None
    return n


def compare(c: Comparison, current: Decimal | None, baseline: Decimal | None = None) -> bool | None:
    if current is None:
        return None
    left, right = current, Decimal(c.value)
    if c.kind == "percentage_change":
        if baseline is None or baseline <= 0:
            return None
        with localcontext() as ctx:
            ctx.prec = 180
            left, right = 100 * (current - baseline), right * baseline
    return bool(OPS[c.operator](left, right))
