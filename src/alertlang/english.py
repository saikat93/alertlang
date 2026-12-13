"""A deliberately narrow, offline English grammar for threshold alerts."""

import re

from .models import Expression, Proposal

OPS = {
    "above": "gt",
    "over": "gt",
    "exceeds": "gt",
    "more than": "gt",
    "at least": "gte",
    "below": "lt",
    "under": "lt",
    "less than": "lt",
    "at most": "lte",
    "equals": "eq",
}
PATTERN = re.compile(
    r"(?:(?:alert|notify) me (?:when|if) )?"
    r"(?P<metric>[a-z][a-z0-9_ ]*?) (?:is )?"
    r"(?P<op>" + "|".join(OPS) + r") (?P<value>-?\d{1,20}(?:\.\d{1,12})?)"
    r"(?: (?:(?:in|over) the last (?P<n>\d{1,5}) (?P<period>minutes?|hours?)|(?P<day>today|yesterday)))?\.?"
)


class EnglishCompiler:
    async def compile(self, text: str, metrics: list[dict[str, object]]) -> Proposal:
        line = " ".join(text.lower().split())
        match = PATTERN.fullmatch(line)
        if not match:
            if line.endswith(("unusually high", "too high", "too low")):
                return Proposal(
                    status="clarification",
                    question="What threshold and period should trigger this alert?",
                )
            return Proposal(
                status="unsupported",
                question="Use metric above/below number and an optional time window.",
            )
        name = match["metric"].replace(" ", "_")
        matches = [m for m in metrics if m["metric"] == name]
        if len(matches) != 1:
            return Proposal(
                status="unsupported", question="Select one registered metric and version."
            )
        m = matches[0]
        window: dict[str, object]
        if match["n"]:
            seconds = int(match["n"]) * (60 if match["period"].startswith("minute") else 3600)
            if not 60 <= seconds <= 604800:
                return Proposal(
                    status="unsupported", question="Use a period between one minute and seven days."
                )
            window = {"kind": "rolling", "seconds": seconds}
        elif match["day"]:
            window = {"kind": "today" if match["day"] == "today" else "previous_day"}
        elif m["kind"] == "gauge":
            window = {"kind": "instant"}
        else:
            return Proposal(status="clarification", question="Which period should be measured?")
        supported = m["windows"]
        if not isinstance(supported, (tuple, list)) or window["kind"] not in supported:
            return Proposal(status="unsupported", question="Choose a supported time window.")
        expression = Expression.model_validate(
            {
                "schema_version": 1,
                "metric": name,
                "metric_version": m["metric_version"],
                "filters": {},
                "window": window,
                "unit": m["unit"],
                "comparison": {
                    "kind": "threshold",
                    "operator": OPS[match["op"]],
                    "value": match["value"],
                },
            }
        )
        return Proposal(status="draft", expression=expression)
