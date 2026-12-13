"""Labeled, synthetic prompts. Live mode requires an explicit request budget."""

import argparse
import asyncio
import os

from alertlang import EnglishCompiler, OpenAICompiler


def catalog():
    return [
        dict(
            metric=name,
            metric_version=1,
            unit=unit,
            kind=kind,
            description=name.replace("_", " "),
            dimensions=[],
            windows=["instant"] if kind == "gauge" else ["rolling", "today", "previous_day"],
        )
        for name, unit, kind in [
            ("stock", "items", "gauge"),
            ("failed_orders", "orders", "count"),
            ("spend", "USD", "sum"),
        ]
    ]


def cases():
    for m in catalog():
        label = m["description"]
        for op, words in [
            ("gt", "above"),
            ("lt", "below"),
            ("lte", "at most"),
            ("gte", "at least"),
            ("eq", "equals"),
        ]:
            for n in [0, 1, 7, 20, 83, 100]:
                window, suffix = (
                    ({"kind": "instant"}, "")
                    if m["kind"] == "gauge"
                    else ({"kind": "rolling", "seconds": 600}, " in the last 10 minutes")
                )
                yield (
                    f"Notify me when {label} is {words} {n}{suffix}",
                    dict(
                        status="draft",
                        expression=dict(
                            schema_version=1,
                            metric=m["metric"],
                            metric_version=1,
                            unit=m["unit"],
                            filters={},
                            window=window,
                            comparison=dict(kind="threshold", operator=op, value=str(n)),
                        ),
                    ),
                )
        for term in ["too high", "too low", "unusually high"]:
            yield f"Alert me when {label} is {term}", dict(status="clarification")
        yield f"{label} above 4 and email the last five orders", dict(status="unsupported")
        yield f"{label} below 4 or sales above 8", dict(status="unsupported")


async def main(live, budget):
    compiler = (
        OpenAICompiler(api_key=os.environ["OPENAI_API_KEY"], model=os.environ["ALERTLANG_MODEL"])
        if live
        else EnglishCompiler()
    )
    prompts = list(cases())
    if live and not 1 <= budget <= len(prompts):
        raise SystemExit("Set --budget to the maximum number of paid calls (1..105)")
    correct = 0
    selected = prompts[:budget] if live else prompts
    for text, expected in selected:
        try:
            response = await asyncio.wait_for(compiler.compile(text, catalog()), 20)
            actual = response.model_dump(exclude_none=True, exclude={"question"})
            if actual == expected:
                correct += 1
            else:
                print("Review", text, expected, actual)
        except Exception as exc:
            print("Error", text, type(exc).__name__)
    print("live" if live else "offline", correct, "/", len(selected))
    if correct != len(selected):
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--budget", type=int, default=0)
    args = parser.parse_args()
    asyncio.run(main(args.live, args.budget))
