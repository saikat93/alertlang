"""Optional paid model request. This sample only previews a rule."""

import asyncio
import os
import sys

from alertlang import AlertEngine, Metric, OpenAICompiler, Scope


async def no_data(scope, requests):
    raise AssertionError("Drafting must not query the database")


async def main():
    compiler = OpenAICompiler(
        api_key=os.environ["OPENAI_API_KEY"], model=os.environ["ALERTLANG_MODEL"]
    )
    engine = AlertEngine(compiler=compiler)
    engine.register(Metric("spend", "AI execution costs in USD", "sum", "USD", no_data))
    text = (
        " ".join(sys.argv[1:])
        or "Alert me if today's spend is up over 20% compared with yesterday at this time"
    )
    result = await engine.draft(
        text, scope=Scope(tenant_id="example", actor_id="admin"), timezone="Asia/Kolkata"
    )
    print(result.preview or result.question)


if __name__ == "__main__":
    asyncio.run(main())
