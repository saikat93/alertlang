"""Configurable async workers. Applications can also call each tick directly."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import logging
import os
import signal
from collections.abc import Awaitable, Callable
from typing import Literal
from uuid import uuid4

from pydantic import Field, model_validator

from .engine import AlertEngine
from .models import Event, Model
from .storage import PostgresStore


class WorkerConfig(Model):
    workers: int = Field(default=1, ge=1, le=128)
    role: Literal["evaluate", "deliver", "both"] = "both"
    poll_seconds: float = Field(default=1.0, gt=0, le=3600)
    eval_batch: int = Field(default=20, ge=1, le=1000)
    delivery_batch: int = Field(default=20, ge=1, le=1000)
    tenant_batch: int = Field(default=50, ge=1, le=1000)
    concurrency: int = Field(default=8, ge=1, le=128)
    provider_concurrency: int = Field(default=4, ge=1, le=128)
    pool_size: int = Field(default=8, ge=1, le=128)
    lease_seconds: int = Field(default=90, ge=5, le=3600)
    timeout: float = Field(default=5.0, gt=0)
    prefix: str = Field(default="worker", pattern=r"^[a-zA-Z0-9_.-]{1,64}$")

    @model_validator(mode="after")
    def check_timeout(self) -> WorkerConfig:
        if self.timeout * 3 >= self.lease_seconds:
            raise ValueError("Use a lease longer than three timeouts")
        return self

    def apply(self, engine: AlertEngine) -> None:
        """Set the per-process budgets before starting any work."""
        engine.capacity = asyncio.Semaphore(self.concurrency)
        engine.provider_concurrency = self.provider_concurrency
        engine.providers = {
            key: asyncio.Semaphore(self.provider_concurrency) for key in engine.metrics
        }
        engine.timeout = self.timeout
        engine.lease = self.lease_seconds
        engine.tenant_batch = self.tenant_batch


async def run_workers(
    engine: AlertEngine,
    config: WorkerConfig,
    *,
    send: Callable[[Event], Awaitable[None]] | None = None,
    stop: asyncio.Event | None = None,
    once: bool = False,
) -> None:
    """Share a single store, semaphore budget and metric registry across worker tasks."""
    if config.role != "evaluate" and not callable(send):
        raise ValueError("Delivery workers require an async sender")
    config.apply(engine)
    shutdown = stop or asyncio.Event()
    instance = uuid4().hex[:12]

    async def run(index: int) -> None:
        name = f"{config.prefix}-{instance}-{index}"
        while not shutdown.is_set():
            try:
                if config.role != "deliver":
                    await engine.evaluate_due(worker_id=name, limit=config.eval_batch)
                if config.role != "evaluate" and send is not None:
                    await engine.dispatch_pending(
                        send=send, worker_id=name, limit=config.delivery_batch
                    )
            except Exception as exc:
                if once:
                    raise
                logging.getLogger("alertlang").error(
                    "worker_tick_failed worker=%s type=%s", name, type(exc).__name__
                )
                engine.emit("worker_failure", 1)
            if once:
                break
            try:
                await asyncio.wait_for(shutdown.wait(), config.poll_seconds)
            except TimeoutError:
                pass

    async with asyncio.TaskGroup() as group:
        for i in range(config.workers):
            group.create_task(run(i))


async def _serve(app: str, config: WorkerConfig, once: bool) -> None:
    module, _, name = app.partition(":")
    factory = getattr(importlib.import_module(module), name)
    local = os.getenv("ALERTLANG_LOCAL") == "1"
    store = PostgresStore(os.environ["ALERTLANG_DSN"], local=local, max_size=config.pool_size)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    await store.open()
    try:
        engine, send = factory(store)
        if engine.store is not store:
            raise ValueError("Factory must use the supplied PostgreSQL store")
        await run_workers(engine, config, send=send, stop=stop, once=once)
    finally:
        await store.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run AlertLang workers using an installed app factory"
    )
    parser.add_argument("app", help="importable module:function returning (engine, async_sender)")
    parser.add_argument("--once", action="store_true", help="one bounded iteration per worker")
    defaults = WorkerConfig().model_dump()
    for key, value in defaults.items():
        parser.add_argument(
            "--" + key.replace("_", "-"),
            type=type(value),
            default=value,
            help=f"default {value}" + (" (evaluate, deliver, both)" if key == "role" else ""),
        )
    args = vars(parser.parse_args())
    app = args.pop("app")
    once = args.pop("once")
    config = WorkerConfig.model_validate(args)
    asyncio.run(_serve(app, config, once))


if __name__ == "__main__":
    main()
