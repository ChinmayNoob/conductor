"""The app that test_app_integration.py starts, kills and freezes. Every call
of a step is noted in a file of the process, which outlives it."""

from __future__ import annotations

import logging
import os
import random
import sys
import time
from pathlib import Path

from conductor_client import App, Context, current_step

app = App(sys.argv[1])
notes = (Path(sys.argv[2]) / f"{os.getpid()}.log").open("a", encoding="utf-8")


def effect(what: str) -> int:
    step, value = current_step(), random.randrange(1 << 30)
    print(step.run_id, step.number, step.attempt, value, file=notes, flush=True)
    time.sleep(random.uniform(0, 0.15))
    if random.random() < 0.1:
        raise ValueError("bad luck")
    return value


@app.workflow(f"{app.name}-storm")
def storm(ctx: Context, rounds: int) -> list[int]:
    values = []
    for i in range(rounds):
        values.append(ctx.run(effect, f"{i}", retries=100, retry_delay=0.05))
        if i % 3 == 1:
            both = [ctx.start(effect, f"{i}{j}", name="both", retries=100, retry_delay=0.05) for j in "ab"]
            values += ctx.gather(*both)
        if i % 3 == 2:
            ctx.sleep(0.2)
    return values


@app.workflow(f"{app.name}-slow")
def slow(ctx: Context) -> str:
    def work() -> str:
        print(ctx.run_id, 0, current_step().attempt, 0, file=notes, flush=True)
        time.sleep(3)
        return f"attempt {current_step().attempt}"

    first = ctx.run(work)
    ctx.run(effect, "after", retries=100, retry_delay=0.05)
    return first


logging.basicConfig(level=logging.INFO, stream=sys.stderr)
app.serve(slots=4)
