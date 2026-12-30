"""Restate handlers for the local stand.

Side effects go to RESTATE_BENCH_DIR as append-only lines. The journal is the
only place a completed ctx.run result is supposed to survive a process kill.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import timedelta
from pathlib import Path

import restate
from restate.exceptions import TerminalError

BENCH = Path(os.environ.get("RESTATE_BENCH_DIR", "/tmp/restate-bench"))
BENCH.mkdir(parents=True, exist_ok=True)

RETRY = restate.InvocationRetryPolicy(
    initial_interval=timedelta(milliseconds=50),
    exponentiation_factor=2.0,
    max_interval=timedelta(milliseconds=200),
    max_attempts=4,
    on_max_attempts="kill",
)

svc = restate.Service(
    "Bench",
    invocation_retry_policy=RETRY,
    inactivity_timeout=timedelta(minutes=2),
    abort_timeout=timedelta(minutes=2),
)
short = restate.Service(
    "ShortTimeout",
    invocation_retry_policy=RETRY,
    inactivity_timeout=timedelta(seconds=3),
    abort_timeout=timedelta(seconds=3),
)
obj = restate.VirtualObject("Counter")


def _append(name: str, payload: dict) -> None:
    path = BENCH / name
    line = json.dumps({"t": time.time(), **payload}, ensure_ascii=False)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def _count(name: str) -> int:
    path = BENCH / name
    if not path.exists():
        return 0
    return sum(1 for _ in path.open(encoding="utf-8"))


@svc.handler("ping")
async def ping(ctx: restate.Context, value: str) -> str:
    return f"pong:{value}"


@svc.handler("record")
async def record(ctx: restate.Context, value: str) -> str:
    def write() -> str:
        _append("record.jsonl", {"value": value, "pid": os.getpid()})
        return value

    return await ctx.run_typed("write", write)


@svc.handler("failOnce")
async def fail_once(ctx: restate.Context, value: str) -> str:
    def attempt() -> str:
        n = _count("failonce.jsonl") + 1
        _append("failonce.jsonl", {"n": n, "value": value, "pid": os.getpid()})
        if n == 1:
            raise RuntimeError("first attempt")
        return f"ok:{n}"

    return await ctx.run_typed("attempt", attempt)


@svc.handler("alwaysFail")
async def always_fail(ctx: restate.Context, value: str) -> str:
    def boom() -> str:
        _append("alwaysfail.jsonl", {"value": value, "pid": os.getpid()})
        raise RuntimeError("always")

    return await ctx.run_typed("boom", boom)


@svc.handler("terminal")
async def terminal(ctx: restate.Context, value: str) -> str:
    _append("terminal.jsonl", {"value": value, "pid": os.getpid()})
    raise TerminalError("no retry", status_code=400)


@svc.handler("journaledKill")
async def journaled_kill(ctx: restate.Context, value: str) -> str:
    def step() -> str:
        _append("journaled.jsonl", {"phase": "run", "value": value, "pid": os.getpid()})
        return value

    got = await ctx.run_typed("step", step)
    _append("journaled.jsonl", {"phase": "after", "value": value, "pid": os.getpid()})
    marker = BENCH / "journaled.ready"
    marker.write_text("1", encoding="utf-8")
    await ctx.sleep(timedelta(seconds=8), name="hold")
    _append("journaled.jsonl", {"phase": "done", "value": value, "pid": os.getpid()})
    return got


@svc.handler("rawKill")
async def raw_kill(ctx: restate.Context, value: str) -> str:
    _append("raw.jsonl", {"phase": "side", "value": value, "pid": os.getpid()})
    marker = BENCH / "raw.ready"
    marker.write_text("1", encoding="utf-8")
    await ctx.sleep(timedelta(seconds=8), name="hold")
    _append("raw.jsonl", {"phase": "done", "value": value, "pid": os.getpid()})
    return value


@svc.handler("hold")
async def hold(ctx: restate.Context, seconds: float) -> str:
    _append("hold.jsonl", {"phase": "start", "seconds": seconds, "pid": os.getpid()})
    (BENCH / "hold.ready").write_text("1", encoding="utf-8")
    await ctx.sleep(timedelta(seconds=seconds), name="hold")
    _append("hold.jsonl", {"phase": "done", "seconds": seconds, "pid": os.getpid()})
    return "held"


@svc.handler("block")
async def block(ctx: restate.Context, seconds: float) -> str:
    def sleep_block() -> float:
        _append("block.jsonl", {"phase": "start", "seconds": seconds, "pid": os.getpid()})
        time.sleep(seconds)
        _append("block.jsonl", {"phase": "end", "seconds": seconds, "pid": os.getpid()})
        return seconds

    await ctx.run_typed("block", sleep_block)
    return "blocked"


@short.handler("longBlock")
async def long_block(ctx: restate.Context, seconds: float) -> str:
    def sleep_block() -> float:
        _append("longblock.jsonl", {"phase": "start", "seconds": seconds, "pid": os.getpid()})
        time.sleep(seconds)
        _append("longblock.jsonl", {"phase": "end", "seconds": seconds, "pid": os.getpid()})
        return seconds

    await ctx.run_typed("block", sleep_block)
    return "blocked"


@svc.handler("delayedHit")
async def delayed_hit(ctx: restate.Context, value: str) -> str:
    _append("delayed.jsonl", {"value": value, "pid": os.getpid()})
    return value


@obj.handler("add")
async def add(ctx: restate.ObjectContext, delta: int) -> int:
    started = time.time()
    current = await ctx.get("n") or 0
    await asyncio.sleep(0.4)
    nxt = int(current) + int(delta)
    ctx.set("n", nxt)
    _append(
        "vo.jsonl",
        {
            "key": ctx.key(),
            "delta": delta,
            "started": started,
            "ended": time.time(),
            "n": nxt,
            "pid": os.getpid(),
        },
    )
    return nxt


app = restate.app([svc, short, obj])


if __name__ == "__main__":
    import hypercorn.asyncio
    import hypercorn.config

    conf = hypercorn.config.Config()
    conf.bind = ["127.0.0.1:9080"]
    conf.h2_max_concurrent_streams = 2147483647
    asyncio.run(hypercorn.asyncio.serve(app, conf))
