"""Local Restate stand. Cloud account is not used.

Starts nothing by itself: the caller starts restate-server and this script
starts the Python service, registers it, and writes JSON under results/restate.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import statistics
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
SERVE = os.environ.get("RESTATE_SERVE", "h2")
RUN_ID = os.environ.get("RESTATE_RUN_ID", str(int(time.time())))
RESULTS = ROOT / "results" / "restate" / SERVE
BENCH = Path(os.environ.get("RESTATE_BENCH_DIR", f"/tmp/restate-bench-{SERVE}"))
INGRESS = os.environ.get("RESTATE_INGRESS", "http://127.0.0.1:8080")
ADMIN = os.environ.get("RESTATE_ADMIN", "http://127.0.0.1:9070")
SERVICE = "http://127.0.0.1:9080"
PYTHON = sys.executable


def write(name: str, payload: dict) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / name
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def lines(name: str) -> list[dict]:
    path = BENCH / name
    if not path.exists():
        return []
    return [json.loads(row) for row in path.read_text(encoding="utf-8").splitlines() if row]


def wait_file(name: str, timeout: float = 15) -> bool:
    deadline = time.time() + timeout
    path = BENCH / name
    while time.time() < deadline:
        if path.exists():
            return True
        time.sleep(0.05)
    return False


def start_service() -> subprocess.Popen:
    env = os.environ.copy()
    env["RESTATE_BENCH_DIR"] = str(BENCH)
    log = open(RESULTS / "service.log", "ab")
    if SERVE == "h11":
        cmd = [
            PYTHON,
            "-m",
            "uvicorn",
            "research.restate.service:app",
            "--host",
            "127.0.0.1",
            "--port",
            "9080",
        ]
        env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    else:
        cmd = [PYTHON, str(Path(__file__).with_name("service.py"))]
    proc = subprocess.Popen(
        cmd,
        cwd=str(ROOT),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    deadline = time.time() + 15
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"service exited {proc.returncode}")
        try:
            httpx.get(SERVICE, timeout=0.3)
            return proc
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("service did not listen on 9080")


def stop_service(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def register() -> dict:
    cli = os.environ.get("RESTATE_CLI", "restate")
    cmd = [cli, "deployments", "register", SERVICE, "--force", "--yes"]
    if SERVE == "h11":
        cmd.append("--use-http1.1")
    proc = subprocess.run(
        cmd,
        check=False,
        capture_output=True,
        text=True,
    )
    return {
        "returncode": proc.returncode,
        "stdout": proc.stdout[-2000:],
        "stderr": proc.stderr[-2000:],
    }


async def call(handler: str, arg, idempotency_key: str | None = None):
    import restate
    from research.restate import service as svc

    mapping = {
        "ping": svc.ping,
        "record": svc.record,
        "failOnce": svc.fail_once,
        "alwaysFail": svc.always_fail,
        "terminal": svc.terminal,
        "journaledKill": svc.journaled_kill,
        "rawKill": svc.raw_kill,
        "hold": svc.hold,
        "block": svc.block,
        "delayedHit": svc.delayed_hit,
    }
    async with restate.create_client(INGRESS) as client:
        return await client.service_call(
            mapping[handler], arg=arg, idempotency_key=idempotency_key
        )


async def send(handler: str, arg, delay: timedelta | None = None, idempotency_key: str | None = None):
    # Python SDK 1.6.0 writes delay as milliseconds. Restate 1.8.2 rejects that
    # query value and wants an ISO-8601 / friendly duration. The stand sends the
    # duration the server accepts, and records the SDK mismatch separately.
    service = "ShortTimeout" if handler == "longBlock" else "Bench"
    url = f"{INGRESS}/{service}/{handler}/send"
    params = {}
    if delay is not None:
        params["delay"] = f"{int(delay.total_seconds())}s"
    headers = {"Content-Type": "application/json"}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    response = httpx.post(url, params=params, headers=headers, json=arg, timeout=10)
    response.raise_for_status()
    return response.json()["invocationId"]


async def scenario_sdk_delay() -> dict:
    import restate
    from research.restate.service import delayed_hit

    error = None
    invocation_id = None
    try:
        async with restate.create_client(INGRESS) as client:
            handle = await client.service_send(
                delayed_hit, arg="sdk", send_delay=timedelta(seconds=2)
            )
            invocation_id = handle.invocation_id
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    raw = httpx.post(
        f"{INGRESS}/Bench/delayedHit/send",
        params={"delay": "2000"},
        json="sdk-raw",
        timeout=10,
    )
    return {
        "sdk_error": error,
        "sdk_invocation_id": invocation_id,
        "raw_ms_status": raw.status_code,
        "raw_ms_body": raw.json(),
    }


async def object_add(key: str, delta: int) -> int:
    import restate
    from research.restate.service import add

    async with restate.create_client(INGRESS) as client:
        return await client.object_call(add, key=key, arg=delta)


def sql(query: str) -> dict:
    response = httpx.post(
        f"{ADMIN}/query",
        json={"query": query},
        headers={"Accept": "application/json"},
        timeout=10,
    )
    response.raise_for_status()
    return response.json()


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100) * (len(ordered) - 1)))))
    return ordered[idx]


async def scenario_smoke() -> dict:
    t0 = time.perf_counter()
    got = await call("ping", "a")
    return {"ok": got == "pong:a", "result": got, "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1)}


async def scenario_idempotency() -> dict:
    before = len(lines("record.jsonl"))
    key = f"k1-{SERVE}-{RUN_ID}"
    first = await call("record", "same", idempotency_key=key)
    second = await call("record", "same", idempotency_key=key)
    after_same = len(lines("record.jsonl"))
    third = await call("record", "other")
    fourth = await call("record", "other")
    after_plain = len(lines("record.jsonl"))
    return {
        "idempotency_key": key,
        "keyed_results": [first, second],
        "keyed_writes": after_same - before,
        "plain_results": [third, fourth],
        "plain_writes": after_plain - after_same,
    }


async def scenario_retry() -> dict:
    t0 = time.perf_counter()
    result = await call("failOnce", "x")
    attempts = lines("failonce.jsonl")
    return {
        "result": result,
        "attempts": len(attempts),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "pids": [row["pid"] for row in attempts],
    }


async def scenario_exhausted() -> dict:
    t0 = time.perf_counter()
    error = None
    try:
        await call("alwaysFail", "x")
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    return {
        "error": error,
        "attempts": len(lines("alwaysfail.jsonl")),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


async def scenario_terminal() -> dict:
    t0 = time.perf_counter()
    error = None
    try:
        await call("terminal", "x")
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
    await asyncio.sleep(0.4)
    return {
        "error": error,
        "attempts": len(lines("terminal.jsonl")),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


async def scenario_kill(proc: subprocess.Popen, journaled: bool) -> tuple[subprocess.Popen, dict]:
    handler = "journaledKill" if journaled else "rawKill"
    ready = "journaled.ready" if journaled else "raw.ready"
    log_name = "journaled.jsonl" if journaled else "raw.jsonl"
    for stale in (ready,):
        path = BENCH / stale
        if path.exists():
            path.unlink()
    invocation_id = await send(handler, "k")
    if not wait_file(ready, 10):
        return proc, {"error": "handler did not become ready", "invocation_id": invocation_id}
    before = lines(log_name)
    proc.kill()
    proc.wait(timeout=5)
    killed_at = time.time()
    proc = start_service()
    register()
    deadline = time.time() + 25
    done = False
    while time.time() < deadline:
        rows = lines(log_name)
        if any(row.get("phase") == "done" for row in rows):
            done = True
            break
        time.sleep(0.1)
    rows = lines(log_name)
    return proc, {
        "invocation_id": invocation_id,
        "done": done,
        "recover_s": round(time.time() - killed_at, 3) if done else None,
        "before_kill": before,
        "after": rows,
        "run_or_side_count": sum(1 for row in rows if row.get("phase") in {"run", "side"}),
        "after_count": sum(1 for row in rows if row.get("phase") == "after"),
    }


async def scenario_delay() -> dict:
    path = BENCH / "delayed.jsonl"
    if path.exists():
        path.unlink()
    t0 = time.time()
    invocation_id = await send("delayedHit", "later", delay=timedelta(seconds=2))
    deadline = time.time() + 8
    while time.time() < deadline and not lines("delayed.jsonl"):
        time.sleep(0.05)
    rows = lines("delayed.jsonl")
    delay_s = round(rows[0]["t"] - t0, 3) if rows else None
    return {"invocation_id": invocation_id, "hits": len(rows), "delay_s": delay_s}


async def scenario_cancel() -> dict:
    path = BENCH / "hold.jsonl"
    ready = BENCH / "hold.ready"
    if path.exists():
        path.unlink()
    if ready.exists():
        ready.unlink()
    invocation_id = await send("hold", 20)
    if not wait_file("hold.ready", 10):
        return {"error": "hold did not start", "invocation_id": invocation_id}
    t0 = time.time()
    response = httpx.patch(f"{ADMIN}/invocations/{invocation_id}/cancel", timeout=10)
    deadline = time.time() + 10
    status = None
    while time.time() < deadline:
        body = sql(f"select status, completion_result from sys_invocation where id = '{invocation_id}'")
        rows = body.get("rows") or body.get("Rows") or []
        if rows:
            status = rows[0]
            if str(rows[0].get("status", "")).lower() == "completed":
                break
        time.sleep(0.1)
    return {
        "invocation_id": invocation_id,
        "cancel_http": response.status_code,
        "elapsed_s": round(time.time() - t0, 3),
        "status": status,
        "hold_log": lines("hold.jsonl"),
    }


async def scenario_vo() -> dict:
    path = BENCH / "vo.jsonl"
    if path.exists():
        path.unlink()
    t0 = time.perf_counter()
    key = f"acct-{SERVE}-{RUN_ID}"
    results = await asyncio.gather(object_add(key, 1), object_add(key, 1))
    rows = lines("vo.jsonl")
    overlap = False
    if len(rows) == 2:
        a, b = sorted(rows, key=lambda row: row["started"])
        overlap = a["ended"] > b["started"]
    return {
        "results": list(results),
        "overlap": overlap,
        "rows": rows,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


async def scenario_block() -> dict:
    path = BENCH / "block.jsonl"
    if path.exists():
        path.unlink()
    t0 = time.perf_counter()
    result = await call("block", 4)
    rows = lines("block.jsonl")
    return {
        "result": result,
        "starts": sum(1 for row in rows if row["phase"] == "start"),
        "ends": sum(1 for row in rows if row["phase"] == "end"),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


async def scenario_short_timeout() -> dict:
    path = BENCH / "longblock.jsonl"
    if path.exists():
        path.unlink()
    invocation_id = await send("longBlock", 8)
    deadline = time.time() + 45
    status = None
    while time.time() < deadline:
        body = sql(f"select status, completion_result from sys_invocation where id = '{invocation_id}'")
        rows = body.get("rows") or []
        if rows and str(rows[0].get("status", "")).lower() == "completed":
            status = rows[0]
            break
        time.sleep(0.2)
    log = lines("longblock.jsonl")
    return {
        "invocation_id": invocation_id,
        "status": status,
        "starts": sum(1 for row in log if row["phase"] == "start"),
        "ends": sum(1 for row in log if row["phase"] == "end"),
        "log": log,
    }


async def scenario_burst() -> dict:
    n = 80
    latencies: list[float] = []

    async def one(i: int) -> None:
        t0 = time.perf_counter()
        await call("ping", str(i))
        latencies.append((time.perf_counter() - t0) * 1000)

    t0 = time.perf_counter()
    await asyncio.gather(*[one(i) for i in range(n)])
    span = time.perf_counter() - t0
    return {
        "n": n,
        "span_s": round(span, 3),
        "per_s": round(n / span, 2),
        "p50_ms": round(percentile(latencies, 50), 1),
        "p95_ms": round(percentile(latencies, 95), 1),
        "mean_ms": round(statistics.mean(latencies), 1),
    }


def scenario_metrics() -> dict:
    text = httpx.get("http://127.0.0.1:5122/metrics", timeout=5).text
    names = sorted({line.split("{")[0].split(" ")[0] for line in text.splitlines() if line and not line.startswith("#")})
    return {
        "bytes": len(text),
        "metric_names": len(names),
        "has_ingress": any(name.startswith("restate_ingress") for name in names),
        "sample": names[:12],
    }


def scenario_sql() -> dict:
    services = sql("select name from sys_service")
    invocations = sql("select count(*) as n from sys_invocation")
    return {"services": services, "invocations": invocations}


async def main() -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    if BENCH.exists():
        for child in BENCH.iterdir():
            if child.is_file():
                child.unlink()
    BENCH.mkdir(parents=True, exist_ok=True)

    proc = start_service()
    registered = register()
    write("register.json", registered)
    if registered["returncode"] != 0:
        stop_service(proc)
        raise SystemExit(f"register failed: {registered}")

    listed = subprocess.run(
        [os.environ.get("RESTATE_CLI", "restate"), "deployments", "list"],
        check=False,
        capture_output=True,
        text=True,
    )
    summary: dict = {
        "server": "self-hosted restate-server",
        "run_id": RUN_ID,
        "serve": SERVE,
        "ingress": INGRESS,
        "admin": ADMIN,
        "deployments": listed.stdout,
    }
    try:
        summary["smoke"] = await scenario_smoke()
        write("smoke.json", summary["smoke"])
        summary["idempotency"] = await scenario_idempotency()
        write("idempotency.json", summary["idempotency"])
        summary["retry"] = await scenario_retry()
        write("retry.json", summary["retry"])
        summary["exhausted"] = await scenario_exhausted()
        write("exhausted.json", summary["exhausted"])
        summary["terminal"] = await scenario_terminal()
        write("terminal.json", summary["terminal"])
        summary["block"] = await scenario_block()
        write("block.json", summary["block"])
        summary["delay"] = await scenario_delay()
        write("delay.json", summary["delay"])
        summary["sdk_delay"] = await scenario_sdk_delay()
        write("sdk-delay.json", summary["sdk_delay"])
        summary["vo"] = await scenario_vo()
        write("vo.json", summary["vo"])
        summary["cancel"] = await scenario_cancel()
        write("cancel.json", summary["cancel"])
        summary["burst"] = await scenario_burst()
        write("burst.json", summary["burst"])
        summary["metrics"] = scenario_metrics()
        write("metrics.json", summary["metrics"])
        summary["sql"] = scenario_sql()
        write("sql.json", summary["sql"])
        proc, journaled = await scenario_kill(proc, journaled=True)
        summary["journaled_kill"] = journaled
        write("journaled-kill.json", journaled)
        proc, raw = await scenario_kill(proc, journaled=False)
        summary["raw_kill"] = raw
        write("raw-kill.json", raw)
        summary["short_timeout"] = await scenario_short_timeout()
        write("short-timeout.json", summary["short_timeout"])
    finally:
        stop_service(proc)

    write("summary.json", summary)
    print(json.dumps({k: summary[k] for k in summary if k not in {"sql"}}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
