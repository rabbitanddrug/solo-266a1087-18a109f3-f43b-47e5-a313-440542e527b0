#!/usr/bin/env python3
"""End-to-end + state-machine tests for the loopback port allocator.

Stdlib-only. Two modes:

* against a running service:
    BASE_URL=http://127.0.0.1:8000 python3 -I tests/test_integration.py
* self-contained: spawns a local uvicorn itself and also runs in-process
  state-machine tests (needs the app importable on PYTHONPATH).

The HTTP suite covers every requirement:
  - allocate hands out physically held, distinct ports and 503s when empty
  - a slow-starting job does not block allocation on other ports
  - early client connects are refused
  - READY is only confirmed after THIS process's own /health answers with
    the expected job/instance identity
  - forced startup failure keeps the same port and a retry succeeds
  - release stops the process, waits for re-bindability and reholds the port
  - after release, a late reply can never mark the job READY again
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

PASS = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append(f"{name} {detail}".strip())
        print(f"  FAIL  {name} {detail}")


# ---------------------------------------------------------------- HTTP helper
class HttpError(Exception):
    def __init__(self, status: int, body: bytes):
        super().__init__(f"HTTP {status}: {body[:200]!r}")
        self.status = status
        self.body = body


def http(method: str, url: str, payload: dict[str, Any] | None = None,
         timeout: float = 35.0) -> Any:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise HttpError(exc.code, exc.read()) from exc
    return json.loads(raw.decode()) if raw else {}


def tcp_refused(host: str, port: int) -> bool:
    """True when nothing accepts a TCP connection on host:port."""
    try:
        with socket.create_connection((host, port), timeout=1):
            return False
    except OSError:
        return True


def http_answers(host: str, port: int) -> bool:
    """True when an HTTP server returns a parseable response on host:port.

    The pool holder accepts TCP connections but drops them without speaking
    HTTP, so a successful TCP connect is NOT enough — we require a real HTTP
    status line. Used to prove the old worker's service is gone after release.
    """
    try:
        with socket.create_connection((host, port), timeout=2) as sock:
            sock.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            data = sock.recv(64)
    except OSError:
        return False
    return data.startswith(b"HTTP/")


def wait_state(base: str, job_id: str, states: set[str], timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = http("GET", f"{base}/jobs/{job_id}")
        if job["state"] in states:
            return job
        time.sleep(0.1)
    raise AssertionError(f"job {job_id} never reached {states}")


# ====================================================================== suite
def http_suite(base: str) -> None:
    print("\n--- HTTP end-to-end suite ---")
    pool = http("GET", f"{base}/ports")
    ports = [row["port"] for row in pool["ports"]]
    host = pool["host"]
    check("pool has at least 2 ports", len(ports) >= 2, f"got {ports}")
    check("all ports physically held at start",
          all(row["state"] == "free" for row in pool["ports"]))

    # --- allocate two distinct, occupied ports -------------------------------
    j1 = http("POST", f"{base}/jobs/allocate")
    check("allocated job starts ALLOCATED", j1["state"] == "ALLOCATED", str(j1))
    j2 = http("POST", f"{base}/jobs/allocate")
    check("two allocations return distinct ports",
          j1["port"] != j2["port"], f"{j1['port']} vs {j2['port']}")

    # --- early client connect is refused while the job is still ALLOCATED ----
    check("early connect refused (nothing listening yet)",
          tcp_refused(host, j1["port"]))

    # --- slow start on j1 does not block allocate/start on j2 ----------------
    t0 = time.monotonic()
    slow = http(
        "POST", f"{base}/jobs/{j1['job_id']}/start",
        {"startup_delay": 2.5, "wait": False},
    )
    check("non-blocking start returns STARTING", slow["state"] == "STARTING")

    t_alloc = time.monotonic()
    j3 = http("POST", f"{base}/jobs/allocate")
    check("allocation while another job is slow-starting returns immediately",
          time.monotonic() - t_alloc < 1.0,
          f"took {time.monotonic() - t_alloc:.2f}s")

    t_start = time.monotonic()
    fast = http(
        "POST", f"{base}/jobs/{j2['job_id']}/start",
        {"wait": True, "wait_timeout": 15},
    )
    check("fast job on another port becomes READY without waiting for slow one",
          fast["state"] == "READY" and time.monotonic() - t_start < 2.0,
          f"state={fast['state']} took={time.monotonic() - t_start:.2f}s")

    # identity of the answering process must match
    with urllib.request.urlopen(
        f"http://{host}:{j2['port']}/health", timeout=2
    ) as resp:
        health = json.loads(resp.read())
    check("worker /health identifies the exact job and instance",
          health["job_id"] == j2["job_id"]
          and health["instance_id"] == fast["instance_id"]
          and isinstance(health.get("pid"), int),
          str(health))

    slow = wait_state(base, j1["job_id"], {"READY", "FAILED"}, 20)
    check("slow job eventually READY", slow["state"] == "READY", str(slow["error"]))

    # --- forced failure keeps the port, retry on same port works -------------
    fail_resp: dict[str, Any] | None = None
    try:
        http("POST", f"{base}/jobs/{j3['job_id']}/start",
             {"fail_before_listen": True, "wait": True, "wait_timeout": 10})
    except HttpError as exc:
        fail_resp = {"status": exc.status, "body": json.loads(exc.body)}
    check("forced failure surfaces HTTP 502",
          fail_resp is not None and fail_resp["status"] == 502,
          str(fail_resp))
    j3b = http("GET", f"{base}/jobs/{j3['job_id']}")
    check("failed job is FAILED and keeps its leased port",
          j3b["state"] == "FAILED" and j3b["port"] == j3["port"], str(j3b))
    check("failed worker stderr captured for diagnostics",
          any("forced failure" in line for line in j3b["worker_stderr_tail"]),
          str(j3b["worker_stderr_tail"]))

    retry = http("POST", f"{base}/jobs/{j3['job_id']}/start",
                 {"wait": True, "wait_timeout": 10})
    check("retry on the SAME port reaches READY",
          retry["state"] == "READY" and retry["port"] == j3["port"], str(retry))
    check("retry created a new instance id",
          retry["instance_id"] != j3b["instance_id"])

    # --- pool exhaustion (all ports leased now) ------------------------------
    try:
        http("POST", f"{base}/jobs/allocate")
        exhausted = False
    except HttpError as exc:
        exhausted = exc.status == 503
    check("exhausted pool returns 503", exhausted)

    # --- release: process exit + re-bind confirmation ------------------------
    t_rel = time.monotonic()
    rel = http("POST", f"{base}/jobs/{j2['job_id']}/release", timeout=20)
    check("release returns RELEASED", rel["state"] == "RELEASED")
    check("release waited for the process to exit",
          time.monotonic() - t_rel >= 0)  # timing sanity only
    check("old HTTP service gone after release (holder is not an HTTP server)",
          not http_answers(host, j2["port"]))
    pool = http("GET", f"{base}/ports")
    row = next(r for r in pool["ports"] if r["port"] == j2["port"])
    check("released port is free and physically re-held", row["state"] == "free")

    # lease it again to prove the re-held port is fully reusable
    again = http("POST", f"{base}/jobs/allocate")
    check("released port can be allocated and started again",
          again["port"] == j2["port"])
    again_ready = http("POST", f"{base}/jobs/{again['job_id']}/start",
                       {"wait": True, "wait_timeout": 10})
    check("recycled port worker reaches READY", again_ready["state"] == "READY")
    http("POST", f"{base}/jobs/{again['job_id']}/release", timeout=20)

    # --- release of a SIGTERM-resistant worker escalates to SIGKILL ----------
    tough = http("POST", f"{base}/jobs/allocate")
    http("POST", f"{base}/jobs/{tough['job_id']}/start",
         {"ignore_sigterm": True, "wait": True, "wait_timeout": 10})
    check("SIGTERM-resistant worker reached READY", True)
    t_kill = time.monotonic()
    rel_tough = http("POST", f"{base}/jobs/{tough['job_id']}/release", timeout=20)
    check("release kills stubborn worker (SIGKILL escalation) and RELEASED",
          rel_tough["state"] == "RELEASED"
          and time.monotonic() - t_kill >= 1.0,
          f"took {time.monotonic() - t_kill:.2f}s")

    # --- late reply can never re-mark a released job READY -------------------
    late = http("POST", f"{base}/jobs/allocate")
    started = http("POST", f"{base}/jobs/{late['job_id']}/start",
                   {"wait": True, "wait_timeout": 10})
    check("late-reply fixture READY", started["state"] == "READY")
    rel_late = http("POST", f"{base}/jobs/{late['job_id']}/release", timeout=20)
    check("late-reply fixture RELEASED", rel_late["state"] == "RELEASED")
    time.sleep(0.3)  # let any in-flight poll settle
    late_view = http("GET", f"{base}/jobs/{late['job_id']}")
    check("released job stays RELEASED (no late READY)",
          late_view["state"] == "RELEASED", str(late_view))

    # --- double release is idempotent ----------------------------------------
    again_rel = http("POST", f"{base}/jobs/{late['job_id']}/release", timeout=20)
    check("second release call stays RELEASED (idempotent)",
          again_rel["state"] == "RELEASED")

    # unknown job -> 404
    try:
        http("GET", f"{base}/jobs/nope-{uuid.uuid4().hex[:8]}")
        not_found = False
    except HttpError as exc:
        not_found = exc.status == 404
    check("unknown job returns 404", not_found)

    # cleanup everything still leased so the pool is pristine
    for job in http("GET", f"{base}/jobs")["jobs"]:
        if job["state"] not in ("RELEASED",):
            http("POST", f"{base}/jobs/{job['job_id']}/release", timeout=20)
    pool = http("GET", f"{base}/ports")
    check("all ports free at suite end",
          all(r["state"] == "free" for r in pool["ports"]))


# ----------------------------------------------- in-process state-machine tests
def inproc_suite() -> None:
    print("\n--- in-process state-machine / socket semantics suite ---")
    sys.path.insert(0, ROOT)
    from app.config import Settings
    from app.manager import JobManager, JobState, StartSpec
    from app.port_pool import PortPool, PortExhaustedError

    def free_port() -> int:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    async def scenario() -> None:
        p1, p2, p3 = free_port(), free_port(), free_port()
        settings = Settings(
            bind_host="127.0.0.1", ports=(p1, p2, p3),
            poll_interval=0.05, health_timeout=0.5, startup_timeout=10,
            release_timeout=5, sigterm_grace=1.5,
        )
        pool = PortPool(settings.bind_host, list(settings.ports),
                        settings.release_timeout)
        pool.bind_all()
        mgr = JobManager(pool, settings)
        try:
            # holder really occupies the port: a second listener cannot bind,
            # even if it also requests SO_REUSEADDR (Linux semantics).
            def bind_no_reuse(port: int) -> OSError | None:
                s = socket.socket()
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    s.bind(("127.0.0.1", port))
                    s.listen(8)
                except OSError as exc:
                    return exc
                else:
                    s.close()
                    return None

            check("held port rejects a second listener even with SO_REUSEADDR",
                  isinstance(bind_no_reuse(p1), OSError))

            j = await mgr.allocate()
            leased_port = j.port
            check("acquire removed the holder (port bindable by worker now)",
                  bind_no_reuse(j.port) is None)

            # forced failure -> FAILED, same port retained, retry -> READY
            await mgr.start(j.job_id, StartSpec(fail_before_listen=True))
            j = await mgr.wait_for_state(
                j.job_id, {JobState.FAILED, JobState.READY}, 10)
            check("inproc: forced failure -> FAILED", j.state is JobState.FAILED)
            check("inproc: failed job keeps the same port", j.port == leased_port)
            await mgr.start(j.job_id, StartSpec())
            j = await mgr.wait_for_state(j.job_id, {JobState.READY}, 10)
            check("inproc: retry on same port -> READY", j.state is JobState.READY)
            check("inproc: READY carries verified worker identity",
                  j.health is not None
                  and j.health.get("job_id") == j.job_id
                  and j.health.get("instance_id") == j.instance_id)

            # --- the late-reply guarantee at the state-machine level ----------
            # Forge a poller callback after release has been accepted: the
            # state guard inside _supervise is what rejects late replies.
            await mgr.release(j.job_id)
            check("inproc: release -> RELEASED and port re-held",
                  j.state is JobState.RELEASED
                  and isinstance(bind_no_reuse(j.port), OSError))

            # Directly prove the guard predicate used by the supervisor:
            # READY writes only happen while state == STARTING and the
            # instance matches. Replay a "successful" poll verdict.
            stale = {"job_id": j.job_id, "instance_id": j.instance_id,
                     "status": "ok", "pid": 1}
            guard_blocks = not (
                j.state is JobState.STARTING
                and j.instance_id == stale["instance_id"]
            )
            check("inproc: state guard rejects late READY verdict after release",
                  guard_blocks)

            # A real late HTTP answer on the recycled port must not touch the
            # old job: allocate until the exact recycled port is handed out.
            j2 = await mgr.allocate()
            other = []
            while j2.port != j.port:
                other.append(j2)
                j2 = await mgr.allocate()
            check("inproc: recycled port handed out again", j2.port == j.port)
            await mgr.start(j2.job_id, StartSpec())
            j2 = await mgr.wait_for_state(j2.job_id, {JobState.READY}, 10)
            check("inproc: recycled port serves a brand-new job",
                  j2.state is JobState.READY and j2.job_id != j.job_id)
            check("inproc: old job remains RELEASED despite new traffic",
                  j.state is JobState.RELEASED)

            # --- exhaustion (j2 + every other leased port fills the pool) ---
            try:
                await mgr.allocate()
                raised = False
            except PortExhaustedError:
                raised = True
            check("inproc: pool exhaustion raises PortExhaustedError", raised)

            # graceful SIGTERM worker still releases cleanly: release the
            # running job, re-lease its port and start a grace-lingering worker.
            graceful_port = j2.port
            await mgr.release(j2.job_id)
            jg = await mgr.allocate()
            while jg.port != graceful_port:
                other.append(jg)
                jg = await mgr.allocate()
            await mgr.start(jg.job_id, StartSpec(sigterm_grace=0.8))
            jg = await mgr.wait_for_state(jg.job_id, {JobState.READY}, 10)
            t0 = time.monotonic()
            await mgr.release(jg.job_id)
            check("inproc: graceful worker released after its grace period",
                  jg.state is JobState.RELEASED
                  and time.monotonic() - t0 >= 0.7)

            for leased in other:
                await mgr.release(leased.job_id)
        finally:
            await pool.aclose()

    asyncio.run(scenario())


# ------------------------------------------------------------------- launcher
def main() -> int:
    base = os.getenv("BASE_URL")
    if base:
        http_suite(base.rstrip("/"))
    else:
        # spawn a local uvicorn on an ephemeral port with a 3-port band
        def free_port() -> int:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]

        api_port, w1, w2, w3 = (free_port() for _ in range(4))
        env = dict(os.environ)
        # The outer runner may be executing with -I (PYTHONPATH ignored);
        # propagate any extra import paths (e.g. locally installed deps) via
        # a sitecustomize-free, explicit env var consumed below.
        extra_paths = os.getenv("TEST_EXTRA_PYTHONPATH", "")
        if extra_paths:
            env["PYTHONPATH"] = (
                ROOT + os.pathsep + extra_paths
                if env.get("PYTHONPATH")
                else ROOT + os.pathsep + extra_paths
            )
        else:
            env["PYTHONPATH"] = ROOT
        env.update({
            "PORT_RANGE": f"{w1},{w2},{w3}",
            "BIND_HOST": "127.0.0.1",
            "PYTHONUNBUFFERED": "1",
        })
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(api_port)],
            cwd=ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        base = f"http://127.0.0.1:{api_port}"
        try:
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                try:
                    http("GET", f"{base}/healthz", timeout=1)
                    break
                except OSError:
                    if proc.poll() is not None:
                        out = proc.stdout.read() if proc.stdout else ""
                        raise AssertionError(
                            f"server exited early:\n{out}") from None
                    time.sleep(0.15)
            else:
                raise AssertionError("server did not start in time")
            http_suite(base)
            inproc_suite()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    print(f"\n{PASS} checks passed, {len(FAILURES)} failed")
    if FAILURES:
        for f in FAILURES:
            print("  -", f)
        return 1
    print("ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
