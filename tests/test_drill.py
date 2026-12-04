#!/usr/bin/env python3
"""Drill ("stall the sample route") end-to-end tests.

Stdlib-only; spawns a local uvicorn + worker over real loopback sockets.

* against a running service:
    BASE_URL=http://127.0.0.1:8000 python3 -I tests/test_drill.py
  (the test then reads /ports to learn the probe host; it needs to be able to
  reach the leased ports, i.e. run inside the container or via the
  hostports compose overlay)

Verified behaviours:
  1. /drill/sample sends headers + a first body segment, then waits.
  2. Opening a drill with max_stalled=N lets exactly N responses stall.
  3. A (N+1)-th sample request is answered in full immediately, and /health
     keeps answering while N responses are stalled.
  4. A timed-out client that closes its connection frees a slot for the next
     request.
  5. Releasing the drill completes the still-open bodies on their original
     connection; new requests get the whole body straight away.
  6. After /release (or after an instance is replaced) drill control requests
     naming the old instance are rejected.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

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


class HttpError(Exception):
    def __init__(self, status: int, body: bytes):
        super().__init__(f"HTTP {status}: {body[:200]!r}")
        self.status = status
        self.body = body


def http(method: str, url: str, payload: dict | None = None,
         timeout: float = 35.0) -> dict:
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


def drill_status(base: str, job_id: str, instance_id: str) -> dict:
    return http("GET", f"{base}/jobs/{job_id}/drill?instance_id={instance_id}")


def wait_for(predicate, timeout: float, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


# ------------------------------------------------- raw HTTP streaming client
class StreamingClient:
    """One TCP connection; records the first segment and the eventual tail."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.sock: socket.socket | None = None
        self.first = b""
        self.tail = b""
        self.status = ""
        self.closed = False

    def connect(self) -> None:
        self.sock = socket.create_connection((self.host, self.port), timeout=10)
        self.sock.sendall(
            b"GET /drill/sample HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
        )

    def read_headers_and_first(self, timeout: float = 5.0) -> None:
        assert self.sock is not None
        self.sock.settimeout(timeout)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                self.closed = True
                return
            buf += chunk
        head, _, rest = buf.partition(b"\r\n\r\n")
        self.status = head.split(b"\r\n", 1)[0].decode("ascii", "replace")
        # First chunked segment: <hex len>\r\n<data>\r\n
        while b"\r\n" not in rest:
            chunk = self.sock.recv(4096)
            if not chunk:
                self.closed = True
                return
            rest += chunk
        len_line, _, data = rest.partition(b"\r\n")
        size = int(len_line, 16)
        while len(data) < size:
            chunk = self.sock.recv(4096)
            if not chunk:
                self.closed = True
                return
            data += chunk
        self.first = data[:size]

    def read_tail(self, timeout: float = 10.0) -> bool:
        """Read until the terminating chunk; return True when the body closed."""
        assert self.sock is not None
        self.sock.settimeout(timeout)
        rest = b""
        try:
            while True:
                chunk = self.sock.recv(4096)
                if not chunk:
                    break
                rest += chunk
                if b"\r\n0\r\n\r\n" in rest or rest.endswith(b"0\r\n\r\n"):
                    break
        except socket.timeout:
            return False
        finally:
            self.sock.close()
            self.sock = None
        self.tail = rest
        return b"0\r\n\r\n" in rest

    def abort(self) -> None:
        """Simulate a timed-out CI client: close without reading further."""
        if self.sock is not None:
            self.sock.close()
            self.sock = None


def read_full(host: str, port: int, timeout: float = 5.0) -> bytes:
    """Read one complete non-drill-style response until the server closes."""
    c = StreamingClient(host, port)
    c.connect()
    c.sock.settimeout(timeout)
    chunks = []
    try:
        while True:
            chunk = c.sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    except socket.timeout:
        pass
    finally:
        c.sock.close()
        c.sock = None
    return b"".join(chunks)


# ====================================================================== suite
def drill_suite(base: str) -> None:
    print("\n--- drill end-to-end suite ---")
    pool_host = http("GET", f"{base}/ports")["host"]

    job = http("POST", f"{base}/jobs/allocate")
    started = http("POST", f"{base}/jobs/{job['job_id']}/start",
                   {"wait": True, "wait_timeout": 15})
    check("worker READY before drilling", started["state"] == "READY", str(started))
    jid, inst, port = job["job_id"], started["instance_id"], job["port"]

    # 0. no drill: the sample route answers completely right away ----------
    t0 = time.monotonic()
    raw = read_full(pool_host, port)
    check("sample route without drill returns the complete body",
          raw.startswith(b"HTTP/1.1 200") and b"END" in raw
          and time.monotonic() - t0 < 1.0,
          raw[:120].decode("latin-1"))

    # 1. open drill, cap = 2 ----------------------------------------------
    opened = http("POST", f"{base}/jobs/{jid}/drill/open",
                  {"instance_id": inst, "max_stalled": 2})
    check("drill open accepted with max_stalled=2",
          opened.get("max_stalled") == 2 and opened.get("active") is True, str(opened))

    stalled = []
    for _ in range(2):
        c = StreamingClient(pool_host, port)
        c.connect()
        c.read_headers_and_first(timeout=5)
        check("sample sends headers + first segment then waits",
              c.status.startswith("HTTP/1.1 200") and b"first-segment" in c.first
              and c.sock is not None, f"{c.status} first={c.first!r}")
        stalled.append(c)

    check("status reports 2 responses that sent a first segment and still wait",
          wait_for(lambda: drill_status(base, jid, inst).get("stalled") == 2, 2.0),
          str(drill_status(base, jid, inst)))
    st = drill_status(base, jid, inst)
    check("status also reports slots_in_use == 2", st.get("slots_in_use") == 2, str(st))

    # 2. third request exceeds the cap -> answered in full immediately ------
    t0 = time.monotonic()
    raw3 = read_full(pool_host, port, timeout=3)
    check("request beyond the stall cap gets the full body immediately",
          b"DRILL-SAMPLE END" in raw3 and time.monotonic() - t0 < 1.0,
          raw3[:120].decode("latin-1"))

    # 3. health check keeps answering while responses are stalled -----------
    t0 = time.monotonic()
    health = http("GET", f"http://{pool_host}:{port}/health", timeout=3)
    check("health check answers normally while 2 responses are stalled",
          health.get("status") == "ok" and health.get("instance_id") == inst
          and time.monotonic() - t0 < 1.0, str(health))

    # 4. timeout/disconnect frees a slot ------------------------------------
    stalled[0].abort()
    check("slot freed after a stalled client closes (stalled back to 1)",
          wait_for(lambda: drill_status(base, jid, inst).get("stalled") == 1, 3.0),
          str(drill_status(base, jid, inst)))
    # and the freed slot can actually be used by a new sample request
    c_new = StreamingClient(pool_host, port)
    c_new.connect()
    c_new.read_headers_and_first(timeout=5)
    check("next request takes the freed slot and stalls (not bypassed)",
          c_new.status.startswith("HTTP/1.1 200")
          and b"first-segment" in c_new.first
          and c_new.sock is not None, f"{c_new.status} {c_new.first!r}")
    check("stalled back to 2 after the new request takes the slot",
          wait_for(lambda: drill_status(base, jid, inst).get("stalled") == 2, 2.0),
          str(drill_status(base, jid, inst)))
    stalled = [stalled[1], c_new]

    # 5. release: stalled bodies complete on the same connection ------------
    t0 = time.monotonic()
    released = http("POST", f"{base}/jobs/{jid}/drill/release",
                    {"instance_id": inst})
    check("drill release accepted", released.get("was_active") is True, str(released))
    tails_ok = True
    for c in stalled:
        ok = c.read_tail(timeout=5)
        tails_ok = tails_ok and ok and b"DRILL-SAMPLE END" in c.tail
    check("both stalled responses receive the remaining body on the original "
          "connection after release", tails_ok
          and time.monotonic() - t0 < 3.0,
          f"tail0={stalled[0].tail[:60]!r} tail1={stalled[1].tail[:60]!r}")

    check("status after release: not active, 0 stalled",
          wait_for(lambda: (lambda s: s.get("active") is False
                            and s.get("stalled") == 0)(drill_status(base, jid, inst)),
                   2.0), str(drill_status(base, jid, inst)))

    # 6. new requests after release are answered in full --------------------
    raw_after = read_full(pool_host, port, timeout=3)
    check("after release a new sample request gets the whole body at once",
          b"DRILL-SAMPLE END" in raw_after, raw_after[:120].decode("latin-1"))

    # 7. stale instances are rejected --------------------------------------
    bogus = uuid.uuid4().hex[:12]
    try:
        http("POST", f"{base}/jobs/{jid}/drill/open",
             {"instance_id": bogus, "max_stalled": 1})
        stale_open_err = None
    except HttpError as exc:
        stale_open_err = exc.status
    check("drill open with a wrong instance id -> 409", stale_open_err == 409,
          str(stale_open_err))

    try:
        http("GET", f"{base}/jobs/{jid}/drill?instance_id={bogus}")
        stale_get_err = None
    except HttpError as exc:
        stale_get_err = exc.status
    check("drill status with a wrong instance id -> 409", stale_get_err == 409)

    # 8. after job release the old instance control request errors ----------
    hrel = http("POST", f"{base}/jobs/{jid}/release", timeout=20)
    check("job released after drill flow", hrel["state"] == "RELEASED", str(hrel))
    for path, method, payload in (
        (f"/jobs/{jid}/drill?instance_id={inst}", "GET", None),
        (f"/jobs/{jid}/drill/open", "POST", {"instance_id": inst, "max_stalled": 1}),
        (f"/jobs/{jid}/drill/release", "POST", {"instance_id": inst}),
    ):
        try:
            if method == "GET":
                http("GET", base + path)
            else:
                http("POST", base + path, payload)
            status = 200
        except HttpError as exc:
            status = exc.status
        check(f"control request for released instance errors ({path.split('?')[0]})",
              status == 409, f"got {status}")

    # 9. a replaced instance rejects the old instance id ---------------------
    job3 = http("POST", f"{base}/jobs/allocate")
    try:
        http("POST", f"{base}/jobs/{job3['job_id']}/start",
             {"fail_before_listen": True, "wait": True, "wait_timeout": 10})
    except HttpError:
        pass
    failed = http("GET", f"{base}/jobs/{job3['job_id']}")
    check("replacement fixture FAILED with instance A",
          failed["state"] == "FAILED", str(failed))
    old_inst = failed["instance_id"]
    second = http("POST", f"{base}/jobs/{job3['job_id']}/start",
                  {"wait": True, "wait_timeout": 10})
    check("retry produced a new instance id",
          second["state"] == "READY" and second["instance_id"] != old_inst,
          str(second))
    try:
        http("POST", f"{base}/jobs/{job3['job_id']}/drill/open",
             {"instance_id": old_inst, "max_stalled": 1})
        replaced_err = None
    except HttpError as exc:
        replaced_err = exc.status
    check("control request naming the replaced instance -> 409",
          replaced_err == 409, str(replaced_err))
    # the current instance still works
    ok = http("POST", f"{base}/jobs/{job3['job_id']}/drill/open",
              {"instance_id": second["instance_id"], "max_stalled": 1})
    check("control request for the current instance still accepted",
          ok.get("active") is True, str(ok))
    http("POST", f"{base}/jobs/{job3['job_id']}/drill/release",
         {"instance_id": second["instance_id"]})

    http("POST", f"{base}/jobs/{job3['job_id']}/release", timeout=20)

    # 10. releasing a job mid-drill flushes the stalled bodies -------------
    job4 = http("POST", f"{base}/jobs/allocate")
    start4 = http("POST", f"{base}/jobs/{job4['job_id']}/start",
                  {"wait": True, "wait_timeout": 10})
    http("POST", f"{base}/jobs/{job4['job_id']}/drill/open",
         {"instance_id": start4["instance_id"], "max_stalled": 1})
    mid = StreamingClient(pool_host, job4["port"])
    mid.connect()
    mid.read_headers_and_first(timeout=5)
    check("mid-drill fixture: one response stalled",
          wait_for(lambda: drill_status(base, job4["job_id"],
                                        start4["instance_id"]).get("stalled") == 1,
                   2.0))
    http("POST", f"{base}/jobs/{job4['job_id']}/release", timeout=20)
    check("job release ends the drill and the stalled body still completes",
          mid.read_tail(timeout=5) and b"DRILL-SAMPLE END" in mid.tail,
          f"tail={mid.tail[:60]!r}")

    # cleanup any leftovers
    for j in http("GET", f"{base}/jobs")["jobs"]:
        if j["state"] != "RELEASED":
            http("POST", f"{base}/jobs/{j['job_id']}/release", timeout=20)


# ------------------------------------------------------------------- launcher
def main() -> int:
    base = os.getenv("BASE_URL")
    if base:
        drill_suite(base.rstrip("/"))
    else:
        def free_port() -> int:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]

        api_port, w1, w2 = (free_port() for _ in range(3))
        env = dict(os.environ)
        extra = os.getenv("TEST_EXTRA_PYTHONPATH", "")
        env["PYTHONPATH"] = ROOT + (os.pathsep + extra if extra else "")
        env.update({
            "PORT_RANGE": f"{w1},{w2}",
            "BIND_HOST": "127.0.0.1",
            "PYTHONUNBUFFERED": "1",
        })
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(api_port)],
            cwd=ROOT, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True,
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
                        raise AssertionError(f"server exited early:\n{out}")
                    time.sleep(0.15)
            else:
                raise AssertionError("server did not start in time")
            drill_suite(base)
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
    print("ALL DRILL TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
