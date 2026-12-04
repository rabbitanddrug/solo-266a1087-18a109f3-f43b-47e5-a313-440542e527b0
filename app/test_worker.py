"""Configurable test HTTP process used as the "integration test service".

It is intentionally stdlib-only so it can run anywhere without the API
service's dependencies. Behaviour is fully controlled by CLI flags so the
allocator (and the test suite) can exercise slow starts, forced failures and
SIGTERM-resistant processes.

Endpoints:
  GET  /health        -> 200 JSON identifying *this* process and its job
  GET  /              -> same payload, human friendly
  GET  /drill/sample  -> streaming sample route (see "drill" below)
  POST /drill/open    -> start a drill with a cap on simultaneously stalled
                         responses (headers X-Job-Id / X-Instance-Id required)
  GET  /drill/status  -> drill snapshot: how many responses have sent their
                         first segment and are still waiting for release
  POST /drill/release -> end the drill: every stalled connection completes its
                         body on the *same* connection, later requests answer
                         in full immediately

Drill sample route:
  With no drill active, ``/drill/sample`` returns its complete body.
  While a drill is active, the route sends the response headers plus the first
  segment of the body (HTTP/1.1 chunked) and then waits for release.
  At most ``max_stalled`` responses may wait at the same time; requests made
  beyond that cap are served the complete body immediately.  If a waiting
  client closes/times out, its slot is freed for the next request.
  ``/health`` is never affected by a drill (a ThreadingHTTPServer serves every
  connection on its own thread).

The server prints a structured "WORKER_LISTENING ..." line to stderr once it
has bound the port, which the allocator uses for diagnostics.
"""
from __future__ import annotations

import argparse
import json
import os
import select
import signal
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ------------------------------------------------------------------ drill body
# The first (small) segment is deliberately sent before any waiting starts; the
# rest of the body proves the same connection can still deliver after release.
FIRST_SEGMENT = b"DRILL-SAMPLE first-segment\n"
LAST_SEGMENT = b"DRILL-SAMPLE END\n"
_PADDING = b"".join(b"sample payload line %04d\n" % i for i in range(64))
FULL_BODY = FIRST_SEGMENT + _PADDING + LAST_SEGMENT


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="slow/failing test HTTP worker")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--job-id", required=True)
    p.add_argument("--instance-id", required=True)
    p.add_argument(
        "--startup-delay",
        type=float,
        default=0.0,
        help="seconds to sleep before binding the port (slow start)",
    )
    p.add_argument(
        "--fail-before-listen",
        action="store_true",
        help="exit non-zero after the startup delay without ever binding",
    )
    p.add_argument(
        "--no-reuseaddr",
        action="store_true",
        help="do not set SO_REUSEADDR on the listener (default: set)",
    )
    p.add_argument(
        "--ignore-sigterm",
        action="store_true",
        help="ignore SIGTERM so the allocator must escalate to SIGKILL",
    )
    p.add_argument(
        "--sigterm-grace",
        type=float,
        default=0.0,
        help="seconds to keep running after SIGTERM before exiting",
    )
    return p.parse_args(argv)


class DrillState:
    """Thread-safe drill bookkeeping shared by every request handler."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.active = False
        self.max_stalled = 0
        # Responses currently holding a stall slot (reserved, possibly already
        # waiting) and responses that have actually sent their first segment.
        self.slots_in_use = 0
        self.stalled = 0
        self.completed = 0
        self.bypassed = 0
        self.release_event = threading.Event()

    def open(self, max_stalled: int) -> bool:
        with self._lock:
            if self.active:
                return False
            self.active = True
            self.max_stalled = max_stalled
            self.stalled = 0
            self.completed = 0
            self.bypassed = 0
            self.release_event = threading.Event()
            return True

    def reserve(self) -> tuple[str, threading.Event | None]:
        """Try to take a stall slot; returns (outcome, release_event)."""
        with self._lock:
            if not self.active:
                return "inactive", None
            if self.slots_in_use >= self.max_stalled:
                self.bypassed += 1
                return "bypassed", None
            self.slots_in_use += 1
            return "reserved", self.release_event

    def first_segment_sent(self) -> None:
        with self._lock:
            self.stalled += 1

    def finish(self, first_sent: bool, completed: bool) -> None:
        with self._lock:
            self.slots_in_use -= 1
            if first_sent:
                self.stalled -= 1
            if completed:
                self.completed += 1

    def release(self) -> bool:
        with self._lock:
            was_active = self.active
            self.active = False
            event = self.release_event
        event.set()
        return was_active

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "active": self.active,
                "max_stalled": self.max_stalled if self.max_stalled else None,
                "stalled": self.stalled,
                "slots_in_use": self.slots_in_use,
                "completed": self.completed,
                "bypassed": self.bypassed,
            }


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    job_id = ""
    instance_id = ""
    drill = DrillState()

    # ------------------------------------------------------------- responses
    def send_json(self, status: int, obj: dict[str, object]) -> None:
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        self.wfile.write(body)

    def send_full_body(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(FULL_BODY)))
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        self.wfile.write(FULL_BODY)

    # --------------------------------------------------------------- routing
    def do_GET(self) -> None:  # noqa: N802 - http.server API
        path = self.path.split("?", 1)[0]
        if path in ("/health", "/"):
            self._send_health()
        elif path == "/drill/sample":
            self._handle_sample()
        elif path in ("/drill/status", "/drill"):
            if not self._control_identity_ok():
                return
            self.send_json(200, self.drill.snapshot())
        else:
            self.send_json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        path = self.path.split("?", 1)[0]
        if path not in ("/drill/open", "/drill/release"):
            self.send_json(404, {"error": "not found"})
            return
        if not self._control_identity_ok():
            return
        if path == "/drill/open":
            payload = self._read_json_body()
            if payload is None:
                return
            max_stalled = payload.get("max_stalled")
            if not isinstance(max_stalled, int) or isinstance(max_stalled, bool) \
                    or not 1 <= max_stalled <= 1000:
                self.send_json(
                    400, {"error": "max_stalled must be an integer in 1..1000"}
                )
                return
            if not self.drill.open(max_stalled):
                self.send_json(409, {"error": "drill already active"})
                return
            sys.stderr.write(
                f"[worker pid={os.getpid()} job={self.job_id}] drill opened "
                f"max_stalled={max_stalled}\n"
            )
            sys.stderr.flush()
            self.send_json(200, self.drill.snapshot())
        else:  # /drill/release
            was_active = self.drill.release()
            sys.stderr.write(
                f"[worker pid={os.getpid()} job={self.job_id}] drill released "
                f"(was_active={was_active}); stalled responses finishing\n"
            )
            sys.stderr.flush()
            started = self.drill.snapshot()
            started["was_active"] = was_active
            self.send_json(200, started)

    # ------------------------------------------------------------ drill body
    def _handle_sample(self) -> None:
        outcome, event = self.drill.reserve()
        if outcome == "inactive":
            self.send_full_body()
            return
        if outcome == "bypassed":
            # The stall budget is full: answer completely and immediately.
            sys.stderr.write(
                f"[worker pid={os.getpid()} job={self.job_id}] sample: stall cap "
                f"reached, answering in full\n"
            )
            sys.stderr.flush()
            self.send_full_body()
            return

        first_sent = False
        completed = False
        try:
            # Headers + first segment are sent before waiting for release.
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Transfer-Encoding", "chunked")
            self.send_header("Connection", "close")
            self.close_connection = True
            self.end_headers()
            self._write_chunk(FIRST_SEGMENT)
            self.wfile.flush()
            first_sent = True
            self.drill.first_segment_sent()
            sys.stderr.write(
                f"[worker pid={os.getpid()} job={self.job_id}] sample: first "
                f"segment sent, waiting for release\n"
            )
            sys.stderr.flush()

            released = self._wait_for_release(event)
            if released:
                self._write_chunk(_PADDING + LAST_SEGMENT)
                self.wfile.write(b"0\r\n\r\n")
                self.wfile.flush()
                completed = True
                sys.stderr.write(
                    f"[worker pid={os.getpid()} job={self.job_id}] sample: "
                    f"release honoured, body completed\n"
                )
            else:
                sys.stderr.write(
                    f"[worker pid={os.getpid()} job={self.job_id}] sample: "
                    f"client disconnected, slot freed\n"
                )
            sys.stderr.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            # Client went away between the first segment and release.
            sys.stderr.write(
                f"[worker pid={os.getpid()} job={self.job_id}] sample: "
                f"connection lost while stalled, slot freed\n"
            )
            sys.stderr.flush()
        finally:
            self.drill.finish(first_sent, completed)

    def _write_chunk(self, data: bytes) -> None:
        self.wfile.write(b"%x\r\n" % len(data))
        self.wfile.write(data)
        self.wfile.write(b"\r\n")

    def _wait_for_release(self, event: threading.Event | None) -> bool:
        """Wait until release; return False if the client closed the connection.

        Polling the socket with select() notices a timed-out client that
        closed its end without us having to write anything to it.
        """
        assert event is not None
        while True:
            if event.is_set():
                return True
            try:
                readable, _, _ = select.select([self.connection], [], [], 0.1)
            except (OSError, ValueError):
                return False
            if not readable:
                continue
            try:
                # Peek so an unexpected byte is not consumed; EOF means closed.
                data = self.connection.recv(1, socket.MSG_PEEK)
            except (OSError, ValueError):
                return False
            if not data:
                return False

    # --------------------------------------------------------------- control
    def _control_identity_ok(self) -> bool:
        """Control requests are only honoured for this exact job + instance."""
        job = self.headers.get("X-Job-Id")
        instance = self.headers.get("X-Instance-Id")
        if job == self.job_id and instance == self.instance_id:
            return True
        self.send_json(
            409,
            {
                "error": "stale instance",
                "expected_job_id": self.job_id,
                "expected_instance_id": self.instance_id,
                "got_job_id": job,
                "got_instance_id": instance,
            },
        )
        return False

    def _read_json_body(self) -> dict[str, object] | None:
        raw_len = self.headers.get("Content-Length", "0") or "0"
        try:
            length = int(raw_len)
        except ValueError:
            length = 0
        raw = self.rfile.read(length) if length > 0 else b""
        if not raw:
            return {}
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            self.send_json(400, {"error": "body is not valid JSON"})
            return None
        if not isinstance(obj, dict):
            self.send_json(400, {"error": "body must be a JSON object"})
            return None
        return obj

    # ---------------------------------------------------------------- health
    def _send_health(self) -> None:
        payload = {
            "status": "ok",
            "job_id": self.job_id,
            "instance_id": self.instance_id,
            "pid": os.getpid(),
            "drill_active": self.drill.active,
        }
        self.send_json(200, payload)

    def log_message(self, fmt: str, *args: object) -> None:
        # Keep stderr clean; the allocator parses its own markers.
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={self.job_id}] " + fmt % args + "\n"
        )
        sys.stderr.flush()


class _DrillHTTPServer(ThreadingHTTPServer):
    daemon_threads = True  # a stalled handler must never block process exit
    allow_reuse_address = True
    request_queue_size = 128


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.ignore_sigterm:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    elif args.sigterm_grace > 0:
        def _graceful(_signum: int, _frame: object) -> None:
            sys.stderr.write(
                f"[worker pid={os.getpid()}] SIGTERM received, "
                f"exiting in {args.sigterm_grace:.1f}s\n"
            )
            sys.stderr.flush()
            # The default SIGTERM disposition is restored by the handler
            # returning; this sleep makes the process linger for the grace
            # period before that happens.
            time.sleep(args.sigterm_grace)
            sys.exit(0)

        signal.signal(signal.SIGTERM, _graceful)

    if args.startup_delay > 0:
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] "
            f"sleeping {args.startup_delay:.2f}s before bind\n"
        )
        sys.stderr.flush()
        time.sleep(args.startup_delay)

    if args.fail_before_listen:
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] "
            f"forced failure before listen\n"
        )
        sys.stderr.flush()
        return 2

    server = _DrillHTTPServer((args.host, args.port), _Handler)
    if args.no_reuseaddr:
        server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 0)
    _Handler.job_id = args.job_id
    _Handler.instance_id = args.instance_id
    _Handler.drill = DrillState()

    sys.stderr.write(
        f"WORKER_LISTENING job_id={args.job_id} instance_id={args.instance_id} "
        f"pid={os.getpid()} host={args.host} port={args.port}\n"
    )
    sys.stderr.flush()
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        sys.stderr.write(
            f"[worker pid={os.getpid()} job={args.job_id}] stopped\n"
        )
        sys.stderr.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
