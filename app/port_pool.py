"""Loopback port pool.

A port is *physically* reserved by holding a bound (and listening) socket on
it for as long as the pool owns it.  When a job takes the port, the held
socket is released so the supervised test process can bind it; the port only
returns to the free pool after the old process is gone and a fresh holder
socket has been bound successfully — this is the "port can be re-bound"
confirmation used by the release flow.
"""
from __future__ import annotations

import asyncio
import errno
import socket


class PortExhaustedError(Exception):
    """All configured ports are currently leased."""


class PortRebindError(Exception):
    """The port could not be re-bound within the timeout during release."""


class PortPool:
    def __init__(self, host: str, ports: list[int], rebind_timeout: float):
        self._host = host
        self._ports = list(ports)
        self._rebind_timeout = rebind_timeout
        # Port -> holder socket. Every configured port is held from startup.
        self._holders: dict[int, socket.socket] = {}
        # Ordered free list (config order; returned ports appended at the end)
        # so allocation behaviour stays deterministic for CI clients.
        self._free: list[int] = []
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ setup
    def bind_all(self) -> None:
        """Bind a holder socket for every configured port at startup."""
        for port in self._ports:
            sock = self._open_holder(port)
            self._holders[port] = sock
            self._free.append(port)
            print(f"[pool] holding {self._host}:{port}", flush=True)

    async def aclose(self) -> None:
        for sock in list(self._holders.values()):
            await _close_in_thread(sock)
        self._holders.clear()
        self._free.clear()

    # ------------------------------------------------------------- allocation
    async def acquire(self) -> int:
        """Hand out a free port.

        The holder socket is closed *before* returning, i.e. the port is free
        for the test process immediately. The pool still tracks it as leased,
        so no other job can receive the same port.
        """
        async with self._lock:
            if not self._free:
                raise PortExhaustedError("no free ports available")
            port = self._free.pop(0)
            holder = self._holders.pop(port)
            await _close_in_thread(holder)
            return port

    async def rebind_and_return(self, port: int) -> None:
        """Wait until the port can be re-bound, then hold it and mark free.

        Probes reuse :meth:`_open_holder`, i.e. SO_REUSEADDR binds that on
        Linux still fail with EADDRINUSE while any listener is alive, but
        succeed as soon as the old listener closes — ignoring unrelated
        TIME_WAIT sockets left by health-check connections.
        """
        async with self._lock:
            if port in self._holders:
                return
            deadline = asyncio.get_running_loop().time() + self._rebind_timeout
            attempt = 0
            while True:
                attempt += 1
                try:
                    sock = self._open_holder(port)
                except OSError as exc:
                    if exc.errno not in (errno.EADDRINUSE, errno.EACCES):
                        raise
                    if asyncio.get_running_loop().time() >= deadline:
                        raise PortRebindError(
                            f"port {port} still not re-bindable after "
                            f"{self._rebind_timeout:.1f}s ({attempt} probes)"
                        ) from exc
                    await asyncio.sleep(0.05)
                else:
                    self._holders[port] = sock
                    self._free.append(port)
                    print(
                        f"[pool] port {port} re-bound and returned "
                        f"after {attempt} probe(s)",
                        flush=True,
                    )
                    return

    # ---------------------------------------------------------------- helpers
    def _open_holder(self, port: int) -> socket.socket:
        """Bind and listen on the port.

        SO_REUSEADDR is set on purpose:

        * it lets a fresh holder bind once the old listener is gone even when
          closed health-check connections are still in TIME_WAIT (they last
          ~60s on Linux); the allocator's job is to wait for process exit, not
          to idle out the kernel's TIME_WAIT timer;
        * it does NOT weaken the occupancy guarantee: on Linux two *listening*
          sockets cannot share a port even when both set SO_REUSEADDR
          (verified), so while the holder is alive no other process can bind.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((self._host, port))
            sock.listen(128)
            # Keep the queue drained; late/early TCP connects are accepted and
            # immediately closed so clients fail fast instead of hanging.
            # The socket stays blocking: add_reader is level-triggered and
            # only fires when accept() can complete without blocking.
            _register_holder_drain(sock)
        except OSError:
            sock.close()
            raise
        return sock

    # --------------------------------------------------------------- snapshot
    def snapshot(self) -> list[dict[str, object]]:
        free = set(self._free)
        return [
            {"port": p, "state": "free" if p in free else "leased"}
            for p in self._ports
        ]

    @property
    def host(self) -> str:
        return self._host


# --------------------------------------------------------------------- utils
def _register_holder_drain(sock: socket.socket) -> None:
    """Accept-and-drop any TCP connections that arrive while the port is held."""
    loop = asyncio.get_running_loop()

    def _drain(  # pragma: no cover - exercised by integration tests
        _sock: socket.socket,
    ) -> None:
        try:
            conn, _ = _sock.accept()
        except (BlockingIOError, InterruptedError, OSError):
            return
        conn.close()

    loop.add_reader(sock.fileno(), _drain, sock)


async def _close_in_thread(sock: socket.socket) -> None:
    loop = asyncio.get_running_loop()
    try:
        loop.remove_reader(sock.fileno())
    except (NotImplementedError, OSError):  # pragma: no cover
        pass
    await loop.run_in_executor(None, sock.close)
