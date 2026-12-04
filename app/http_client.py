"""Tiny HTTP/1.1 client used to verify a worker on its leased port.

Uses asyncio.open_connection instead of a third-party HTTP library: the
allocator needs a single request (read a JSON body, optionally POST one) with
a bounded budget.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass


class HealthCheckError(Exception):
    """Connection failure, bad protocol, wrong status or unreadable body."""


@dataclass(frozen=True)
class HealthResponse:
    status: int
    body: dict[str, object]


async def _request_json(
    host: str,
    port: int,
    method: str,
    path: str,
    payload: dict[str, object] | None,
    headers: dict[str, str] | None,
    timeout: float,
) -> HealthResponse:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError, ConnectionError) as exc:
        raise HealthCheckError(f"connect failed: {exc}") from exc

    body_bytes = b""
    if payload is not None:
        body_bytes = json.dumps(payload).encode()
    try:
        lines = [
            f"{method} {path} HTTP/1.1",
            f"Host: {host}:{port}",
            "Connection: close",
        ]
        if payload is not None:
            lines.append("Content-Type: application/json")
            lines.append(f"Content-Length: {len(body_bytes)}")
        for name, value in (headers or {}).items():
            lines.append(f"{name}: {value}")
        request = "\r\n".join(lines) + "\r\n\r\n"
        writer.write(request.encode() + body_bytes)
        await writer.drain()
        try:
            raw = await asyncio.wait_for(reader.read(), timeout=timeout)
        except (asyncio.TimeoutError, OSError) as exc:
            raise HealthCheckError(f"read failed: {exc}") from exc
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass

    if not raw:
        raise HealthCheckError("empty response")
    head, _, body = raw.partition(b"\r\n\r\n")
    status_line = head.split(b"\r\n")[0].decode("ascii", "replace").split(" ", 2)
    if len(status_line) < 2 or not status_line[1].isdigit():
        raise HealthCheckError("malformed status line")
    status_code = int(status_line[1])
    try:
        parsed = json.loads(body.decode("utf-8")) if body else {}
    except (ValueError, UnicodeDecodeError) as exc:
        raise HealthCheckError(f"body is not JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise HealthCheckError("body is not a JSON object")
    return HealthResponse(status=status_code, body=parsed)


async def get_json(
    host: str,
    port: int,
    path: str,
    timeout: float,
    headers: dict[str, str] | None = None,
) -> HealthResponse:
    return await _request_json(host, port, "GET", path, None, headers, timeout)


async def post_json(
    host: str,
    port: int,
    path: str,
    payload: dict[str, object],
    timeout: float,
    headers: dict[str, str] | None = None,
) -> HealthResponse:
    return await _request_json(host, port, "POST", path, payload, headers, timeout)
