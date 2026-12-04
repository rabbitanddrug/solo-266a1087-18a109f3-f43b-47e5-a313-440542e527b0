"""Tiny HTTP/1.1 client used to verify a worker on its leased port.

Uses asyncio.open_connection instead of a third-party HTTP library: the
allocator only needs a single GET /health call with a JSON body.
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


async def get_json(
    host: str, port: int, path: str, timeout: float
) -> HealthResponse:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError, ConnectionError) as exc:
        raise HealthCheckError(f"connect failed: {exc}") from exc

    try:
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Connection: close\r\n"
            "\r\n"
        )
        writer.write(request.encode())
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
    head, _, body_bytes = raw.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status_line = lines[0].decode("ascii", "replace").split(" ", 2)
    if len(status_line) < 2 or not status_line[1].isdigit():
        raise HealthCheckError("malformed status line")
    status_code = int(status_line[1])
    try:
        body = json.loads(body_bytes.decode("utf-8")) if body_bytes else {}
    except (ValueError, UnicodeDecodeError) as exc:
        raise HealthCheckError(f"body is not JSON: {exc}") from exc
    return HealthResponse(status=status_code, body=body)
