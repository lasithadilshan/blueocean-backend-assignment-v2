"""Lightweight asyncio HTTP server for /healthz, /readyz, and /metrics."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

log = logging.getLogger("health")

CheckFn = Callable[[], Awaitable[tuple[bool, str]]]


class OpsServer:
    def __init__(self, port: int, ready_checks: dict[str, CheckFn] | None = None) -> None:
        self.port = port
        self.ready_checks: dict[str, CheckFn] = ready_checks or {}
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "0.0.0.0", self.port)
        log.info("ops server listening on :%d", self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=3.0)
            while True:
                hdr = await asyncio.wait_for(reader.readline(), timeout=3.0)
                if hdr in (b"\r\n", b"\n", b""):
                    break
            parts = line.decode("ascii", errors="replace").split()
            path = parts[1].split("?", 1)[0] if len(parts) >= 2 else "/"

            if path == "/healthz":
                body = json.dumps({"status": "ok"}).encode()
                await self._write_response(writer, 200, "application/json", body)
            elif path == "/readyz":
                results: dict[str, str] = {}
                ok = True
                for name, fn in self.ready_checks.items():
                    try:
                        check_ok, detail = await asyncio.wait_for(fn(), timeout=2.0)
                    except Exception as exc:
                        check_ok, detail = False, repr(exc)
                    results[name] = detail
                    ok = ok and check_ok
                status = 200 if ok else 503
                body = json.dumps({"ready": ok, "checks": results}).encode()
                await self._write_response(writer, status, "application/json", body)
            elif path == "/metrics":
                body = generate_latest()
                await self._write_response(writer, 200, CONTENT_TYPE_LATEST, body)
            else:
                body = b'{"error":"not_found"}'
                await self._write_response(writer, 404, "application/json", body)
        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    @staticmethod
    async def _write_response(
        writer: asyncio.StreamWriter, status: int, content_type: str, body: bytes
    ) -> None:
        reason = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}.get(status, "OK")
        header = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
        writer.write(header + body)
        await writer.drain()
