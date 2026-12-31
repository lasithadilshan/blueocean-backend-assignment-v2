"""BOSP/1 length-prefixed JSON framing (4-byte big-endian uint32 + UTF-8 JSON body)."""

from __future__ import annotations

import json
from typing import Any

HEADER_SIZE = 4
MAX_FRAME_SIZE = 65_536


class FrameProtocolError(ValueError):
    """Raised when a frame violates BOSP/1 framing or JSON rules."""


def encode_frame(obj: dict[str, Any]) -> bytes:
    body = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    if len(body) > MAX_FRAME_SIZE:
        raise FrameProtocolError(f"outbound frame too large: {len(body)} > {MAX_FRAME_SIZE}")
    return len(body).to_bytes(HEADER_SIZE, "big") + body


class FrameDecoder:
    """Incremental TCP byte-stream decoder for BOSP/1 frames.

    Handles arbitrary splits (including mid-header), coalesced frames, and
    discards partial bytes cleanly via reset() on reconnect.
    """

    def __init__(self) -> None:
        self._buf = bytearray()
        self._expected_len: int | None = None

    def reset(self) -> None:
        self._buf.clear()
        self._expected_len = None

    @property
    def buffered_bytes(self) -> int:
        return len(self._buf)

    def feed(self, chunk: bytes) -> list[dict[str, Any]]:
        if chunk:
            self._buf.extend(chunk)
        frames: list[dict[str, Any]] = []
        while True:
            if self._expected_len is None:
                if len(self._buf) < HEADER_SIZE:
                    break
                length = int.from_bytes(self._buf[:HEADER_SIZE], "big")
                if length <= 0 or length > MAX_FRAME_SIZE:
                    raise FrameProtocolError(f"invalid frame length: {length}")
                del self._buf[:HEADER_SIZE]
                self._expected_len = length
            if len(self._buf) < self._expected_len:
                break
            raw = bytes(self._buf[: self._expected_len])
            del self._buf[: self._expected_len]
            self._expected_len = None
            try:
                obj = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise FrameProtocolError(f"malformed JSON frame: {exc}") from exc
            if not isinstance(obj, dict) or "type" not in obj:
                raise FrameProtocolError("frame body must be a JSON object with 'type'")
            frames.append(obj)
        return frames
