"""Unit tests for BOSP/1 length-prefixed JSON framing."""

from __future__ import annotations

import pytest

from services.reader.framing import MAX_FRAME_SIZE, FrameDecoder, FrameProtocolError, encode_frame


def test_split_at_every_byte_boundary() -> None:
    msg = {"type": "DATA", "channel": "M-0001", "seq": 42, "event": {"amount_minor": 12345}}
    raw = encode_frame(msg)
    for split in range(1, len(raw)):
        dec = FrameDecoder()
        assert dec.feed(raw[:split]) == []
        assert dec.buffered_bytes > 0 or dec._expected_len is not None
        assert dec.feed(raw[split:]) == [msg]
        assert dec.buffered_bytes == 0


def test_byte_by_byte_coalesced_frames() -> None:
    msgs = [
        {"type": "HEARTBEAT"},
        {"type": "TEST_REQUEST", "test_req_id": "T999"},
        {"type": "NOTICE", "channel": "M-0001", "seq": 7, "text": "ok"},
    ]
    stream = b"".join(encode_frame(m) for m in msgs)
    dec = FrameDecoder()
    got = []
    for b in stream:
        got.extend(dec.feed(bytes([b])))
    assert got == msgs


def test_rejects_oversized_frame_inbound_and_outbound() -> None:
    with pytest.raises(FrameProtocolError):
        encode_frame({"type": "DATA", "blob": "x" * MAX_FRAME_SIZE})

    dec = FrameDecoder()
    bad_header = (MAX_FRAME_SIZE + 1).to_bytes(4, "big")
    with pytest.raises(FrameProtocolError):
        dec.feed(bad_header)

    dec2 = FrameDecoder()
    with pytest.raises(FrameProtocolError):
        dec2.feed((0).to_bytes(4, "big"))


def test_reset_discards_partial_frame() -> None:
    dec = FrameDecoder()
    raw = encode_frame({"type": "HEARTBEAT"})
    assert dec.feed(raw[:6]) == []
    assert dec.buffered_bytes > 0
    dec.reset()
    assert dec.buffered_bytes == 0
    assert dec.feed(raw) == [{"type": "HEARTBEAT"}]


def test_rejects_invalid_json_or_missing_type() -> None:
    dec = FrameDecoder()
    bad = b"{not-json"
    with pytest.raises(FrameProtocolError):
        dec.feed(len(bad).to_bytes(4, "big") + bad)

    dec2 = FrameDecoder()
    no_type = b'{"hello":"world"}'
    with pytest.raises(FrameProtocolError):
        dec2.feed(len(no_type).to_bytes(4, "big") + no_type)
