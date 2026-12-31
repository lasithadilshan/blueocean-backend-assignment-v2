"""Reproducer R5: Incumbent reader drops resent poss_dup frames, ignores GAP_FILL, and skips gaps.

Matches incumbent/session_reader.py:98-113 vs our services/reader/sequencer.py.
"""

from __future__ import annotations

import pytest

from services.reader.sequencer import PublishData, PublishSkip, SendResend, Sequencer


def _incumbent_handle_frames(frames: list[dict]) -> tuple[list[int], int]:
    """Extracted logic from incumbent/session_reader.py:98-113."""
    expected = 1
    published: list[int] = []
    checkpoint = 0
    for msg in frames:
        t = msg["type"]
        seq = msg["seq"]
        if msg.get("poss_dup"):
            continue  # BUG: drops resent frames we never received AND all GAP_FILLs!
        if t == "GAP_FILL":
            expected = msg["new_seq"]
        else:
            if seq != expected:
                pass  # requests RESEND, but STILL publishes & advances checkpoint past gap!
            if t == "DATA":
                published.append(seq)
            checkpoint = seq
            expected = seq + 1
    return published, checkpoint


@pytest.mark.reproducer
def test_r5_incumbent_loses_resent_and_gap_fill_frames_while_fixed_recovers_all() -> None:
    # seq 2 dropped; seq 3 arrives; resend sends seq 2 (poss_dup=True), seq 3 (poss_dup=True),
    # GAP_FILL 4..6 (poss_dup=True), then seq 6 (poss_dup=False).
    frames = [
        {"type": "DATA", "channel": "M-1", "seq": 1, "poss_dup": False, "event": {"event_id": "M-1:1"}},
        {"type": "DATA", "channel": "M-1", "seq": 3, "poss_dup": False, "event": {"event_id": "M-1:3"}},
        {"type": "DATA", "channel": "M-1", "seq": 2, "poss_dup": True, "event": {"event_id": "M-1:2"}},
        {"type": "DATA", "channel": "M-1", "seq": 3, "poss_dup": True, "event": {"event_id": "M-1:3"}},
        {"type": "GAP_FILL", "channel": "M-1", "seq": 4, "new_seq": 6, "poss_dup": True},
        {"type": "DATA", "channel": "M-1", "seq": 6, "poss_dup": False, "event": {"event_id": "M-1:6"}},
    ]

    inc_pub, _inc_cp = _incumbent_handle_frames(frames)
    # BUG: seq 2 is permanently lost!
    assert inc_pub == [1, 3, 6]

    # Fixed Sequencer recovers contiguous 1, 2, 3, SKIP(4..5), 6 with zero loss or duplicates.
    sq = Sequencer()
    sq.reset(["M-1"], {}, now=0.0)
    published: list[int] = []
    skipped: list[tuple[int, int]] = []
    resends: list[int] = []
    for idx, f in enumerate(frames):
        for act in sq.on_frame(f, now=float(idx)):
            if isinstance(act, PublishData):
                published.append(act.seq)
            elif isinstance(act, PublishSkip):
                skipped.append((act.seq, act.end_seq))
            elif isinstance(act, SendResend):
                resends.append(act.from_seq)

    assert resends == [2]
    assert published == [1, 2, 3, 6]
    assert skipped == [(4, 5)]
    assert sq.channels["M-1"].expected == 7
