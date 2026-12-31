"""Deterministic unit tests for the BOSP/1 per-channel sequencing state machine."""

from __future__ import annotations

from services.reader.sequencer import PublishData, PublishSkip, SendResend, Sequencer


def _data(ch: str, seq: int, poss_dup: bool = False) -> dict:
    return {
        "type": "DATA",
        "channel": ch,
        "seq": seq,
        "poss_dup": poss_dup,
        "event": {"event_id": f"{ch}:{seq}", "type": "AUTH", "amount_minor": seq * 100},
    }


def _notice(ch: str, seq: int) -> dict:
    return {"type": "NOTICE", "channel": ch, "seq": seq, "poss_dup": False, "text": "info"}


def _gap_fill(ch: str, seq: int, new_seq: int) -> dict:
    return {"type": "GAP_FILL", "channel": ch, "seq": seq, "new_seq": new_seq, "poss_dup": True}


def test_in_order_and_notice_skip() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {}, now=0.0)
    a1 = sq.on_frame(_data("M-0001", 1), now=1.0)
    assert len(a1) == 1 and isinstance(a1[0], PublishData) and a1[0].seq == 1

    a2 = sq.on_frame(_notice("M-0001", 2), now=1.1)
    assert a2 == [PublishSkip(channel="M-0001", seq=2, end_seq=2)]
    assert sq.channels["M-0001"].expected == 3


def test_duplicates_dropped_regardless_of_poss_dup_flag() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {}, now=0.0)
    assert len(sq.on_frame(_data("M-0001", 1), now=1.0)) == 1
    assert sq.on_frame(_data("M-0001", 1, poss_dup=False), now=1.1) == []
    assert sq.on_frame(_data("M-0001", 1, poss_dup=True), now=1.2) == []
    assert sq.duplicates_dropped == 2
    assert sq.channels["M-0001"].expected == 2


def test_gap_triggers_single_resend_and_accepts_poss_dup_recovery() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {}, now=0.0)
    sq.on_frame(_data("M-0001", 1), now=1.0)

    # seq 2 lost; seq 3 and 4 arrive -> only ONE resend requested for from_seq=2
    a3 = sq.on_frame(_data("M-0001", 3), now=1.1)
    assert a3 == [SendResend(channel="M-0001", from_seq=2, reason="gap")]
    assert sq.on_frame(_data("M-0001", 4), now=1.2) == []
    assert sq.resends_requested == 1

    # Resend arrives with poss_dup=True even though we never saw seq 2 before
    r2 = sq.on_frame(_data("M-0001", 2, poss_dup=True), now=1.3)
    assert len(r2) == 1 and isinstance(r2[0], PublishData) and r2[0].seq == 2
    r3 = sq.on_frame(_data("M-0001", 3, poss_dup=True), now=1.4)
    assert len(r3) == 1 and isinstance(r3[0], PublishData) and r3[0].seq == 3
    assert sq.channels["M-0001"].expected == 4
    assert not sq.channels["M-0001"].resend_pending


def test_lost_resend_retried_on_tick() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {}, now=0.0)
    sq.on_frame(_data("M-0001", 5), now=1.0)  # gap from 1
    assert sq.on_tick(2.0, {"M-0001"}, resend_timeout_s=1.5) == []
    retries = sq.on_tick(2.6, {"M-0001"}, resend_timeout_s=1.5)
    assert retries == [SendResend(channel="M-0001", from_seq=1, reason="lost_resend")]
    assert sq.lost_resends_retried == 1


def test_gap_fill_variants() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {"M-0001": 10}, now=0.0)  # expected = 11

    # Duplicate GAP_FILL completely behind expected
    assert sq.on_frame(_gap_fill("M-0001", 5, 11), now=1.0) == []

    # GAP_FILL ahead of expected -> gap!
    assert sq.on_frame(_gap_fill("M-0001", 13, 16), now=1.1) == [
        SendResend(channel="M-0001", from_seq=11, reason="gap")
    ]

    # Overlapping GAP_FILL covering expected=11..14
    res = sq.on_frame(_gap_fill("M-0001", 9, 15), now=1.2)
    assert res == [PublishSkip(channel="M-0001", seq=11, end_seq=14)]
    assert sq.channels["M-0001"].expected == 15
    assert not sq.channels["M-0001"].resend_pending


def test_tail_loss_probe_fires_for_idle_channel_with_credit() -> None:
    sq = Sequencer()
    sq.reset(["M-0001", "M-0002"], {}, now=0.0)
    sq.on_frame(_data("M-0001", 1), now=1.0)

    # Too soon
    assert sq.on_tick(3.0, {"M-0001"}, tail_probe_s=3.5) == []
    # M-0002 has no credit, so only M-0001 is probed
    probes = sq.on_tick(4.6, {"M-0001"}, tail_probe_s=3.5)
    assert probes == [SendResend(channel="M-0001", from_seq=2, reason="tail_probe")]
    # Doesn't spam until another tail_probe_s elapses
    assert sq.on_tick(5.0, {"M-0001"}, tail_probe_s=3.5) == []


def test_reconnect_resume_ignores_older_seqs() -> None:
    sq = Sequencer()
    sq.reset(["M-0001"], {"M-0001": 100}, now=0.0)
    assert sq.on_frame(_data("M-0001", 100), now=1.0) == []
    act = sq.on_frame(_data("M-0001", 101), now=1.1)
    assert len(act) == 1 and isinstance(act[0], PublishData) and act[0].seq == 101
