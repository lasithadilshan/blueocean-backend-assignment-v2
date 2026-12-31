"""Pure, deterministic per-channel BOSP/1 sequencing state machine.

Handles:
- strict per-channel sequence ordering
- duplicates regardless of the poss_dup flag
- gap detection and go-back-N RESEND requests
- GAP_FILL ranges (exact, overlapping, duplicate, or ahead of expected)
- lost-resend re-requests on timeout
- idle tail-loss probes (when a channel's final frame is dropped on the wire)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class PublishData:
    channel: str
    seq: int
    event: dict[str, Any]


@dataclass(frozen=True)
class PublishSkip:
    channel: str
    seq: int
    end_seq: int


@dataclass(frozen=True)
class SendResend:
    channel: str
    from_seq: int
    reason: str  # "gap" | "lost_resend" | "tail_probe"


Action = PublishData | PublishSkip | SendResend


@dataclass
class ChannelState:
    expected: int = 1
    resend_pending: bool = False
    resend_sent_at: float = 0.0
    last_progress_at: float = 0.0
    last_probe_at: float = 0.0


class Sequencer:
    def __init__(self) -> None:
        self.channels: dict[str, ChannelState] = {}
        self.gaps_detected: int = 0
        self.duplicates_dropped: int = 0
        self.resends_requested: int = 0
        self.lost_resends_retried: int = 0
        self.tail_probes_sent: int = 0

    def reset(self, channels: list[str], resume: dict[str, int], now: float) -> None:
        self.channels = {
            ch: ChannelState(
                expected=max(1, int(resume.get(ch, 0)) + 1),
                last_progress_at=now,
                last_probe_at=now,
            )
            for ch in channels
        }

    def resend_pending_channels(self) -> set[str]:
        return {ch for ch, st in self.channels.items() if st.resend_pending}

    def expected_map(self) -> dict[str, int]:
        return {ch: st.expected for ch, st in self.channels.items()}

    def _ensure_channel(self, channel: str, now: float) -> ChannelState:
        st = self.channels.get(channel)
        if st is None:
            st = ChannelState(expected=1, last_progress_at=now, last_probe_at=now)
            self.channels[channel] = st
        return st

    def on_frame(self, frame: dict[str, Any], now: float) -> list[Action]:
        ftype = frame["type"]
        ch = frame["channel"]
        seq = int(frame["seq"])
        st = self._ensure_channel(ch, now)

        if ftype in ("DATA", "NOTICE"):
            if seq < st.expected:
                self.duplicates_dropped += 1
                return []
            if seq > st.expected:
                return self._handle_gap(ch, st, now)
            # In-order frame: seq == st.expected
            st.expected = seq + 1
            st.resend_pending = False
            st.last_progress_at = now
            st.last_probe_at = now
            if ftype == "DATA":
                return [PublishData(channel=ch, seq=seq, event=frame["event"])]
            return [PublishSkip(channel=ch, seq=seq, end_seq=seq)]

        if ftype == "GAP_FILL":
            new_seq = int(frame["new_seq"])
            if new_seq <= st.expected:
                self.duplicates_dropped += 1
                return []
            if seq > st.expected:
                return self._handle_gap(ch, st, now)
            # Range [seq, new_seq - 1] overlaps or starts at st.expected
            skip_start = st.expected
            skip_end = new_seq - 1
            st.expected = new_seq
            st.resend_pending = False
            st.last_progress_at = now
            st.last_probe_at = now
            return [PublishSkip(channel=ch, seq=skip_start, end_seq=skip_end)]

        return []

    def _handle_gap(self, ch: str, st: ChannelState, now: float) -> list[Action]:
        if st.resend_pending:
            return []
        st.resend_pending = True
        st.resend_sent_at = now
        self.gaps_detected += 1
        self.resends_requested += 1
        return [SendResend(channel=ch, from_seq=st.expected, reason="gap")]

    def on_tick(
        self,
        now: float,
        active_channels_with_credit: set[str],
        *,
        resend_timeout_s: float = 1.5,
        tail_probe_s: float = 4.0,
        max_probes: int = 25,
    ) -> list[SendResend]:
        actions: list[SendResend] = []
        # 1. Re-request resends that appear to have been lost on the wire.
        for ch, st in self.channels.items():
            if st.resend_pending and (now - st.resend_sent_at) >= resend_timeout_s:
                st.resend_sent_at = now
                self.resends_requested += 1
                self.lost_resends_retried += 1
                actions.append(SendResend(channel=ch, from_seq=st.expected, reason="lost_resend"))

        # 2. Tail-loss probe for idle channels that still hold credit.
        # If the final frame(s) of a channel were dropped on the wire, no subsequent
        # frame ever arrives to reveal the gap. Probing with RESEND from=expected
        # is a zero-cost no-op if the gateway has nothing left to send.
        probed = 0
        if max_probes > 0:
            for ch in active_channels_with_credit:
                if probed >= max_probes:
                    break
                st = self.channels.get(ch)
                if st is None or st.resend_pending:
                    continue
                if (now - st.last_progress_at) >= tail_probe_s and (
                    now - st.last_probe_at
                ) >= tail_probe_s:
                    st.last_probe_at = now
                    self.tail_probes_sent += 1
                    probed += 1
                    actions.append(
                        SendResend(channel=ch, from_seq=st.expected, reason="tail_probe")
                    )
        return actions
