"""Per-channel BOSP credit manager coupled to broker delivery acks and DB lag."""

from __future__ import annotations

MAX_OUTSTANDING_DEFAULT = 10_000


class CreditManager:
    """Tracks BOSP credit grants strictly within gateway limits.

    Credit is only replenished after broker delivery callbacks confirm durability,
    and normal refills pause when a channel's broker-acked vs DB-applied lag exceeds
    max_db_lag. Channels waiting on a RESEND still get a small minimum grant (64) so
    gap recovery is never starved.
    """

    def __init__(
        self,
        *,
        window: int = 1000,
        refill_threshold: int = 500,
        max_outstanding: int = MAX_OUTSTANDING_DEFAULT,
        max_db_lag: int = 6000,
        resend_min_credit: int = 64,
    ) -> None:
        self.window = min(window, max_outstanding)
        self.refill_threshold = refill_threshold
        self.max_outstanding = max_outstanding
        self.max_db_lag = max_db_lag
        self.resend_min_credit = resend_min_credit

        self.outstanding: dict[str, int] = {}
        self.broker_in_flight: dict[str, int] = {}
        self.acked_seq: dict[str, int] = {}
        self.db_applied_seq: dict[str, int] = {}

    def reset_session(self, channels: list[str], resume: dict[str, int]) -> None:
        self.outstanding = {ch: 0 for ch in channels}
        self.broker_in_flight = {ch: 0 for ch in channels}
        self.acked_seq = {ch: int(resume.get(ch, 0)) for ch in channels}
        self.db_applied_seq = {ch: int(resume.get(ch, 0)) for ch in channels}

    def on_frame_received(self, ch: str) -> None:
        # Every DATA / NOTICE / GAP_FILL written by the gateway consumes 1 credit.
        cur = self.outstanding.get(ch, 0)
        self.outstanding[ch] = max(0, cur - 1)

    def on_published(self, ch: str) -> None:
        self.broker_in_flight[ch] = self.broker_in_flight.get(ch, 0) + 1

    def on_broker_ack(self, ch: str, end_seq: int) -> None:
        cur = self.broker_in_flight.get(ch, 0)
        self.broker_in_flight[ch] = max(0, cur - 1)
        if end_seq > self.acked_seq.get(ch, 0):
            self.acked_seq[ch] = end_seq

    def update_db_applied(self, applied: dict[str, int]) -> None:
        for ch, seq in applied.items():
            if seq > self.db_applied_seq.get(ch, 0):
                self.db_applied_seq[ch] = seq

    def channels_with_credit(self) -> set[str]:
        return {ch for ch, n in self.outstanding.items() if n > 0}

    def compute_grants(
        self, channels: list[str], resend_pending: set[str]
    ) -> list[tuple[str, int]]:
        grants: list[tuple[str, int]] = []
        for ch in channels:
            out = self.outstanding.get(ch, 0)
            headroom = self.max_outstanding - out
            if headroom <= 0:
                continue

            in_flight = self.broker_in_flight.get(ch, 0)
            db_lag = self.acked_seq.get(ch, 0) - self.db_applied_seq.get(ch, 0)

            if db_lag > self.max_db_lag:
                if ch in resend_pending and out < self.resend_min_credit:
                    grant = min(headroom, self.resend_min_credit - out)
                else:
                    continue
            else:
                target = max(0, self.window - in_flight)
                if ch in resend_pending:
                    target = max(target, self.resend_min_credit)
                if out > self.refill_threshold or out >= target:
                    continue
                grant = min(headroom, target - out)

            if grant > 0:
                self.outstanding[ch] = out + grant
                grants.append((ch, grant))
        return grants
