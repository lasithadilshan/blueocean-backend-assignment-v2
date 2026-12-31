"""Pure integer-minor-unit ledger rules matching harness/ledger_events.py."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class MerchantState:
    merchant_id: str
    currency: str = ""
    reserve_minor: int = 0
    bank_account: str = ""
    settled_minor: int = 0
    held_minor: int = 0
    fees_minor: int = 0
    last_seq: int = 0

    @property
    def available_minor(self) -> int:
        return self.settled_minor - self.reserve_minor


@dataclass
class AuthState:
    event_id: str
    merchant_id: str
    amount_minor: int
    open: bool = True


@dataclass
class CaptureState:
    event_id: str
    merchant_id: str
    amount_minor: int
    refunded_minor: int = 0


@dataclass(frozen=True)
class BalanceSnapshot:
    merchant_id: str
    seq: int
    event_time: str
    settled_minor: int
    held_minor: int
    reserve_minor: int


@dataclass(frozen=True)
class PayoutRecord:
    payout_id: str
    merchant_id: str
    account: str
    currency: str
    amount_minor: int
    status: str  # "pending" | "rejected"
    phase: str  # "queued" | "done"
    reason: str | None


@dataclass(frozen=True)
class ApplyResult:
    outcome: str  # "applied" | "rejected:<reason>" | "ignored"
    payout: PayoutRecord | None
    snapshot: BalanceSnapshot | None


def apply_data_event(
    state: MerchantState,
    auths: dict[str, AuthState],
    captures: dict[str, CaptureState],
    seq: int,
    ev: dict[str, Any],
    *,
    dirty_auths: set[str] | None = None,
    dirty_captures: set[str] | None = None,
) -> ApplyResult:
    """Apply a single DATA event to in-memory merchant state.

    All arithmetic is exact Python int (mapped to PostgreSQL BIGINT minor units).
    Caller must enforce sequence ordering (seq == state.last_seq + 1).
    """
    typ = ev["type"]
    eid = ev["event_id"]
    prev = (state.settled_minor, state.held_minor, state.reserve_minor)
    payout: PayoutRecord | None = None
    outcome = "ignored"

    if typ == "MERCHANT_CONFIG":
        if not state.currency:
            state.currency = ev["currency"]
        state.reserve_minor = int(ev["reserve_minor"])
        state.bank_account = ev["bank_account"]
        outcome = "applied"
    elif typ == "AUTH":
        amt = int(ev["amount_minor"])
        auths[eid] = AuthState(
            event_id=eid,
            merchant_id=state.merchant_id,
            amount_minor=amt,
            open=True,
        )
        if dirty_auths is not None:
            dirty_auths.add(eid)
        state.held_minor += amt
        outcome = "applied"
    elif typ == "AUTH_EXPIRY":
        ref = ev["ref"]
        auth = auths.get(ref)
        if not auth or not auth.open:
            outcome = "rejected:auth_not_open"
        else:
            auth.open = False
            if dirty_auths is not None:
                dirty_auths.add(ref)
            state.held_minor -= auth.amount_minor
            outcome = "applied"
    elif typ == "CAPTURE":
        ref = ev["ref"]
        auth = auths.get(ref)
        amt = int(ev["amount_minor"])
        fee = int(ev["fee_minor"])
        if not auth or not auth.open:
            outcome = "rejected:auth_not_open"
        elif amt > auth.amount_minor:
            outcome = "rejected:capture_exceeds_auth"
        else:
            auth.open = False
            if dirty_auths is not None:
                dirty_auths.add(ref)
            state.held_minor -= auth.amount_minor
            state.settled_minor += amt - fee
            state.fees_minor += fee
            captures[eid] = CaptureState(
                event_id=eid,
                merchant_id=state.merchant_id,
                amount_minor=amt,
                refunded_minor=0,
            )
            if dirty_captures is not None:
                dirty_captures.add(eid)
            outcome = "applied"
    elif typ == "REFUND":
        ref = ev["ref"]
        cap = captures.get(ref)
        amt = int(ev["amount_minor"])
        if not cap:
            outcome = "rejected:capture_not_found"
        elif cap.refunded_minor + amt > cap.amount_minor:
            outcome = "rejected:refund_exceeds_capture"
        else:
            cap.refunded_minor += amt
            if dirty_captures is not None:
                dirty_captures.add(ref)
            state.settled_minor -= amt
            outcome = "applied"
    elif typ == "CHARGEBACK":
        ref = ev["ref"]
        if ref not in captures:
            outcome = "rejected:capture_not_found"
        else:
            amt = int(ev["amount_minor"])
            fee = int(ev["fee_minor"])
            state.settled_minor -= amt + fee
            state.fees_minor += fee
            outcome = "applied"
    elif typ == "PAYOUT_REQUEST":
        amt = int(ev["amount_minor"])
        if amt <= 0 or state.available_minor < amt:
            payout = PayoutRecord(
                payout_id=eid,
                merchant_id=state.merchant_id,
                account=state.bank_account,
                currency=state.currency,
                amount_minor=amt,
                status="rejected",
                phase="done",
                reason="insufficient_funds",
            )
            outcome = "rejected:insufficient_funds"
        else:
            state.settled_minor -= amt
            payout = PayoutRecord(
                payout_id=eid,
                merchant_id=state.merchant_id,
                account=state.bank_account,
                currency=state.currency,
                amount_minor=amt,
                status="pending",
                phase="queued",
                reason=None,
            )
            outcome = "applied"
    else:
        outcome = "ignored"

    cur = (state.settled_minor, state.held_minor, state.reserve_minor)
    snapshot: BalanceSnapshot | None = None
    if seq == 1 or cur != prev:
        snapshot = BalanceSnapshot(
            merchant_id=state.merchant_id,
            seq=seq,
            event_time=ev["event_time"],
            settled_minor=state.settled_minor,
            held_minor=state.held_minor,
            reserve_minor=state.reserve_minor,
        )
    return ApplyResult(outcome=outcome, payout=payout, snapshot=snapshot)
