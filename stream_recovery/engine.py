"""Event-log processor with watermark late-event detection, DLQ routing, and crash replay."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence

from .store import CheckpointStore


@dataclass
class RunStats:
    partition_id: int
    start_offset: int
    end_offset: int
    accepted: int
    duplicates: int
    dlq: int
    late_dropped: int
    batches_committed: int
    crashes_simulated: int
    watermark_ms: int


def validate_event(record: Dict[str, object]) -> tuple[bool, str]:
    """Validate required fields and types; route malformed poison pills to DLQ."""
    required = ("event_id", "account_id", "amount_cents", "event_time_ms")
    for key in required:
        if key not in record or record[key] is None:
            return False, f"missing_field:{key}"
    if not isinstance(record["event_id"], str) or not record["event_id"].strip():
        return False, "invalid_event_id"
    if not isinstance(record["account_id"], str) or not record["account_id"].strip():
        return False, "invalid_account_id"
    if not isinstance(record["amount_cents"], int) or isinstance(record["amount_cents"], bool):
        return False, "invalid_amount_type"
    if int(record["amount_cents"]) < 0:
        return False, "negative_amount"
    if not isinstance(record["event_time_ms"], int) or isinstance(record["event_time_ms"], bool):
        return False, "invalid_event_time"
    return True, "ok"


class StreamProcessor:
    """Processes an append-only partition log from the last committed offset."""

    def __init__(
        self,
        store: CheckpointStore,
        *,
        allowed_lateness_ms: int = 5000,
        batch_size: int = 100,
    ) -> None:
        self.store = store
        self.allowed_lateness_ms = max(0, allowed_lateness_ms)
        self.batch_size = max(1, batch_size)

    def run_partition(
        self,
        partition_id: int,
        log: Sequence[Dict[str, object]],
        *,
        crash_on_batch: Optional[int] = None,
    ) -> RunStats:
        start_offset, watermark_ms = self.store.get_offset(partition_id)
        offset = start_offset
        accepted = 0
        duplicates = 0
        dlq_count = 0
        late_dropped = 0
        batches_committed = 0
        crashes = 0
        batch_num = 0

        while offset < len(log):
            chunk = log[offset : offset + self.batch_size]
            applied: List[Dict[str, object]] = []
            dlq: List[Dict[str, object]] = []
            new_wm = watermark_ms

            for rel_idx, raw in enumerate(chunk):
                abs_offset = offset + rel_idx
                ok, reason = validate_event(raw)
                if not ok:
                    dlq.append({"offset": abs_offset, "reason": reason, "raw": raw})
                    continue

                ev_time = int(raw["event_time_ms"])
                if new_wm > 0 and ev_time < (new_wm - self.allowed_lateness_ms):
                    dlq.append({"offset": abs_offset, "reason": "late_beyond_watermark", "raw": raw})
                    late_dropped += 1
                    continue

                if ev_time > new_wm:
                    new_wm = ev_time

                applied.append(
                    {
                        "offset": abs_offset,
                        "event_id": raw["event_id"],
                        "account_id": raw["account_id"],
                        "amount_cents": raw["amount_cents"],
                        "event_time_ms": ev_time,
                    }
                )

            batch_num += 1
            should_crash = crash_on_batch is not None and batch_num == crash_on_batch
            next_offset = offset + len(chunk)
            try:
                acc_b, dup_b = self.store.commit_batch(
                    partition_id=partition_id,
                    next_offset=next_offset,
                    watermark_ms=new_wm,
                    applied=applied,
                    dlq=dlq,
                    fail_before_commit=should_crash,
                )
            except RuntimeError:
                crashes += 1
                break

            accepted += acc_b
            duplicates += dup_b
            dlq_count += len(dlq)
            watermark_ms = new_wm
            offset = next_offset
            batches_committed += 1

        return RunStats(
            partition_id=partition_id,
            start_offset=start_offset,
            end_offset=offset,
            accepted=accepted,
            duplicates=duplicates,
            dlq=dlq_count,
            late_dropped=late_dropped,
            batches_committed=batches_committed,
            crashes_simulated=crashes,
            watermark_ms=watermark_ms,
        )


def compute_expected_totals(
    log: Sequence[Dict[str, object]],
    *,
    allowed_lateness_ms: int = 5000,
) -> tuple[Dict[str, tuple[int, int]], int]:
    """Reference ground-truth aggregator to verify exact-once recovery parity."""
    seen: set[str] = set()
    totals: Dict[str, List[int]] = {}
    dlq = 0
    watermark_ms = 0

    for raw in log:
        ok, _ = validate_event(raw)
        if not ok:
            dlq += 1
            continue
        ev_time = int(raw["event_time_ms"])
        if watermark_ms > 0 and ev_time < (watermark_ms - allowed_lateness_ms):
            dlq += 1
            continue
        if ev_time > watermark_ms:
            watermark_ms = ev_time
        ev_id = str(raw["event_id"])
        if ev_id in seen:
            continue
        seen.add(ev_id)
        acct = str(raw["account_id"])
        cur = totals.setdefault(acct, [0, 0])
        cur[0] += 1
        cur[1] += int(raw["amount_cents"])

    return {k: (v[0], v[1]) for k, v in sorted(totals.items())}, dlq
