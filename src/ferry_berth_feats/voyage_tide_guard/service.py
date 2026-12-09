"""Thread-safe same-voyage tide revision CAS guard with hash-chained evidence events.

Invariant: for a given ``(route_code, voyage_id)``, a batch retry tagged with a tide
revision older than the revision of the currently committed result is rejected and never
overwrites the newer result. Retries of the exact same committed ``(revision, digest,
contract)`` are idempotent. Every accepted correction/commit and every rejected attempt is
appended to a SHA-256 chain so the adjudication basis is retained.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import (
    COMMIT_ACCEPTED,
    COMMIT_IDEMPOTENT,
    COMMIT_REJECTED,
    GENESIS_EVENT_HASH,
    STALE_TIDE_REVISION_CODE,
    TideCorrection,
    TideCorrectionReceipt,
    VoyageBatchCommit,
    VoyageCommitReceipt,
    VoyageRevisionEvent,
    VoyageState,
    StaleTideRevisionError,
)
from .storage import VoyageRevisionStore


def utc_now_iso() -> str:
    """Return current UTC ISO-8601 timestamp with Z suffix (second precision)."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def canonical_hash(body: dict[str, Any]) -> str:
    """SHA-256 over canonical JSON."""
    encoded = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def digest_payload(payload: Any) -> str:
    """Short 16-char digest for an arbitrary JSON-serializable payload."""
    return canonical_hash(payload)[:16]


class VoyageTideRevisionGuard:
    """Monotonic per-voyage tide revision store with compare-and-set commit semantics."""

    def __init__(self, ledger_path: str | Path | None = None, db_path: str | Path | None = None) -> None:
        self._lock = threading.RLock()
        self._states: dict[tuple[str, str], VoyageState] = {}
        self._events: list[VoyageRevisionEvent] = []
        self._commit_seq = 0
        self.ledger_path = Path(ledger_path) if ledger_path else None
        self.store = VoyageRevisionStore(db_path) if db_path is not None else None
        if self.store is not None:
            # Restore durable state and chain so cross-process retries stay governed.
            self._states.update(self.store.load_states())
            self._events.extend(self.store.load_events())

    def _persist_state(self, state: VoyageState) -> None:
        """Best-effort durable upsert of a voyage state (in-memory remains authoritative)."""
        if self.store is None:
            return
        try:
            self.store.upsert_state(state)
        except sqlite3.Error:
            # Persistence failure must not turn an in-process CAS decision into a crash.
            pass

    # ------------------------------------------------------------------ internal ledger
    def _append_event(
        self,
        *,
        event_kind: str,
        route_code: str,
        voyage_id: str,
        revision: int,
        status: str,
        detail: str,
        payload_digest: str,
        recorded_at: str | None = None,
    ) -> VoyageRevisionEvent:
        ts = recorded_at or utc_now_iso()
        seq = len(self._events) + 1
        prev = self._events[-1].event_hash if self._events else GENESIS_EVENT_HASH
        provisional = {
            "seq_no": seq,
            "recorded_at_utc": ts,
            "event_kind": event_kind,
            "route_code": route_code,
            "voyage_id": voyage_id,
            "revision": int(revision),
            "status": status,
            "detail": detail,
            "payload_digest": payload_digest,
            "prev_hash": prev,
        }
        event_hash = canonical_hash(provisional)
        event = VoyageRevisionEvent(**provisional, event_hash=event_hash)
        self._events.append(event)
        self._append_jsonl(event)
        if self.store is not None:
            try:
                self.store.insert_event(event)
            except sqlite3.Error:
                pass
        return event

    def _append_jsonl(self, event: VoyageRevisionEvent) -> None:
        """Best-effort durable append of one evidence event (never breaks the guard)."""
        if self.ledger_path is None:
            return
        try:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event.to_dict(), ensure_ascii=False, sort_keys=True) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            # In-memory chain remains authoritative when the evidence path is unwritable.
            pass

    def verify_chain(self) -> dict[str, Any]:
        """Verify seq/prev_hash/entry_hash linkage of the event ledger."""
        with self._lock:
            expected_prev = GENESIS_EVENT_HASH
            for idx, event in enumerate(self._events, start=1):
                if event.seq_no != idx:
                    return {"valid": False, "broken_seq_no": event.seq_no,
                            "failure_reason": f"Sequence mismatch at {idx}", "head_hash": expected_prev}
                if event.prev_hash != expected_prev:
                    return {"valid": False, "broken_seq_no": event.seq_no,
                            "failure_reason": "prev_hash link broken", "head_hash": expected_prev}
                if canonical_hash(event.body_dict()) != event.event_hash:
                    return {"valid": False, "broken_seq_no": event.seq_no,
                            "failure_reason": "event_hash digest mismatch", "head_hash": expected_prev}
                expected_prev = event.event_hash
            return {"valid": True, "total_events": len(self._events), "head_hash": expected_prev}

    def list_events(self, limit: int = 200) -> list[dict[str, Any]]:
        """Return serialized evidence events (latest last, limited)."""
        with self._lock:
            return [e.to_dict() for e in self._events[-max(1, limit):]]

    def export_ledger_json(self, target_path: str | Path) -> dict[str, Any]:
        """Atomically export the full event chain as a JSON evidence bundle."""
        with self._lock:
            verification = self.verify_chain()
            payload = {
                "ledger": "voyage_tide_revision",
                "generated_at_utc": utc_now_iso(),
                "chain_valid": verification["valid"],
                "head_hash": verification.get("head_hash"),
                "total_events": len(self._events),
                "states": [s.to_dict() for s in sorted(self._states.values(), key=lambda s: (s.route_code, s.voyage_id))],
                "events": [e.to_dict() for e in self._events],
            }
            encoded = (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
            requested = Path(target_path)
            requested.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".voyage_ledger_", suffix=".tmp", dir=str(requested.parent))
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_name, requested)
            except Exception:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
                raise
            return {"export_path": str(requested), "bytes_written": len(encoded),
                    "event_count": len(self._events), "chain_valid": verification["valid"],
                    "head_hash": verification.get("head_hash")}

    # ------------------------------------------------------------------ state access
    def _state(self, route_code: str, voyage_id: str) -> VoyageState:
        key = (route_code, voyage_id)
        state = self._states.get(key)
        if state is None:
            state = VoyageState(route_code=route_code, voyage_id=voyage_id)
            self._states[key] = state
        return state

    def get_state(self, route_code: str, voyage_id: str) -> VoyageState | None:
        """Return the current voyage revision state or ``None`` when unknown."""
        with self._lock:
            return self._states.get((route_code, voyage_id))

    def current_tide_revision(self, route_code: str, voyage_id: str) -> int:
        """Latest registered tide correction revision for the voyage (0 when none)."""
        with self._lock:
            state = self._states.get((route_code, voyage_id))
            return state.tide_revision if state else 0

    def list_states(self) -> list[dict[str, Any]]:
        """Return all voyage states."""
        with self._lock:
            return [s.to_dict() for s in sorted(self._states.values(), key=lambda s: (s.route_code, s.voyage_id))]

    def stats(self) -> dict[str, int]:
        """Return guard counters."""
        with self._lock:
            return {
                "voyages": len(self._states),
                "events": len(self._events),
                "corrections": sum(s.correction_count for s in self._states.values()),
                "commits": sum(s.commit_count for s in self._states.values()),
                "rejections": sum(s.rejected_count for s in self._states.values()),
            }

    # ------------------------------------------------------------------ corrections
    def register_correction(self, correction: TideCorrection) -> TideCorrectionReceipt:
        """Register a tide correction for a voyage, advancing its monotonic tide revision."""
        with self._lock:
            state = self._state(correction.route_code, correction.voyage_id)
            basis = correction.basis_dict()
            c_digest = digest_payload({"kind": "tide_correction", **basis})
            ts = correction.corrected_at_utc or utc_now_iso()

            if correction.revision is not None and int(correction.revision) < state.tide_revision:
                # Out-of-order correction: refuse and log evidence.
                self._append_event(
                    event_kind="tide_correction",
                    route_code=correction.route_code,
                    voyage_id=correction.voyage_id,
                    revision=int(correction.revision),
                    status=COMMIT_REJECTED,
                    detail=f"correction revision {correction.revision} below current {state.tide_revision}",
                    payload_digest=c_digest,
                    recorded_at=ts,
                )
                raise StaleTideRevisionError(
                    route_code=correction.route_code,
                    voyage_id=correction.voyage_id,
                    incoming_revision=int(correction.revision),
                    current_revision=state.tide_revision,
                    error_code="STALE_TIDE_CORRECTION",
                    current_result_digest=state.latest_result_digest,
                )

            desired = int(correction.revision) if correction.revision is not None else state.tide_revision + 1
            idempotent = desired == state.tide_revision and state.latest_correction_digest == c_digest
            if idempotent:
                return TideCorrectionReceipt(
                    route_code=correction.route_code,
                    voyage_id=correction.voyage_id,
                    revision=state.tide_revision,
                    correction_id=str(correction.correction_id or f"CORR-{state.tide_revision}"),
                    correction_digest=c_digest,
                    corrected_tide_m=float(correction.corrected_tide_m),
                    corrected_swell_m=float(correction.corrected_swell_m),
                    recorded_at_utc=state.updated_at_utc or ts,
                    idempotent_retry=True,
                )

            state.tide_revision = desired
            state.latest_correction_digest = c_digest
            state.latest_correction = {
                **basis,
                "correction_digest": c_digest,
                "operator": correction.operator,
                "note": correction.note,
                "recorded_at_utc": ts,
            }
            state.correction_count += 1
            state.updated_at_utc = utc_now_iso()
            self._persist_state(state)
            correction_id = str(correction.correction_id or f"CORR-{correction.route_code}-{correction.voyage_id}-R{desired}")
            self._append_event(
                event_kind="tide_correction",
                route_code=correction.route_code,
                voyage_id=correction.voyage_id,
                revision=desired,
                status="CORRECTED",
                detail=correction.note or "tide correction registered",
                payload_digest=c_digest,
                recorded_at=ts,
            )
            return TideCorrectionReceipt(
                route_code=correction.route_code,
                voyage_id=correction.voyage_id,
                revision=desired,
                correction_id=correction_id,
                correction_digest=c_digest,
                corrected_tide_m=float(correction.corrected_tide_m),
                corrected_swell_m=float(correction.corrected_swell_m),
                recorded_at_utc=ts,
            )

    # ------------------------------------------------------------------ batch CAS
    def commit_batch(self, commit: VoyageBatchCommit) -> VoyageCommitReceipt:
        """Compare-and-set a voyage batch result against the committed tide revision."""
        with self._lock:
            state = self._state(commit.route_code, commit.voyage_id)
            ts = utc_now_iso()
            same_content = (
                state.latest_result_digest == commit.result_digest
                and state.latest_contract_version == commit.contract_version
                and state.latest_config_hash == commit.config_hash
            )

            # Core anti-overwrite rule: a batch built on an older tide revision can never
            # replace the result already committed at a newer tide revision.
            if state.latest_result_digest is not None and int(commit.tide_revision) < state.result_revision:
                state.rejected_count += 1
                self._append_event(
                    event_kind="batch_commit",
                    route_code=commit.route_code,
                    voyage_id=commit.voyage_id,
                    revision=int(commit.tide_revision),
                    status=COMMIT_REJECTED,
                    detail=(
                        f"stale retry revision {commit.tide_revision} < committed result "
                        f"revision {state.result_revision} digest={state.latest_result_digest}"
                    ),
                    payload_digest=commit.result_digest,
                    recorded_at=ts,
                )
                self._persist_state(state)
                raise StaleTideRevisionError(
                    route_code=commit.route_code,
                    voyage_id=commit.voyage_id,
                    incoming_revision=int(commit.tide_revision),
                    current_revision=int(state.result_revision),
                    current_result_digest=state.latest_result_digest,
                )

            if state.latest_result_digest is not None and int(commit.tide_revision) == state.result_revision and same_content:
                self._commit_seq += 1
                self._append_event(
                    event_kind="batch_commit",
                    route_code=commit.route_code,
                    voyage_id=commit.voyage_id,
                    revision=int(commit.tide_revision),
                    status=COMMIT_IDEMPOTENT,
                    detail="identical retry of committed result",
                    payload_digest=commit.result_digest,
                    recorded_at=ts,
                )
                return VoyageCommitReceipt(
                    route_code=commit.route_code,
                    voyage_id=commit.voyage_id,
                    tide_revision=int(commit.tide_revision),
                    result_digest=commit.result_digest,
                    action=COMMIT_IDEMPOTENT,
                    committed_at_utc=state.updated_at_utc or ts,
                    batch_id=commit.batch_id or state.latest_batch_id,
                    request_id=commit.request_id or state.latest_request_id,
                    commit_seq=self._commit_seq,
                )

            # Accept (first commit, newer tide revision, or same revision under a new
            # contract recompute -- the tide axis and contract axis are orthogonal).
            state.result_revision = int(commit.tide_revision)
            state.latest_result_digest = commit.result_digest
            state.latest_batch_id = commit.batch_id
            state.latest_request_id = commit.request_id
            state.latest_contract_version = commit.contract_version
            state.latest_config_hash = commit.config_hash
            state.commit_count += 1
            state.updated_at_utc = ts
            self._commit_seq += 1
            self._append_event(
                event_kind="batch_commit",
                route_code=commit.route_code,
                voyage_id=commit.voyage_id,
                revision=int(commit.tide_revision),
                status=COMMIT_ACCEPTED,
                detail=f"result committed digest={commit.result_digest}",
                payload_digest=commit.result_digest,
                recorded_at=ts,
            )
            self._persist_state(state)
            return VoyageCommitReceipt(
                route_code=commit.route_code,
                voyage_id=commit.voyage_id,
                tide_revision=int(commit.tide_revision),
                result_digest=commit.result_digest,
                action=COMMIT_ACCEPTED,
                committed_at_utc=ts,
                batch_id=commit.batch_id,
                request_id=commit.request_id,
                commit_seq=self._commit_seq,
            )

    def commit_batch_dict(self, payload: dict[str, Any]) -> VoyageCommitReceipt:
        """Convenience wrapper accepting a JSON-style dict."""
        return self.commit_batch(
            VoyageBatchCommit(
                route_code=str(payload["route_code"]),
                voyage_id=str(payload["voyage_id"]),
                tide_revision=int(payload.get("tide_revision", 0)),
                result_digest=str(payload["result_digest"]),
                batch_id=payload.get("batch_id"),
                request_id=payload.get("request_id"),
                tide_basis_digest=payload.get("tide_basis_digest"),
                contract_version=payload.get("contract_version"),
                config_hash=payload.get("config_hash"),
                vehicle_count=int(payload.get("vehicle_count", 0)),
                extra=dict(payload.get("extra", {})),
            )
        )
