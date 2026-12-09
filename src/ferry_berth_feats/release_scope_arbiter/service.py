"""Release-scope arbiter: decide which voyages/batches must be recomputed.

When a tide correction lands for one voyage or a contract is concurrently upgraded/rolled
back, recomputing the *entire* batch would delay unaffected voyages during the vehicle
release peak. The arbiter compares every registered batch fingerprint against the change
event using explicit, auditable matching rules and emits a :class:`ScopeDecision`:

* affected batches -> ``RECOMPUTE`` (only these are re-run, chunked, memory-bounded);
* unrelated voyages/routes or already-current batches -> ``RELEASE_AS_IS``;
* unpublished frames bound to a superseded contract -> ``BLOCK_PUBLISH`` (they must be
  recomputed and can never pass the frame publication gate).

Every decision is appended to a SHA-256 chained evidence ledger and can be exported
atomically, so the adjudication scope and its basis are retained.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .contracts import (
    DECISION_BLOCK_PUBLISH,
    DECISION_RECOMPUTE,
    DECISION_RELEASE_AS_IS,
    GENESIS_DECISION_HASH,
    REASON_CONTRACT_CURRENT,
    REASON_CONTRACT_PUBLISHED_IMMUTABLE,
    REASON_CONTRACT_STALE_UNPUBLISHED,
    REASON_MANUAL_EXCLUDED,
    REASON_MANUAL_INCLUDED,
    REASON_MANUAL_NOT_SELECTED,
    REASON_TIDE_ALREADY_CURRENT,
    REASON_TIDE_OTHER_ROUTE,
    REASON_TIDE_OTHER_VOYAGE,
    REASON_TIDE_TAG_MISSING,
    REASON_TIDE_VOYAGE_STALE,
    TRIGGER_CONTRACT_CHANGE,
    TRIGGER_MANUAL,
    TRIGGER_TIDE_CORRECTION,
    BatchScopeFingerprint,
    ScopeDecision,
    ScopeEvidenceRecord,
    ScopeItemDecision,
)


def utc_now_iso() -> str:
    """Current UTC second-precision ISO timestamp with Z suffix."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def canonical_hash(body: dict[str, Any]) -> str:
    """SHA-256 over canonical JSON."""
    encoded = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def short_digest(payload: Any) -> str:
    """16-char canonical digest."""
    return canonical_hash(payload)[:16]


class ReleaseScopeArbiterService:
    """Registers batch fingerprints and adjudicates recompute/release scope with evidence."""

    def __init__(self, ledger_path: str | Path | None = None) -> None:
        self._lock = threading.RLock()
        self._batches: dict[str, BatchScopeFingerprint] = {}
        self._decisions: list[ScopeDecision] = []
        self._evidence: list[ScopeEvidenceRecord] = []
        self.ledger_path = Path(ledger_path) if ledger_path else None

    # ------------------------------------------------------------------ registry
    def register_batch(self, fingerprint: BatchScopeFingerprint) -> BatchScopeFingerprint:
        """Register (or refresh) a batch fingerprint used for scope matching."""
        with self._lock:
            self._batches[fingerprint.batch_id] = fingerprint
            return fingerprint

    def register_batches(self, fingerprints: Iterable[BatchScopeFingerprint]) -> int:
        """Register many fingerprints; return count."""
        count = 0
        with self._lock:
            for fp in fingerprints:
                self._batches[fp.batch_id] = fp
                count += 1
        return count

    def get_batch(self, batch_id: str) -> BatchScopeFingerprint | None:
        with self._lock:
            return self._batches.get(batch_id)

    def list_batches(self) -> list[dict[str, Any]]:
        """Return all registered fingerprints."""
        with self._lock:
            return [fp.to_dict() for fp in sorted(self._batches.values(), key=lambda b: b.batch_id)]

    # ------------------------------------------------------------------ evidence chain
    def _append_evidence(
        self,
        *,
        kind: str,
        ref_id: str,
        summary: str,
        payload_digest: str,
        recorded_at: str | None = None,
    ) -> ScopeEvidenceRecord:
        ts = recorded_at or utc_now_iso()
        seq = len(self._evidence) + 1
        prev = self._evidence[-1].record_hash if self._evidence else GENESIS_DECISION_HASH
        provisional = {
            "seq_no": seq,
            "recorded_at_utc": ts,
            "kind": kind,
            "ref_id": ref_id,
            "summary": summary,
            "payload_digest": payload_digest,
            "prev_hash": prev,
        }
        record_hash = canonical_hash(provisional)
        record = ScopeEvidenceRecord(**provisional, record_hash=record_hash)
        self._evidence.append(record)
        self._append_jsonl(record)
        return record

    def _append_jsonl(self, record: ScopeEvidenceRecord) -> None:
        if self.ledger_path is None:
            return
        try:
            self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record.to_dict(), ensure_ascii=False, sort_keys=True) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            pass

    def verify_ledger(self) -> dict[str, Any]:
        """Verify the evidence hash chain."""
        with self._lock:
            expected_prev = GENESIS_DECISION_HASH
            for idx, rec in enumerate(self._evidence, start=1):
                if rec.seq_no != idx:
                    return {"valid": False, "broken_seq_no": rec.seq_no,
                            "failure_reason": f"Sequence mismatch at {idx}", "head_hash": expected_prev}
                if rec.prev_hash != expected_prev:
                    return {"valid": False, "broken_seq_no": rec.seq_no,
                            "failure_reason": "prev_hash link broken", "head_hash": expected_prev}
                if canonical_hash(rec.body_dict()) != rec.record_hash:
                    return {"valid": False, "broken_seq_no": rec.seq_no,
                            "failure_reason": "record_hash digest mismatch", "head_hash": expected_prev}
                expected_prev = rec.record_hash
            return {"valid": True, "total_records": len(self._evidence), "head_hash": expected_prev}

    def list_evidence(self, limit: int = 200) -> list[dict[str, Any]]:
        """Return evidence records."""
        with self._lock:
            return [r.to_dict() for r in self._evidence[-max(1, limit):]]

    def append_external_evidence(self, kind: str, ref_id: str, summary: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Record a governance event (e.g. a rejected stale retry) in the evidence chain."""
        with self._lock:
            digest = short_digest(payload or {"kind": kind, "ref_id": ref_id, "summary": summary})
            rec = self._append_evidence(kind=kind, ref_id=ref_id, summary=summary, payload_digest=digest)
            return rec.to_dict()

    def export_evidence(self, target_path: str | Path) -> dict[str, Any]:
        """Atomically export decisions + evidence chain as a JSON basis bundle."""
        with self._lock:
            verification = self.verify_ledger()
            payload = {
                "ledger": "release_scope_arbitration",
                "generated_at_utc": utc_now_iso(),
                "chain_valid": verification["valid"],
                "head_hash": verification.get("head_hash"),
                "total_evidence_records": len(self._evidence),
                "decisions": [d.to_dict() for d in self._decisions],
                "evidence": [r.to_dict() for r in self._evidence],
            }
            encoded = (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
            requested = Path(target_path)
            requested.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".scope_evidence_", suffix=".tmp", dir=str(requested.parent))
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
                    "decision_count": len(self._decisions), "evidence_count": len(self._evidence),
                    "chain_valid": verification["valid"], "head_hash": verification.get("head_hash")}

    # ------------------------------------------------------------------ arbitration rules
    def _arbitrate_tide_correction(
        self,
        change: dict[str, Any],
        candidates: list[BatchScopeFingerprint],
    ) -> list[ScopeItemDecision]:
        route = str(change["route_code"])
        voyage = str(change["voyage_id"])
        new_revision = int(change.get("tide_revision", 0) or 0)
        new_tide_digest = str(change.get("tide_basis_digest") or change.get("correction_digest") or "")
        items: list[ScopeItemDecision] = []
        for fp in candidates:
            basis = {
                "change_route": route,
                "change_voyage": voyage,
                "change_tide_revision": new_revision,
                "batch_route": fp.route_code,
                "batch_voyage": fp.voyage_id,
                "batch_tide_revision": fp.tide_revision,
                "batch_tide_basis_digest": fp.tide_basis_digest,
            }
            if fp.route_code != route:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_TIDE_OTHER_ROUTE,
                    [REASON_TIDE_OTHER_ROUTE], basis,
                ))
                continue
            if fp.voyage_id is None:
                # Untagged batches cannot be proven to belong to the corrected voyage; release
                # them but flag the missing tag as a basis caveat (pipeline tags all batches).
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_TIDE_TAG_MISSING,
                    [REASON_TIDE_TAG_MISSING], basis,
                ))
                continue
            if fp.voyage_id != voyage:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_TIDE_OTHER_VOYAGE,
                    [REASON_TIDE_OTHER_VOYAGE], basis,
                ))
                continue
            stale_revision = fp.tide_revision < new_revision
            stale_digest = bool(new_tide_digest and fp.tide_basis_digest and fp.tide_basis_digest != new_tide_digest)
            if stale_revision or stale_digest:
                reasons = [REASON_TIDE_VOYAGE_STALE]
                if stale_digest and not stale_revision:
                    reasons.append("SCOPE_TIDE_BASIS_DIGEST_DIFFERS")
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RECOMPUTE, REASON_TIDE_VOYAGE_STALE, reasons, basis,
                ))
            else:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_TIDE_ALREADY_CURRENT,
                    [REASON_TIDE_ALREADY_CURRENT], basis,
                ))
        return items

    def _arbitrate_contract_change(
        self,
        change: dict[str, Any],
        candidates: list[BatchScopeFingerprint],
    ) -> list[ScopeItemDecision]:
        new_version = int(change.get("contract_version", 0) or 0)
        new_hash = str(change.get("config_hash", ""))
        items: list[ScopeItemDecision] = []
        for fp in candidates:
            basis = {
                "change_contract_version": new_version,
                "change_config_hash": new_hash,
                "batch_contract_version": fp.contract_version,
                "batch_config_hash": fp.config_hash,
                "published": fp.published,
            }
            current = fp.contract_version == new_version and (not new_hash or fp.config_hash == new_hash)
            if current:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_CONTRACT_CURRENT, [REASON_CONTRACT_CURRENT], basis,
                ))
            elif fp.published:
                # Published frames are immutable hash-chained evidence; they are not re-published.
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_CONTRACT_PUBLISHED_IMMUTABLE,
                    [REASON_CONTRACT_PUBLISHED_IMMUTABLE], basis,
                ))
            else:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_BLOCK_PUBLISH, REASON_CONTRACT_STALE_UNPUBLISHED,
                    [REASON_CONTRACT_STALE_UNPUBLISHED], basis,
                ))
        return items

    def _arbitrate_manual(
        self,
        change: dict[str, Any],
        candidates: list[BatchScopeFingerprint],
    ) -> list[ScopeItemDecision]:
        include = set(change.get("include_batch_ids") or [])
        exclude = set(change.get("exclude_batch_ids") or [])
        items: list[ScopeItemDecision] = []
        for fp in candidates:
            basis = {"included_by_operator": fp.batch_id in include, "excluded_by_operator": fp.batch_id in exclude}
            if fp.batch_id in exclude:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_MANUAL_EXCLUDED, [REASON_MANUAL_EXCLUDED], basis,
                ))
            elif fp.batch_id in include:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RECOMPUTE, REASON_MANUAL_INCLUDED, [REASON_MANUAL_INCLUDED], basis,
                ))
            else:
                items.append(ScopeItemDecision(
                    fp.batch_id, fp.request_id, fp.route_code, fp.voyage_id,
                    DECISION_RELEASE_AS_IS, REASON_MANUAL_NOT_SELECTED, [REASON_MANUAL_NOT_SELECTED], basis,
                ))
        return items

    def arbitrate(
        self,
        trigger: str,
        change: dict[str, Any],
        batch_ids: list[str] | None = None,
        *,
        record_evidence: bool = True,
    ) -> ScopeDecision:
        """Adjudicate scope for ``trigger`` (TIDE_CORRECTION / CONTRACT_CHANGE / MANUAL_SCOPE)."""
        with self._lock:
            if batch_ids is not None:
                missing = [bid for bid in batch_ids if bid not in self._batches]
                if missing:
                    raise KeyError(f"Unknown registered batch ids in scope request: {missing}")
                candidates = [self._batches[bid] for bid in batch_ids]
            else:
                candidates = list(self._batches.values())

            if trigger == TRIGGER_TIDE_CORRECTION:
                items = self._arbitrate_tide_correction(change, candidates)
                scope = {k: change.get(k) for k in ("route_code", "voyage_id", "tide_revision", "correction_digest", "tide_basis_digest")}
                criteria = {
                    "match": "same route_code AND same voyage_id AND batch.tide_revision < change.tide_revision "
                             "(or tide basis digest differs)",
                    "default_for_other_voyages": DECISION_RELEASE_AS_IS,
                }
            elif trigger == TRIGGER_CONTRACT_CHANGE:
                items = self._arbitrate_contract_change(change, candidates)
                scope = {k: change.get(k) for k in ("contract_version", "config_hash", "version_tag")}
                criteria = {
                    "match": "unpublished batch whose (contract_version, config_hash) != active contract -> BLOCK_PUBLISH",
                    "published_frames": "immutable evidence, RELEASE_AS_IS (retry still gated by publication guard)",
                }
            elif trigger == TRIGGER_MANUAL:
                items = self._arbitrate_manual(change, candidates)
                scope = {"include_batch_ids": list(change.get("include_batch_ids") or []),
                        "exclude_batch_ids": list(change.get("exclude_batch_ids") or [])}
                criteria = {"match": "operator explicit include/exclude lists"}
            else:
                raise ValueError(f"Unsupported scope trigger: {trigger}")

            affected = [i.batch_id for i in items if i.decision == DECISION_RECOMPUTE]
            released = [i.batch_id for i in items if i.decision == DECISION_RELEASE_AS_IS]
            blocked = [i.batch_id for i in items if i.decision == DECISION_BLOCK_PUBLISH]

            trigger_digest = short_digest({"trigger": trigger, "change": change})
            created = utc_now_iso()
            decision_id = f"SCOPE-{created.replace('-', '').replace(':', '').replace('+00:00', 'Z')}-{trigger_digest[:8]}"
            body = {
                "decision_id": decision_id,
                "trigger": trigger,
                "trigger_digest": trigger_digest,
                "created_at_utc": created,
                "scope": scope,
                "criteria": criteria,
                "items": [i.to_dict() for i in items],
                "affected_batch_ids": affected,
                "released_batch_ids": released,
                "blocked_batch_ids": blocked,
            }
            decision_digest = canonical_hash(body)[:16]
            decision = ScopeDecision(
                decision_id=decision_id,
                trigger=trigger,
                trigger_digest=trigger_digest,
                created_at_utc=created,
                scope=scope,
                criteria=criteria,
                items=items,
                affected_batch_ids=affected,
                released_batch_ids=released,
                blocked_batch_ids=blocked,
                decision_digest=decision_digest,
            )
            self._decisions.append(decision)
            if record_evidence:
                self._append_evidence(
                    kind="SCOPE_DECISION",
                    ref_id=decision_id,
                    summary=(
                        f"{trigger} scope: recompute={len(affected)} blocked={len(blocked)} "
                        f"released={len(released)} total={len(items)}"
                    ),
                    payload_digest=decision_digest,
                    recorded_at=created,
                )
            return decision

    def arbitrate_tide_correction(self, correction: Any, batch_ids: list[str] | None = None) -> ScopeDecision:
        """Convenience entry from a ``TideCorrection``/receipt/dict."""
        if hasattr(correction, "route_code") and not isinstance(correction, dict):
            change = {
                "route_code": correction.route_code,
                "voyage_id": correction.voyage_id,
                "tide_revision": getattr(correction, "revision", 0) or 0,
                "correction_digest": getattr(correction, "correction_digest", ""),
                "tide_basis_digest": getattr(correction, "correction_digest", ""),
            }
        else:
            change = dict(correction)
        return self.arbitrate(TRIGGER_TIDE_CORRECTION, change, batch_ids=batch_ids)

    def get_decision(self, decision_id: str) -> ScopeDecision | None:
        """Look up a recorded decision by id."""
        with self._lock:
            for decision in reversed(self._decisions):
                if decision.decision_id == decision_id:
                    return decision
        return None

    def list_decisions(self, limit: int = 100) -> list[dict[str, Any]]:
        """Return serialized decisions."""
        with self._lock:
            return [d.to_dict() for d in self._decisions[-max(1, limit):]]

    def plan_chunks(self, decision: ScopeDecision, chunk_size: int = 16) -> list[list[str]]:
        """Split the recompute set (RECOMPUTE + BLOCK_PUBLISH) into bounded chunks."""
        ids = decision.recompute_batch_ids
        size = max(1, int(chunk_size))
        return [ids[i : i + size] for i in range(0, len(ids), size)]

    def stats(self) -> dict[str, int]:
        """Return arbiter counters."""
        with self._lock:
            return {
                "batches": len(self._batches),
                "decisions": len(self._decisions),
                "evidence_records": len(self._evidence),
            }
