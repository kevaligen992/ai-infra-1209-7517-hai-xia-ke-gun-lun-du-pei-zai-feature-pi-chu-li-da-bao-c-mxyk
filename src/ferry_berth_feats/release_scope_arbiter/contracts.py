"""Contracts for release/recompute scope arbitration and its evidence ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

GENESIS_DECISION_HASH = "0" * 64

TRIGGER_TIDE_CORRECTION = "TIDE_CORRECTION"
TRIGGER_CONTRACT_CHANGE = "CONTRACT_CHANGE"
TRIGGER_MANUAL = "MANUAL_SCOPE"

DECISION_RECOMPUTE = "RECOMPUTE"
DECISION_RELEASE_AS_IS = "RELEASE_AS_IS"
DECISION_BLOCK_PUBLISH = "BLOCK_PUBLISH"

# Reason codes retained as the arbitration basis.
REASON_TIDE_VOYAGE_STALE = "SCOPE_TIDE_VOYAGE_REVISION_STALE"
REASON_TIDE_ALREADY_CURRENT = "SCOPE_TIDE_ALREADY_CURRENT"
REASON_TIDE_OTHER_VOYAGE = "SCOPE_TIDE_OTHER_VOYAGE_UNAFFECTED"
REASON_TIDE_OTHER_ROUTE = "SCOPE_TIDE_OTHER_ROUTE_UNAFFECTED"
REASON_TIDE_TAG_MISSING = "SCOPE_VOYAGE_TAG_MISSING"
REASON_CONTRACT_STALE_UNPUBLISHED = "SCOPE_CONTRACT_STALE_UNPUBLISHED"
REASON_CONTRACT_CURRENT = "SCOPE_CONTRACT_CURRENT"
REASON_CONTRACT_PUBLISHED_IMMUTABLE = "SCOPE_PUBLISHED_FRAME_IMMUTABLE"
REASON_MANUAL_INCLUDED = "SCOPE_MANUAL_INCLUDED"
REASON_MANUAL_EXCLUDED = "SCOPE_MANUAL_EXCLUDED"
REASON_MANUAL_NOT_SELECTED = "SCOPE_MANUAL_NOT_SELECTED"


@dataclass(frozen=True)
class BatchScopeFingerprint:
    """Minimal identity/version fingerprint of a registered dispatch batch (one lane/request)."""

    batch_id: str
    request_id: str
    route_code: str
    voyage_id: str | None = None
    lane_count: int = 1
    vehicle_count: int = 0
    manifest_digest: str = ""
    tide_basis_digest: str = ""
    tide_revision: int = 0
    contract_version: int = 3
    config_hash: str = ""
    frame_digest: str = ""
    published: bool = False
    created_at_utc: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize fingerprint."""
        return {
            "batch_id": self.batch_id,
            "request_id": self.request_id,
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "lane_count": self.lane_count,
            "vehicle_count": self.vehicle_count,
            "manifest_digest": self.manifest_digest,
            "tide_basis_digest": self.tide_basis_digest,
            "tide_revision": self.tide_revision,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "published": self.published,
            "created_at_utc": self.created_at_utc,
        }


@dataclass(frozen=True)
class ScopeItemDecision:
    """Per-batch arbitration outcome with the exact matching rule as basis."""

    batch_id: str
    request_id: str
    route_code: str
    voyage_id: str | None
    decision: str
    matched_rule: str
    reason_codes: list[str] = field(default_factory=list)
    basis: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize item decision."""
        return {
            "batch_id": self.batch_id,
            "request_id": self.request_id,
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "decision": self.decision,
            "matched_rule": self.matched_rule,
            "reason_codes": list(self.reason_codes),
            "basis": dict(self.basis),
        }


@dataclass(frozen=True)
class ScopeDecision:
    """Adjudicated release/recompute scope for one change event, with decision digest."""

    decision_id: str
    trigger: str
    trigger_digest: str
    created_at_utc: str
    scope: dict[str, Any]
    criteria: dict[str, Any]
    items: list[ScopeItemDecision]
    affected_batch_ids: list[str]
    released_batch_ids: list[str]
    blocked_batch_ids: list[str]
    decision_digest: str

    @property
    def recompute_batch_ids(self) -> list[str]:
        """Batches that must be recomputed: explicit RECOMPUTE plus stale unpublished blocks."""
        return list(self.affected_batch_ids) + list(self.blocked_batch_ids)

    def to_dict(self) -> dict[str, Any]:
        """Serialize full scope decision including per-item basis."""
        return {
            "decision_id": self.decision_id,
            "trigger": self.trigger,
            "trigger_digest": self.trigger_digest,
            "created_at_utc": self.created_at_utc,
            "scope": dict(self.scope),
            "criteria": dict(self.criteria),
            "items": [i.to_dict() for i in self.items],
            "affected_batch_ids": list(self.affected_batch_ids),
            "released_batch_ids": list(self.released_batch_ids),
            "blocked_batch_ids": list(self.blocked_batch_ids),
            "recompute_batch_ids": self.recompute_batch_ids,
            "counts": {
                "total": len(self.items),
                "recompute": len(self.affected_batch_ids),
                "released": len(self.released_batch_ids),
                "blocked": len(self.blocked_batch_ids),
            },
            "decision_digest": self.decision_digest,
        }


@dataclass(frozen=True)
class ScopeEvidenceRecord:
    """Hash-chained evidence ledger entry for a scope decision or governance event."""

    seq_no: int
    recorded_at_utc: str
    kind: str
    ref_id: str
    summary: str
    payload_digest: str
    prev_hash: str
    record_hash: str

    def body_dict(self) -> dict[str, Any]:
        """Canonical body for hashing."""
        return {
            "seq_no": self.seq_no,
            "recorded_at_utc": self.recorded_at_utc,
            "kind": self.kind,
            "ref_id": self.ref_id,
            "summary": self.summary,
            "payload_digest": self.payload_digest,
            "prev_hash": self.prev_hash,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize evidence record."""
        payload = self.body_dict()
        payload["record_hash"] = self.record_hash
        return payload
