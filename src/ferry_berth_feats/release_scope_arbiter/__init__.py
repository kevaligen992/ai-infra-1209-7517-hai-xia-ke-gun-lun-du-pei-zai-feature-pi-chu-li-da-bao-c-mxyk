"""Release-scope arbitration: decide recompute vs release and retain evidence."""

from __future__ import annotations

from .contracts import (
    DECISION_BLOCK_PUBLISH,
    DECISION_RECOMPUTE,
    DECISION_RELEASE_AS_IS,
    GENESIS_DECISION_HASH,
    TRIGGER_CONTRACT_CHANGE,
    TRIGGER_MANUAL,
    TRIGGER_TIDE_CORRECTION,
    BatchScopeFingerprint,
    ScopeDecision,
    ScopeEvidenceRecord,
    ScopeItemDecision,
)
from .service import ReleaseScopeArbiterService, canonical_hash, short_digest, utc_now_iso

# Common-name aliases.
ScopeArbiterService = ReleaseScopeArbiterService
ScopeArbiter = ReleaseScopeArbiterService
RecomputeScopeArbiter = ReleaseScopeArbiterService
ReleaseScopeArbiter = ReleaseScopeArbiterService

__all__ = [
    "DECISION_BLOCK_PUBLISH",
    "DECISION_RECOMPUTE",
    "DECISION_RELEASE_AS_IS",
    "GENESIS_DECISION_HASH",
    "TRIGGER_CONTRACT_CHANGE",
    "TRIGGER_MANUAL",
    "TRIGGER_TIDE_CORRECTION",
    "BatchScopeFingerprint",
    "ScopeDecision",
    "ScopeEvidenceRecord",
    "ScopeItemDecision",
    "ReleaseScopeArbiterService",
    "ScopeArbiterService",
    "ScopeArbiter",
    "RecomputeScopeArbiter",
    "ReleaseScopeArbiter",
    "canonical_hash",
    "short_digest",
    "utc_now_iso",
]
