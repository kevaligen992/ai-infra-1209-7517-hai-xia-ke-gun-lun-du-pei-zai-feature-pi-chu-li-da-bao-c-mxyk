"""Same-voyage tide correction revision CAS guard with hash-chained evidence."""

from __future__ import annotations

from .contracts import (
    COMMIT_ACCEPTED,
    COMMIT_IDEMPOTENT,
    COMMIT_REJECTED,
    GENESIS_EVENT_HASH,
    STALE_TIDE_REVISION_CODE,
    StaleTideRevisionError,
    TideCorrection,
    TideCorrectionReceipt,
    VoyageBatchCommit,
    VoyageCommitReceipt,
    VoyageRevisionEvent,
    VoyageState,
)
from .service import VoyageTideRevisionGuard, digest_payload, utc_now_iso
from .storage import VoyageRevisionStore

# Common-name aliases for callers/tests that name the guard after its CAS role.
VoyageRevisionGuard = VoyageTideRevisionGuard
VoyageTideCasGuard = VoyageTideRevisionGuard

__all__ = [
    "COMMIT_ACCEPTED",
    "COMMIT_IDEMPOTENT",
    "COMMIT_REJECTED",
    "GENESIS_EVENT_HASH",
    "STALE_TIDE_REVISION_CODE",
    "StaleTideRevisionError",
    "TideCorrection",
    "TideCorrectionReceipt",
    "VoyageBatchCommit",
    "VoyageCommitReceipt",
    "VoyageRevisionEvent",
    "VoyageState",
    "VoyageTideRevisionGuard",
    "VoyageRevisionGuard",
    "VoyageTideCasGuard",
    "VoyageRevisionStore",
    "digest_payload",
    "utc_now_iso",
]
