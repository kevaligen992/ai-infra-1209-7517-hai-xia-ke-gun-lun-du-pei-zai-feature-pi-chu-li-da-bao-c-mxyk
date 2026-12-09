"""Unified governance facade for the pre-departure stowage hardening.

Re-exports the three governance primitives introduced for the tide-outage / concurrent
contract / same-voyage correction incident:

* :class:`~ferry_berth_feats.stow_batch_packer.publish.FramePublicationRegistry` -- the
  contract-version publication gate (stale frames are refused);
* :class:`~ferry_berth_feats.voyage_tide_guard.service.VoyageTideRevisionGuard` -- the
  same-voyage tide revision compare-and-set guard;
* :class:`~ferry_berth_feats.release_scope_arbiter.service.ReleaseScopeArbiterService` --
  the recompute/release scope arbiter with hash-chained evidence.

The full end-to-end wiring lives in
:class:`ferry_berth_feats.pipeline.FerryBerthFeaturePipeline`.
"""

from __future__ import annotations

from ferry_berth_feats.release_scope_arbiter.contracts import (
    BatchScopeFingerprint,
    ScopeDecision,
    ScopeItemDecision,
    TRIGGER_CONTRACT_CHANGE,
    TRIGGER_TIDE_CORRECTION,
)
from ferry_berth_feats.release_scope_arbiter.service import ReleaseScopeArbiterService
from ferry_berth_feats.stow_batch_packer.publish import (
    FramePublicationRegistry,
    PublishReceipt,
    StaleFrameContractError,
)
from ferry_berth_feats.voyage_tide_guard.contracts import (
    StaleTideRevisionError,
    TideCorrection,
    VoyageBatchCommit,
    VoyageCommitReceipt,
)
from ferry_berth_feats.voyage_tide_guard.service import VoyageTideRevisionGuard

# Role-based aliases.
FramePublishGate = FramePublicationRegistry
VoyageRevisionCasGuard = VoyageTideRevisionGuard
VoyageRevisionGuard = VoyageTideRevisionGuard
ScopeArbiter = ReleaseScopeArbiterService

__all__ = [
    "FramePublicationRegistry",
    "FramePublishGate",
    "PublishReceipt",
    "StaleFrameContractError",
    "VoyageTideRevisionGuard",
    "VoyageRevisionCasGuard",
    "VoyageRevisionGuard",
    "StaleTideRevisionError",
    "TideCorrection",
    "VoyageBatchCommit",
    "VoyageCommitReceipt",
    "ReleaseScopeArbiterService",
    "ScopeArbiter",
    "BatchScopeFingerprint",
    "ScopeDecision",
    "ScopeItemDecision",
    "TRIGGER_TIDE_CORRECTION",
    "TRIGGER_CONTRACT_CHANGE",
]
