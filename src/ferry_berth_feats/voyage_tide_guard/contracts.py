"""Contracts for same-voyage tide correction revision CAS governance."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

GENESIS_EVENT_HASH = "0" * 64

STALE_TIDE_REVISION_CODE = "STALE_TIDE_REVISION"
VOYAGE_RESULT_CONFLICT_CODE = "VOYAGE_RESULT_REVISION_CONFLICT"
STALE_CORRECTION_CODE = "STALE_TIDE_CORRECTION"

COMMIT_ACCEPTED = "COMMITTED"
COMMIT_IDEMPOTENT = "IDEMPOTENT_RETRY"
COMMIT_REJECTED = "REJECTED_STALE_REVISION"


class StaleTideRevisionError(ValueError):
    """Raised when an old voyage batch retry would overwrite a newer tide-corrected result."""

    def __init__(
        self,
        *,
        route_code: str,
        voyage_id: str,
        incoming_revision: int,
        current_revision: int,
        error_code: str = STALE_TIDE_REVISION_CODE,
        current_result_digest: str | None = None,
        detail: str = "",
    ) -> None:
        self.error_code = error_code
        self.route_code = route_code
        self.voyage_id = voyage_id
        self.incoming_revision = int(incoming_revision)
        self.current_revision = int(current_revision)
        self.current_result_digest = current_result_digest
        msg = detail or (
            f"Voyage {route_code}/{voyage_id} has tide revision {current_revision} "
            f"(result={current_result_digest}); batch retry at revision {incoming_revision} "
            f"is stale and must not overwrite the newer result"
        )
        super().__init__(msg)

    def to_dict(self) -> dict[str, Any]:
        """JSON-compatible error detail."""
        return {
            "error_code": self.error_code,
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "incoming_revision": self.incoming_revision,
            "current_revision": self.current_revision,
            "current_result_digest": self.current_result_digest,
            "detail": str(self),
        }


@dataclass(frozen=True)
class TideCorrection:
    """An official/corrected tide reading for one specific voyage."""

    route_code: str
    voyage_id: str
    corrected_tide_m: float
    corrected_swell_m: float = 0.0
    correction_id: str | None = None
    source_station_id: str | None = None
    corrected_at_utc: str | None = None
    revision: int | None = None
    operator: str = ""
    note: str = "tide_correction"

    def basis_dict(self) -> dict[str, Any]:
        """Canonical correction basis used for digests and scope matching."""
        return {
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "corrected_tide_m": round(float(self.corrected_tide_m), 6),
            "corrected_swell_m": round(float(self.corrected_swell_m), 6),
            "correction_id": self.correction_id,
            "source_station_id": self.source_station_id,
            "revision": self.revision,
        }


@dataclass(frozen=True)
class TideCorrectionReceipt:
    """Receipt after registering a tide correction and advancing the voyage revision."""

    route_code: str
    voyage_id: str
    revision: int
    correction_id: str
    correction_digest: str
    corrected_tide_m: float
    corrected_swell_m: float
    recorded_at_utc: str
    idempotent_retry: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize correction receipt."""
        return {
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "revision": self.revision,
            "correction_id": self.correction_id,
            "correction_digest": self.correction_digest,
            "corrected_tide_m": round(self.corrected_tide_m, 6),
            "corrected_swell_m": round(self.corrected_swell_m, 6),
            "recorded_at_utc": self.recorded_at_utc,
            "idempotent_retry": self.idempotent_retry,
        }


@dataclass(frozen=True)
class VoyageBatchCommit:
    """A batch result submission for a voyage, tagged with the tide revision it was built on."""

    route_code: str
    voyage_id: str
    tide_revision: int
    result_digest: str
    batch_id: str | None = None
    request_id: str | None = None
    tide_basis_digest: str | None = None
    contract_version: int | None = None
    config_hash: str | None = None
    vehicle_count: int = 0
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class VoyageCommitReceipt:
    """CAS outcome of a voyage batch commit."""

    route_code: str
    voyage_id: str
    tide_revision: int
    result_digest: str
    action: str
    committed_at_utc: str
    batch_id: str | None = None
    request_id: str | None = None
    commit_seq: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize commit receipt."""
        return {
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "tide_revision": self.tide_revision,
            "result_digest": self.result_digest,
            "action": self.action,
            "committed_at_utc": self.committed_at_utc,
            "batch_id": self.batch_id,
            "request_id": self.request_id,
            "commit_seq": self.commit_seq,
        }


@dataclass
class VoyageState:
    """Latest revision/result state for one (route, voyage) key."""

    route_code: str
    voyage_id: str
    tide_revision: int = 0
    result_revision: int = 0
    latest_result_digest: str | None = None
    latest_batch_id: str | None = None
    latest_request_id: str | None = None
    latest_contract_version: int | None = None
    latest_config_hash: str | None = None
    latest_correction_digest: str | None = None
    latest_correction: dict[str, Any] | None = None
    correction_count: int = 0
    commit_count: int = 0
    rejected_count: int = 0
    updated_at_utc: str | None = None

    def key(self) -> tuple[str, str]:
        return (self.route_code, self.voyage_id)

    def to_dict(self) -> dict[str, Any]:
        """Serialize voyage state."""
        return {
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "tide_revision": self.tide_revision,
            "result_revision": self.result_revision,
            "latest_result_digest": self.latest_result_digest,
            "latest_batch_id": self.latest_batch_id,
            "latest_request_id": self.latest_request_id,
            "latest_contract_version": self.latest_contract_version,
            "latest_config_hash": self.latest_config_hash,
            "latest_correction_digest": self.latest_correction_digest,
            "latest_correction": dict(self.latest_correction or {}),
            "correction_count": self.correction_count,
            "commit_count": self.commit_count,
            "rejected_count": self.rejected_count,
            "updated_at_utc": self.updated_at_utc,
        }


@dataclass(frozen=True)
class VoyageRevisionEvent:
    """Hash-chained audit event for corrections, commits, and rejected retries."""

    seq_no: int
    recorded_at_utc: str
    event_kind: str
    route_code: str
    voyage_id: str
    revision: int
    status: str
    detail: str
    payload_digest: str
    prev_hash: str
    event_hash: str

    def body_dict(self) -> dict[str, Any]:
        """Canonical body used for the event hash."""
        return {
            "seq_no": self.seq_no,
            "recorded_at_utc": self.recorded_at_utc,
            "event_kind": self.event_kind,
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "revision": self.revision,
            "status": self.status,
            "detail": self.detail,
            "payload_digest": self.payload_digest,
            "prev_hash": self.prev_hash,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize event including its hash."""
        payload = self.body_dict()
        payload["event_hash"] = self.event_hash
        return payload
