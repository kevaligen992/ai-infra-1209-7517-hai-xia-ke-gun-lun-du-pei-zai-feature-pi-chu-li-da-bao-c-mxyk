"""Publication gate for packed stowage frames under concurrent contract version changes.

A frame carries the ``(contract_version, config_hash)`` of the contract that produced it.
Before a frame is published the gate re-reads the active contract snapshot; if the contract
was concurrently upgraded or rolled back (optimistic version advance / cache invalidation),
the stale-version frame is rejected and never enters the publication registry. Rejected
attempts are retained as evidence.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Callable

from ferry_berth_feats.contract_wal_db import ContractSnapshot

from .contracts import PackedBerthFrame

PUBLISH_ERROR_CODE = "STALE_FRAME_CONTRACT"


class StaleFrameContractError(ValueError):
    """Raised when a packed frame was built against a contract that is no longer active."""

    def __init__(
        self,
        frame: PackedBerthFrame,
        active: ContractSnapshot,
        *,
        detail: str = "",
    ) -> None:
        self.error_code = PUBLISH_ERROR_CODE
        self.frame_request_id = frame.request_id
        self.frame_digest = frame.frame_digest
        self.frame_version = frame.contract_version
        self.frame_hash = frame.config_hash
        self.active_version = active.version
        self.active_hash = active.config_hash
        msg = detail or (
            f"Stale stowage frame {frame.request_id}/{frame.frame_digest} built with contract "
            f"v{frame.contract_version}({frame.config_hash}) but active contract is "
            f"v{active.version}({active.config_hash}); publication refused"
        )
        super().__init__(msg)

    def to_dict(self) -> dict[str, Any]:
        """JSON-compatible error detail."""
        return {
            "error_code": self.error_code,
            "request_id": self.frame_request_id,
            "frame_digest": self.frame_digest,
            "frame_contract_version": self.frame_version,
            "frame_config_hash": self.frame_hash,
            "active_version": self.active_version,
            "active_config_hash": self.active_hash,
            "detail": str(self),
        }


@dataclass(frozen=True)
class PublishReceipt:
    """Immutable receipt proving a frame passed the contract gate and was published."""

    publication_seq: int
    request_id: str
    route_code: str
    frame_digest: str
    contract_version: int
    config_hash: str
    published_at_utc: str
    idempotent_retry: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize publication receipt."""
        return {
            "publication_seq": self.publication_seq,
            "request_id": self.request_id,
            "route_code": self.route_code,
            "frame_digest": self.frame_digest,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "published_at_utc": self.published_at_utc,
            "idempotent_retry": self.idempotent_retry,
        }


def _utc_now() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class FramePublicationRegistry:
    """Thread-safe registry of published frames plus a rejection evidence log."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._receipts_by_digest: dict[str, PublishReceipt] = {}
        self._receipts_by_request: dict[str, PublishReceipt] = {}
        self._rejections: list[dict[str, Any]] = []
        self._seq = 0

    def assert_current(self, frame: PackedBerthFrame, active: ContractSnapshot) -> None:
        """Raise :class:`StaleFrameContractError` unless frame matches the active contract."""
        if frame.contract_version != active.version or frame.config_hash != active.config_hash:
            raise StaleFrameContractError(frame, active)

    def register(self, frame: PackedBerthFrame, active: ContractSnapshot) -> PublishReceipt:
        """Register an already-verified frame (idempotent on identical frame digest)."""
        with self._lock:
            self.assert_current(frame, active)
            existing = self._receipts_by_digest.get(frame.frame_digest)
            if existing is not None:
                return PublishReceipt(
                    publication_seq=existing.publication_seq,
                    request_id=existing.request_id,
                    route_code=existing.route_code,
                    frame_digest=existing.frame_digest,
                    contract_version=existing.contract_version,
                    config_hash=existing.config_hash,
                    published_at_utc=existing.published_at_utc,
                    idempotent_retry=True,
                )
            self._seq += 1
            receipt = PublishReceipt(
                publication_seq=self._seq,
                request_id=frame.request_id,
                route_code=frame.route_code,
                frame_digest=frame.frame_digest,
                contract_version=frame.contract_version,
                config_hash=frame.config_hash,
                published_at_utc=_utc_now(),
            )
            self._receipts_by_digest[frame.frame_digest] = receipt
            self._receipts_by_request[frame.request_id] = receipt
            return receipt

    def reject(self, frame: PackedBerthFrame, active: ContractSnapshot, reason: str = "") -> dict[str, Any]:
        """Record a refused publication attempt as evidence and return the rejection record."""
        with self._lock:
            record = StaleFrameContractError(frame, active, detail=reason).to_dict()
            record["rejected_at_utc"] = _utc_now()
            self._rejections.append(record)
            return record

    def publish(
        self,
        frame: PackedBerthFrame,
        snapshot_provider: Callable[[], ContractSnapshot],
        *,
        lock: threading.RLock | None = None,
    ) -> PublishReceipt:
        """Check active contract under the caller's serialization lock then register.

        ``lock`` should be the WAL store's reentrant lock so the snapshot read and the
        registry insertion linearize against concurrent contract upgrade/rollback
        transactions (which hold the same lock for their whole ``BEGIN IMMEDIATE`` commit).
        """
        ctx = lock if lock is not None else self._lock
        with ctx:
            active = snapshot_provider()
            try:
                return self.register(frame, active)
            except StaleFrameContractError:
                self.reject(frame, active)
                raise

    def publish_batch(
        self,
        frames: list[PackedBerthFrame],
        snapshot_provider: Callable[[], ContractSnapshot],
        *,
        lock: threading.RLock | None = None,
    ) -> list[PublishReceipt]:
        """All-or-nothing batch publication: every frame must match the active contract."""
        if not frames:
            return []
        ctx = lock if lock is not None else self._lock
        with ctx:
            active = snapshot_provider()
            stale = [f for f in frames if f.contract_version != active.version or f.config_hash != active.config_hash]
            if stale:
                for frame in stale:
                    self.reject(frame, active)
                raise StaleFrameContractError(stale[0], active)
            return [self.register(frame, active) for frame in frames]

    def get_by_request(self, request_id: str) -> PublishReceipt | None:
        with self._lock:
            return self._receipts_by_request.get(request_id)

    def get_by_digest(self, frame_digest: str) -> PublishReceipt | None:
        with self._lock:
            return self._receipts_by_digest.get(frame_digest)

    def list_receipts(self) -> list[dict[str, Any]]:
        with self._lock:
            return [r.to_dict() for r in sorted(self._receipts_by_digest.values(), key=lambda r: r.publication_seq)]

    def list_rejections(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._rejections]

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"published": len(self._receipts_by_digest), "rejected": len(self._rejections)}
