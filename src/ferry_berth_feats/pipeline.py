"""End-to-end orchestration pipeline wiring all Ro-Ro berth feature subsystems.

Governance hardening integrated here:
* tide-fallback-aligned batch packing (packer recomputes tide-derived draft features from
  the resolved mux decision and route hydrography);
* contract-version publication gate with WAL-lock linearization (stale frames never publish);
* same-voyage tide revision CAS (old batch retries cannot overwrite corrected results);
* release-scope arbitration with hash-chained evidence and chunked scoped recompute.
"""

from __future__ import annotations

import json
import os
import tracemalloc
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ferry_berth_feats.draft_schema_bridge.service import DraftSchemaBridgeService
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.ferry_contract_vault.service import FerryContractVaultService
from ferry_berth_feats.ferry_drift_probe.service import FerryDriftProbeService
from ferry_berth_feats.gauge_outage_mux.service import GaugeOutageMuxService
from ferry_berth_feats.release_scope_arbiter.contracts import (
    BatchScopeFingerprint,
    ScopeDecision,
)
from ferry_berth_feats.release_scope_arbiter.service import ReleaseScopeArbiterService
from ferry_berth_feats.roro_feat_audit.service import RoroFeatAuditService
from ferry_berth_feats.roro_stream_guard.service import RoroStreamGuardService
from ferry_berth_feats.stow_batch_packer.contracts import (
    StowPackRequest,
    TideHydroContext,
)
from ferry_berth_feats.stow_batch_packer.publish import (
    FramePublicationRegistry,
    PublishReceipt,
    StaleFrameContractError,
)
from ferry_berth_feats.stow_batch_packer.service import StowBatchPackerService, canonical_digest
from ferry_berth_feats.tide_welford_stat.service import TideWelfordStatService
from ferry_berth_feats.voyage_tide_guard.contracts import (
    TideCorrection,
    VoyageBatchCommit,
)
from ferry_berth_feats.voyage_tide_guard.service import VoyageTideRevisionGuard


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_config_path() -> Path:
    env_path = os.environ.get("FERRY_CONFIG_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "ferry_contract.json"


def _default_baselines_path() -> Path:
    env_path = os.environ.get("FERRY_BASELINES_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "berth_baselines_seed.json"


def _default_db_path() -> Path:
    env_path = os.environ.get("FERRY_DB_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "runtime" / "ferry_contracts.sqlite"


def correction_to_tide_correction(correction: dict[str, Any] | TideCorrection) -> TideCorrection:
    """Normalize a dict/object tide correction into :class:`TideCorrection`."""
    if isinstance(correction, TideCorrection):
        return correction
    payload = dict(correction)
    revision = payload.get("revision", payload.get("tide_revision"))
    return TideCorrection(
        route_code=str(payload["route_code"]),
        voyage_id=str(payload["voyage_id"]),
        corrected_tide_m=float(payload["corrected_tide_m"]),
        corrected_swell_m=float(payload.get("corrected_swell_m", 0.0) or 0.0),
        correction_id=payload.get("correction_id"),
        source_station_id=payload.get("source_station_id"),
        corrected_at_utc=payload.get("corrected_at_utc"),
        revision=int(revision) if revision is not None else None,
        operator=str(payload.get("operator", "")),
        note=str(payload.get("note", "tide_correction")),
    )


def inject_correction_observation(
    observations: list[dict[str, Any]],
    route_code: str,
    correction: dict[str, Any] | TideCorrection,
    baseline: Any | None = None,
) -> list[dict[str, Any]]:
    """Inject an authoritative corrected reading as the route primary gauge observation.

    The corrected value replaces any existing observation for the primary station so the
    mux Tier-1 path (or the explicit correction basis) carries the correction through bridge
    alignment and packing.
    """
    corr = correction_to_tide_correction(correction)
    if baseline is not None and getattr(baseline, "primary_gauge_id", None):
        station_id = str(corr.source_station_id or baseline.primary_gauge_id)
    else:
        station_id = str(corr.source_station_id or f"TG-{route_code[:3]}-01")
    injected = {
        "station_id": station_id,
        "status": "ONLINE",
        "age_minutes": 0.0,
        "tide_height_m": float(corr.corrected_tide_m),
        "swell_height_m": float(corr.corrected_swell_m),
        "wind_cross_mps": 5.0,
        "berth_surge_cm": 6.0,
        "tide_correction_id": corr.correction_id or f"CORR-{corr.voyage_id}",
    }
    replaced = False
    out: list[dict[str, Any]] = []
    for obs in observations or []:
        if isinstance(obs, dict) and str(obs.get("station_id", "")) == station_id:
            out.append(dict(injected))
            replaced = True
        else:
            out.append(dict(obs) if isinstance(obs, dict) else obs)
    if not replaced:
        out.insert(0, injected)
    return out


@dataclass
class _DispatchRecord:
    """Stored original dispatch inputs enabling scoped recompute without re-ingestion."""

    batch_id: str
    route_code: str
    voyage_id: str | None
    kwargs: dict[str, Any] = field(default_factory=dict)
    last_frame_digest: str = ""
    last_contract_version: int = 0
    last_config_hash: str = ""
    created_at_utc: str = ""


class FerryBerthFeaturePipeline:
    """Coordinates contract versioning, causal cutoff, bridging, muxing, packing, governance, and audit."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_path: str | Path | None = None,
        baselines_path: str | Path | None = None,
        *,
        voyage_ledger_path: str | Path | None = None,
        scope_ledger_path: str | Path | None = None,
        voyage_db_path: str | Path | None = None,
    ) -> None:
        cfg_file = Path(config_path) if config_path else _default_config_path()
        base_file = Path(baselines_path) if baselines_path else _default_baselines_path()
        db_target = Path(db_path) if db_path else _default_db_path()
        voyage_db_target = (
            Path(voyage_db_path)
            if voyage_db_path is not None
            else db_target.with_name(f"{db_target.stem}_voyage.sqlite")
        )

        baselines_seed = json.loads(base_file.read_text(encoding="utf-8")) if base_file.is_file() else {"routes": {}}
        self.baselines_seed = baselines_seed

        self.stream_guard = RoroStreamGuardService()
        self.schema_bridge = DraftSchemaBridgeService()
        self.tide_welford = TideWelfordStatService()
        self.gauge_mux = GaugeOutageMuxService.from_seed_dict(baselines_seed)
        self.batch_packer = StowBatchPackerService()
        self.feat_audit = RoroFeatAuditService()
        self.drift_probe = FerryDriftProbeService()

        # Governance subsystems (voyage CAS is durable next to the contract WAL db so
        # sequential CLI/worker retries share the same monotonic revision state).
        self.publish_registry = FramePublicationRegistry()
        self.voyage_guard = VoyageTideRevisionGuard(
            ledger_path=voyage_ledger_path, db_path=voyage_db_target
        )
        self.scope_arbiter = ReleaseScopeArbiterService(ledger_path=scope_ledger_path)
        self._dispatch_records: dict[str, _DispatchRecord] = {}

        seed_cfg: dict[str, Any] | Path | None = cfg_file if cfg_file.is_file() else None
        self.contract_vault = FerryContractVaultService(
            db_path=db_target,
            seed_config=seed_cfg,
            bridge_service=self.schema_bridge,
            mux_service=self.gauge_mux,
            audit_service=self.feat_audit,
        )

    # ------------------------------------------------------------------ helpers
    def hydro_context_for_route(self, route_code: str) -> TideHydroContext:
        """Build the packer alignment context from route baseline + active bridge contract."""
        baseline = self.gauge_mux.baselines.get(route_code)
        bridge_cfg = self.schema_bridge.config
        return TideHydroContext(
            chart_depth_m=baseline.chart_depth_m if baseline else 7.9,
            apron_elev_m=baseline.apron_elev_m if baseline else 4.25,
            ramp_length_m=float(bridge_cfg.ramp_length_m),
            max_draft_m=float(bridge_cfg.max_draft_m),
            axle_load_limit_ton=float(bridge_cfg.axle_load_limit_ton),
            ramp_angle_limit_deg=float(bridge_cfg.ramp_angle_limit_deg),
            min_under_keel_clearance_m=float(bridge_cfg.min_under_keel_clearance_m),
        )

    @staticmethod
    def _tide_basis_digest(mux_decision: Any) -> str:
        return canonical_digest({
            "tide": round(float(mux_decision.resolved_tide_m), 6),
            "swell": round(float(mux_decision.resolved_swell_m), 6),
            "source": mux_decision.source_station_id,
            "tier": mux_decision.selected_tier,
        })

    def publish_frame(self, frame: Any):
        """Gate + register one frame against the active contract under the WAL lock."""
        with self.contract_vault.store.serialization_lock() as lock:
            return self.publish_registry.publish(
                frame,
                self.contract_vault.store.get_active,
                lock=lock,
            )

    def publish_frames(self, frames: list[Any]):
        """All-or-nothing publication of a batch of frames against the active contract."""
        with self.contract_vault.store.serialization_lock() as lock:
            return self.publish_registry.publish_batch(
                frames,
                self.contract_vault.store.get_active,
                lock=lock,
            )

    def govern_packed_batch(
        self,
        frames: list[Any],
        tide_revisions: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        """Govern a multi-request pack batch in one linearized tail.

        Performs, under the WAL serialization lock:
        1. all-frame contract-current check (stale contract -> :class:`StaleFrameContractError`,
           nothing is published);
        2. same-voyage tide revision CAS for frames carrying ``voyage_id`` and a revision
           (stale retry -> :class:`StaleTideRevisionError`, nothing overwritten);
        3. publication registry insertion.

        Also registers scope fingerprints so later tide/contract change arbitration covers
        packing-interface batches. Returns receipts and per-request voyage commit receipts.
        """
        revisions = dict(tide_revisions or {})
        voyage_commits: dict[str, dict[str, Any]] = {}
        receipts: list[PublishReceipt] = []
        with self.contract_vault.store.serialization_lock():
            snap = self.contract_vault.store.get_active()
            stale = [
                f for f in frames
                if f.contract_version != snap.version or f.config_hash != snap.config_hash
            ]
            if stale:
                for frame in stale:
                    self.publish_registry.reject(frame, snap)
                    self.scope_arbiter.append_external_evidence(
                        "PUBLISH_REJECTED_STALE_CONTRACT",
                        frame.request_id,
                        f"pack frame {frame.frame_digest} rejected under active contract v{snap.version}",
                        frame.to_dict(),
                    )
                raise StaleFrameContractError(stale[0], snap)

            for frame in frames:
                rev = revisions.get(frame.request_id)
                if frame.voyage_id is not None and rev is not None:
                    commit = VoyageBatchCommit(
                        route_code=frame.route_code,
                        voyage_id=frame.voyage_id,
                        tide_revision=int(rev),
                        result_digest=frame.frame_digest,
                        batch_id=frame.request_id,
                        request_id=frame.request_id,
                        tide_basis_digest=canonical_digest({
                            "tide": round(frame.resolved_tide_m, 6),
                            "swell": round(frame.resolved_swell_m, 6),
                        }),
                        contract_version=frame.contract_version,
                        config_hash=frame.config_hash,
                        vehicle_count=frame.valid_count,
                    )
                    receipt = self.voyage_guard.commit_batch(commit)
                    voyage_commits[frame.request_id] = receipt.to_dict()

            for frame in frames:
                receipts.append(self.publish_registry.register(frame, snap))

        for frame in frames:
            rev = revisions.get(frame.request_id, 0)
            self.scope_arbiter.register_batch(BatchScopeFingerprint(
                batch_id=frame.request_id,
                request_id=frame.request_id,
                route_code=frame.route_code,
                voyage_id=frame.voyage_id,
                lane_count=1,
                vehicle_count=frame.valid_count,
                frame_digest=frame.frame_digest,
                tide_revision=int(rev or 0),
                contract_version=frame.contract_version,
                config_hash=frame.config_hash,
                published=True,
            ))
        return {
            "publications": [r.to_dict() for r in receipts],
            "voyage_commits": voyage_commits,
            "publish_stats": self.publish_registry.stats(),
        }

    # ------------------------------------------------------------------ main flow
    def featurize_dispatch(
        self,
        request_id: str,
        route_code: str,
        decision_ts: float | str,
        raw_vehicles: list[dict[str, Any]],
        gauge_observations: list[dict[str, Any]],
        telemetry_history: list[dict[str, Any]] | None = None,
        use_cache: bool = True,
        voyage_id: str | None = None,
        tide_revision: int | None = None,
        tide_correction: dict[str, Any] | TideCorrection | None = None,
        govern: bool = True,
    ) -> dict[str, Any]:
        """Execute full causal feature pipeline for a berth dispatch request."""
        effective_observations = list(gauge_observations or [])
        correction_revision: int | None = None
        correction_digest: str | None = None
        if tide_correction is not None:
            correction_bundle = self.record_tide_correction(tide_correction, auto_arbitrate=False)
            correction_receipt = correction_bundle["correction"]
            correction_revision = int(correction_receipt["revision"])
            correction_digest = correction_receipt["correction_digest"]
            baseline_for_corr = self.gauge_mux.baselines.get(route_code)
            effective_observations = inject_correction_observation(
                effective_observations, route_code, tide_correction, baseline_for_corr
            )
            if tide_revision is None:
                tide_revision = correction_revision

        stream_res = self.stream_guard.filter_stream(
            raw_rows=raw_vehicles,
            decision_ts=decision_ts,
            route_code=route_code,
        )
        welford_report = self.tide_welford.fit_and_standardize(telemetry_history or [])
        mux_decision = self.gauge_mux.resolve_hydrology(
            route_code=route_code,
            observations=effective_observations,
            use_cache=use_cache,
        )

        baseline = self.gauge_mux.baselines.get(route_code)
        chart_depth = baseline.chart_depth_m if baseline else 7.8
        apron_elev = baseline.apron_elev_m if baseline else 4.2
        hydro = self.hydro_context_for_route(route_code)

        bridged_vehicles = [
            self.schema_bridge.bridge_record(
                payload=rec.payload,
                tide_height_m=mux_decision.resolved_tide_m,
                chart_depth_m=chart_depth,
                berth_apron_elev_m=apron_elev,
                use_cache=use_cache,
            )
            for rec in stream_res.accepted_records
        ]

        pack_req = StowPackRequest(
            request_id=request_id,
            route_code=route_code,
            vehicles=bridged_vehicles,
            mux_decision=mux_decision,
            hydro=hydro,
            voyage_id=voyage_id,
        )
        packed = self.batch_packer.pack_batch([pack_req])
        frame = packed.frames[0]

        combined_reasons = sorted(set(stream_res.reason_codes + mux_decision.reason_codes + welford_report.warning_codes))

        voyage_receipt_dict: dict[str, Any] | None = None
        publication_dict: dict[str, Any] | None = None

        if govern:
            # Single linearization point: contract gate -> voyage CAS -> audit -> publication.
            with self.contract_vault.store.serialization_lock():
                snap = self.contract_vault.store.get_active()
                try:
                    self.publish_registry.assert_current(frame, snap)
                except StaleFrameContractError:
                    self.publish_registry.reject(frame, snap)
                    self.scope_arbiter.append_external_evidence(
                        "PUBLISH_REJECTED_STALE_CONTRACT",
                        request_id,
                        f"frame {frame.frame_digest} rejected under active contract v{snap.version}",
                        frame.to_dict(),
                    )
                    raise

                voyage_receipt = None
                if voyage_id is not None:
                    rev = int(
                        tide_revision
                        if tide_revision is not None
                        else self.voyage_guard.current_tide_revision(route_code, voyage_id)
                    )
                    commit = VoyageBatchCommit(
                        route_code=route_code,
                        voyage_id=voyage_id,
                        tide_revision=rev,
                        result_digest=frame.frame_digest,
                        batch_id=request_id,
                        request_id=request_id,
                        tide_basis_digest=correction_digest or self._tide_basis_digest(mux_decision),
                        contract_version=frame.contract_version,
                        config_hash=frame.config_hash,
                        vehicle_count=frame.valid_count,
                    )
                    voyage_receipt = self.voyage_guard.commit_batch(commit)
                    voyage_receipt_dict = voyage_receipt.to_dict()

                audit_entry = self.feat_audit.record_frame(
                    frame=frame,
                    stream_result=stream_res,
                    reason_codes=combined_reasons,
                )
                publication = self.publish_registry.register(frame, snap)
                publication_dict = publication.to_dict()
        else:
            audit_entry = self.feat_audit.record_frame(
                frame=frame,
                stream_result=stream_res,
                reason_codes=combined_reasons,
            )

        chain_check = self.feat_audit.verify_chain()
        snap = self.contract_vault.current_snapshot()

        if govern:
            tide_rev_for_scope = int(tide_revision if tide_revision is not None else (
                voyage_receipt.tide_revision if voyage_receipt is not None else 0
            )) if voyage_id is not None else 0
            fingerprint = BatchScopeFingerprint(
                batch_id=request_id,
                request_id=request_id,
                route_code=route_code,
                voyage_id=voyage_id,
                lane_count=1,
                vehicle_count=frame.valid_count,
                manifest_digest=stream_res.causal_digest,
                tide_basis_digest=correction_digest or self._tide_basis_digest(mux_decision),
                tide_revision=tide_rev_for_scope,
                contract_version=frame.contract_version,
                config_hash=frame.config_hash,
                frame_digest=frame.frame_digest,
                published=publication_dict is not None,
            )
            self.scope_arbiter.register_batch(fingerprint)
            self._dispatch_records[request_id] = _DispatchRecord(
                batch_id=request_id,
                route_code=route_code,
                voyage_id=voyage_id,
                kwargs={
                    "request_id": request_id,
                    "route_code": route_code,
                    "decision_ts": decision_ts,
                    "raw_vehicles": raw_vehicles,
                    "gauge_observations": gauge_observations,
                    "telemetry_history": telemetry_history,
                    "use_cache": use_cache,
                },
                last_frame_digest=frame.frame_digest,
                last_contract_version=frame.contract_version,
                last_config_hash=frame.config_hash,
                created_at_utc=audit_entry.recorded_at_utc,
            )

        return {
            "request_id": request_id,
            "route_code": route_code,
            "contract_version": snap.version,
            "version_tag": snap.version_tag,
            "config_hash": snap.config_hash,
            "degraded_storage": self.contract_vault.store.degraded_storage,
            "fallback_reason": self.contract_vault.store.fallback_reason,
            "causal_guard": {
                "accepted_count": len(stream_res.accepted_records),
                "pruned_future_count": stream_res.pruned_future_count,
                "dropped_stale_count": stream_res.dropped_stale_count,
                "dropped_invalid_count": stream_res.dropped_invalid_count,
                "stripped_leak_fields": stream_res.stripped_leak_fields,
                "causal_digest": stream_res.causal_digest,
            },
            "tide_welford": {
                "row_count": welford_report.row_count,
                "zero_variance_channels": welford_report.zero_variance_channels,
                "channel_stats": welford_report.channel_stats,
            },
            "gauge_mux": mux_decision.to_dict(),
            "hydro_context": hydro.to_dict(),
            "bridged_vehicles": [v.to_dict() for v in bridged_vehicles],
            "packed_frame": frame.to_dict(),
            "reason_codes": combined_reasons,
            "audit_entry": audit_entry.to_dict(),
            "audit_chain_valid": chain_check.valid,
            "publication": publication_dict,
            "voyage_commit": voyage_receipt_dict,
            "governance": {
                "voyage_id": voyage_id,
                "tide_revision": tide_revision,
                "correction_revision": correction_revision,
                "publish_stats": self.publish_registry.stats(),
                "voyage_stats": self.voyage_guard.stats(),
                "scope_stats": self.scope_arbiter.stats(),
            },
        }

    # ------------------------------------------------------------------ governance ops
    def record_tide_correction(
        self,
        correction: dict[str, Any] | TideCorrection,
        *,
        auto_arbitrate: bool = True,
    ) -> dict[str, Any]:
        """Register a same-voyage tide correction and (by default) adjudicate scope."""
        corr = correction_to_tide_correction(correction)
        receipt = self.voyage_guard.register_correction(corr)
        decision_dict: dict[str, Any] | None = None
        if auto_arbitrate:
            decision = self.scope_arbiter.arbitrate_tide_correction(receipt)
            decision_dict = decision.to_dict()
        return {
            "correction": receipt.to_dict(),
            "scope_decision": decision_dict,
            "voyage_chain": self.voyage_guard.verify_chain(),
            "scope_ledger": self.scope_arbiter.verify_ledger(),
        }

    def arbitrate_release_scope(
        self,
        trigger: str,
        change: dict[str, Any],
        batch_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """Adjudicate recompute/release scope for a change event and retain evidence."""
        decision = self.scope_arbiter.arbitrate(trigger, change, batch_ids=batch_ids)
        return decision.to_dict()

    def get_scope_decision(self, decision_id: str) -> dict[str, Any] | None:
        decision = self.scope_arbiter.get_decision(decision_id)
        return decision.to_dict() if decision is not None else None

    def run_scoped_recompute(
        self,
        decision: ScopeDecision | str | dict[str, Any],
        chunk_size: int = 16,
    ) -> dict[str, Any]:
        """Recompute only the batches adjudicated as affected/blocked, in bounded chunks.

        Unaffected voyages/batches are never replayed. Each chunk is profiled with
        tracemalloc to evidence the memory-bounded partial recompute.
        """
        if isinstance(decision, ScopeDecision):
            scope_decision = decision
        elif isinstance(decision, str):
            scope_decision = self.scope_arbiter.get_decision(decision)
            if scope_decision is None:
                raise KeyError(f"Unknown scope decision id: {decision}")
        else:
            decision_id = decision.get("decision_id")
            scope_decision = self.scope_arbiter.get_decision(str(decision_id)) if decision_id else None
            if scope_decision is None:
                raise KeyError("Scope recompute requires a recorded decision_id or ScopeDecision")

        chunks = self.scope_arbiter.plan_chunks(scope_decision, chunk_size=chunk_size)
        results: list[dict[str, Any]] = []
        max_chunk_peak = 0
        succeeded = 0
        failed = 0

        correction_state = None
        if scope_decision.trigger == "TIDE_CORRECTION":
            route = scope_decision.scope.get("route_code")
            voyage = scope_decision.scope.get("voyage_id")
            if route and voyage:
                correction_state = self.voyage_guard.get_state(str(route), str(voyage))

        for chunk_index, chunk_ids in enumerate(chunks):
            tracemalloc.start()
            try:
                for batch_id in chunk_ids:
                    record = self._dispatch_records.get(batch_id)
                    if record is None:
                        failed += 1
                        outcome = {
                            "batch_id": batch_id,
                            "status": "MISSING_DISPATCH_RECORD",
                            "error_code": "MISSING_DISPATCH_RECORD",
                        }
                        results.append(outcome)
                        self.scope_arbiter.append_external_evidence(
                            "SCOPE_RECOMPUTE_SKIPPED", batch_id,
                            "no stored dispatch inputs for batch",
                            {"decision_id": scope_decision.decision_id},
                        )
                        continue
                    overrides: dict[str, Any] = {}
                    if scope_decision.trigger == "TIDE_CORRECTION" and correction_state is not None:
                        latest_corr = correction_state.latest_correction or {}
                        corrected = {
                            "route_code": record.route_code,
                            "voyage_id": record.voyage_id or scope_decision.scope.get("voyage_id"),
                            "corrected_tide_m": latest_corr.get("corrected_tide_m", correction_state.tide_revision),
                            "corrected_swell_m": latest_corr.get("corrected_swell_m", 0.0),
                            "correction_id": latest_corr.get("correction_id"),
                            "revision": correction_state.tide_revision,
                        }
                        if corrected["voyage_id"] is None:
                            corrected["voyage_id"] = scope_decision.scope.get("voyage_id")
                        overrides["voyage_id"] = corrected["voyage_id"]
                        overrides["tide_revision"] = correction_state.tide_revision
                        overrides["tide_correction"] = corrected
                        overrides["gauge_observations"] = inject_correction_observation(
                            record.kwargs.get("gauge_observations", []),
                            record.route_code,
                            corrected,
                            self.gauge_mux.baselines.get(record.route_code),
                        )
                    elif scope_decision.trigger == "CONTRACT_CHANGE":
                        # Services are already synced to the new contract; replay uses them.
                        overrides = {}
                    try:
                        replay_kwargs = dict(record.kwargs)
                        replay_kwargs.update(overrides)
                        replay_kwargs["govern"] = True
                        out = self.featurize_dispatch(**replay_kwargs)
                        succeeded += 1
                        results.append({
                            "batch_id": batch_id,
                            "request_id": record.kwargs.get("request_id"),
                            "status": "RECOMPUTED",
                            "frame_digest": out["packed_frame"]["frame_digest"],
                            "berth_stow_score": out["packed_frame"]["berth_stow_score"],
                            "selected_tier": out["gauge_mux"]["selected_tier"],
                            "resolved_tide_m": out["gauge_mux"]["resolved_tide_m"],
                            "contract_version": out["contract_version"],
                            "config_hash": out["config_hash"],
                            "publication_seq": (out.get("publication") or {}).get("publication_seq"),
                            "voyage_action": (out.get("voyage_commit") or {}).get("action"),
                            "chunk_index": chunk_index,
                        })
                    except Exception as exc:  # isolate one batch failure from the chunk/others
                        failed += 1
                        code = getattr(exc, "error_code", type(exc).__name__)
                        results.append({
                            "batch_id": batch_id,
                            "request_id": record.kwargs.get("request_id"),
                            "status": "FAILED",
                            "error_code": code,
                            "detail": str(exc),
                            "chunk_index": chunk_index,
                        })
                        self.scope_arbiter.append_external_evidence(
                            "SCOPE_RECOMPUTE_FAILED", batch_id, f"{code}: {exc}",
                            {"decision_id": scope_decision.decision_id},
                        )
                _current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            max_chunk_peak = max(max_chunk_peak, int(peak))

        return {
            "decision_id": scope_decision.decision_id,
            "trigger": scope_decision.trigger,
            "chunk_size": chunk_size,
            "chunk_count": len(chunks),
            "planned_recompute_count": len(scope_decision.recompute_batch_ids),
            "processed": len(results),
            "succeeded": succeeded,
            "failed": failed,
            "max_chunk_peak_bytes": max_chunk_peak,
            "max_chunk_peak_kb": round(max_chunk_peak / 1024.0, 2),
            "unaffected_voyages_replayed": 0,
            "results": results,
            "scope_ledger_valid": self.scope_arbiter.verify_ledger()["valid"],
            "voyage_chain_valid": self.voyage_guard.verify_chain()["valid"],
        }

    def upgrade_and_invalidate(self, spec: ContractUpgradeSpec) -> dict[str, Any]:
        """Upgrade contract via vault and return mutation receipt."""
        return self.contract_vault.upgrade_contract(spec).to_dict()

    def run_demo_scenario(self) -> dict[str, Any]:
        """Run deterministic healthy cross-strait Ro-Ro feature pipeline demonstration."""
        sample_vehicles = [
            {
                "vehicle_id": "QIONG-A88101",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T08:15:00+08:00",
                "schema_gen": "v1",
                "draft_ft": 15.2,
                "gross_weight_kg": 28400,
                "axle_count": 3,
                "apron_delta_cm": 54,
                "historical_delay_prior_min": 4.2,
            },
            {
                "vehicle_id": "YUE-G10294",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T08:25:00+08:00",
                "schema_gen": "v2",
                "draft_m": 4.72,
                "axle_load_kg": 11200,
                "ramp_grade_pct": 4.8,
                "historical_delay_prior_min": 3.5,
            },
            {
                "vehicle_id": "QIONG-B55312",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T00:30:00Z",
                "schema_gen": "v3",
                "vessel_draft_m": 4.85,
                "axle_load_ton": 12.1,
                "ramp_slope_deg": 3.9,
                "historical_delay_prior_min": 2.8,
            },
        ]
        observations = [
            {
                "station_id": "TG-HKX-01",
                "status": "ONLINE",
                "age_minutes": 3.0,
                "tide_height_m": 1.74,
                "swell_height_m": 0.58,
                "wind_cross_mps": 4.5,
                "berth_surge_cm": 5.2,
            }
        ]
        telemetry_hist = [
            {"sample_id": "H1", "tide_height_m": 100001.65, "swell_height_m": 0.55, "wind_cross_mps": 4.0, "berth_surge_cm": 5.0},
            {"sample_id": "H2", "tide_height_m": 100001.72, "swell_height_m": 0.61, "wind_cross_mps": 4.2, "berth_surge_cm": 5.4},
            {"sample_id": "H3", "tide_height_m": 100001.78, "swell_height_m": 0.58, "wind_cross_mps": 4.5, "berth_surge_cm": 5.2},
        ]
        return self.featurize_dispatch(
            request_id="DEMO-HKX-001",
            route_code="HAIKOU_XUWEI",
            decision_ts="2026-06-15T09:00:00+08:00",
            raw_vehicles=sample_vehicles,
            gauge_observations=observations,
            telemetry_history=telemetry_hist,
            voyage_id="VOY-DEMO-20260615-01",
        )

    def run_degraded_scenario(self) -> dict[str, Any]:
        """Run degraded outage & dirty stream scenario using sample_data assets."""
        sample_dir = _project_root() / "sample_data"
        manifest_path = sample_dir / "dirty_roro_manifest_stream.json"
        outage_path = sample_dir / "outage_tide_telemetry.json"
        if manifest_path.is_file():
            manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
            raw_vehicles = manifest_doc.get("rows", [])
            decision_ts = manifest_doc.get("decision_ts", "2026-06-15T09:00:00+08:00")
            route_code = manifest_doc.get("route_code", "HAIKOU_XUWEI")
        else:
            raw_vehicles = []
            decision_ts = "2026-06-15T09:00:00+08:00"
            route_code = "HAIKOU_XUWEI"

        if outage_path.is_file():
            outage_doc = json.loads(outage_path.read_text(encoding="utf-8"))
            observations = outage_doc.get("observations", [])
            telemetry_hist = outage_doc.get("telemetry_history", [])
        else:
            observations = []
            telemetry_hist = []

        return self.featurize_dispatch(
            request_id="DEGRADED-HKX-001",
            route_code=route_code,
            decision_ts=decision_ts,
            raw_vehicles=raw_vehicles,
            gauge_observations=observations,
            telemetry_history=telemetry_hist,
            voyage_id="VOY-DEGRADED-20260615-01",
        )
