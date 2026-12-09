"""Batch-invariant Ro-Ro stowage feature frame packer using strict valid_mask isolation.

Hardening layer:
* Every valid slot is scored through one shared core (:meth:`score_item`) used by both the
  single-item path and the mixed-batch path, so mixed-batch features can never drift from
  per-item results.
* Tide-dependent derived features (UKC margin, effective clearance ratio, hydro-blended
  ramp angle, stow stress) are re-aligned to the *resolved* mux tide -- including
  Tier-2 buoy / Tier-3 route-baseline fallback values -- using the same formulas as
  ``DraftSchemaBridgeService``.
* ``pack_compact`` / ``pack_compact_chunked`` store only valid slots in packed float64 arrays
  and process lanes in bounded chunks, avoiding the global ``[lanes, max_slots, dim]``
  rectangular expansion that spikes peak memory when one long lane is mixed with many short
  lanes.
"""

from __future__ import annotations

import array
import hashlib
import json
import math
from typing import Any, Callable

from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision

from .contracts import (
    FEATURE_NAMES,
    LOCKED_FEATURE_MEANS,
    LOCKED_FEATURE_STDS,
    CompactBatchResult,
    CompactLaneFrame,
    ItemScore,
    PackedBatchResult,
    PackedBerthFrame,
    StowPackRequest,
    TideHydroContext,
)

#: Sentinel used in digests for non-finite values so NaN/Inf never poison canonical JSON.
_NON_FINITE_DIGEST_TOKEN = "nan"


def _finite_or(value: float, default: float) -> float:
    num = float(value)
    return num if math.isfinite(num) else float(default)


def canonical_digest(payload: dict[str, Any]) -> str:
    """Deterministic 16-char SHA-256 digest over canonical JSON."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


def resolve_hydro(
    hydro: TideHydroContext | None,
    mux: GaugeMuxDecision,
) -> TideHydroContext:
    """Resolve alignment hydrography: explicit context wins; otherwise reuse the mux decision's
    route diagnostics (chart depth / apron elevation) so direct packer calls for any seeded
    route align to the correct chart datum instead of the HAIKOU defaults."""
    if hydro is not None:
        return hydro
    diagnostics = getattr(mux, "diagnostics", None) or {}
    if "chart_depth_m" in diagnostics or "apron_elev_m" in diagnostics:
        return TideHydroContext.from_route(
            chart_depth_m=diagnostics.get("chart_depth_m"),
            apron_elev_m=diagnostics.get("apron_elev_m"),
        )
    return TideHydroContext()


def align_slot_raw_vector(
    vehicle: BridgedVehicleFeatures,
    mux: GaugeMuxDecision,
    hydro: TideHydroContext | None = None,
) -> tuple[list[float], dict[str, float]]:
    """Re-align the tide-dependent *draft-derived* chain for one vehicle slot.

    The packer receives already-bridged vehicles whose primary columns (draft, axle load,
    contract ratios, and the bridge-blended ramp node) are authoritative. What must track the
    *resolved* mux tide -- including a Tier-2 buoy / Tier-3 baseline fallback or a later tide
    correction -- is the under-keel clearance chain::

        ukc_margin_m            = chart_depth_m + resolved_tide_m - vessel_draft_m
        effective_clearance_ratio = ukc_margin_m / max(0.5, vessel_draft_m)
        stow_stress_index       = 0.45*axle_load_ratio
                                  + 0.30*(ramp_slope_deg / ramp_angle_limit_deg)
                                  + 0.25*max(0, 1 - min(1.5, clearance_ratio))

    These are exactly the bridge DAG formulas, so when the pipeline bridges with the same
    resolved tide and route hydrography the recomputation is idempotent. Primary values are
    passed through untouched (including NaN, which ``_standardize_slot`` stabilizes to the
    locked mean) to preserve the non-finite contract.
    """
    ctx = hydro or TideHydroContext()
    tide_m = float(mux.resolved_tide_m)
    swell_m = float(mux.resolved_swell_m)
    chart_depth = float(ctx.chart_depth_m)
    ramp_limit = max(1.0, float(ctx.ramp_angle_limit_deg))

    # Primary / already-bridged node values are preserved as-is.
    draft = float(vehicle.vessel_draft_m)
    axle_load_ton = float(vehicle.axle_load_ton)
    ramp_slope_deg = float(vehicle.ramp_slope_deg)
    draft_utilization = float(vehicle.draft_utilization)
    axle_load_ratio = float(vehicle.axle_load_ratio)

    ukc_margin_m = (chart_depth + tide_m) - draft
    effective_clearance_ratio = ukc_margin_m / max(0.5, draft)
    slope_ratio = ramp_slope_deg / ramp_limit
    clearance_penalty = max(0.0, 1.0 - min(1.5, effective_clearance_ratio))
    stow_stress_index = (
        0.45 * axle_load_ratio
        + 0.30 * slope_ratio
        + 0.25 * clearance_penalty
    )

    raw_vector = [
        draft,
        axle_load_ton,
        ramp_slope_deg,
        draft_utilization,
        axle_load_ratio,
        ukc_margin_m,
        effective_clearance_ratio,
        stow_stress_index,
        tide_m,
        swell_m,
    ]
    aligned = {
        "ukc_margin_m": ukc_margin_m,
        "effective_clearance_ratio": effective_clearance_ratio,
        "ramp_slope_deg": ramp_slope_deg,
        "stow_stress_index": stow_stress_index,
        "draft_utilization": draft_utilization,
        "axle_load_ratio": axle_load_ratio,
    }
    return raw_vector, aligned


class StowBatchPackerService:
    """Packs variable-length vehicle stowage frames into masked batches invariant to batch size."""

    def __init__(self) -> None:
        self.feature_names = FEATURE_NAMES
        self.feature_dim = len(FEATURE_NAMES)
        self._means = LOCKED_FEATURE_MEANS
        self._stds = LOCKED_FEATURE_STDS

    # ------------------------------------------------------------------ core scoring
    def _assemble_slot_raw(
        self,
        feat: BridgedVehicleFeatures,
        mux: GaugeMuxDecision,
        hydro: TideHydroContext | None = None,
        align: bool = True,
    ) -> list[float]:
        if not align:
            vec = feat.as_vector()
            return [vec[0], vec[1], vec[2], vec[3], vec[4], vec[5], vec[6], vec[7],
                    mux.resolved_tide_m, mux.resolved_swell_m]
        raw, _aligned = align_slot_raw_vector(feat, mux, hydro)
        return raw

    def _standardize_slot(self, raw_vec: list[float]) -> list[float]:
        out: list[float] = []
        for idx in range(self.feature_dim):
            val = float(raw_vec[idx])
            if not math.isfinite(val):
                val = self._means[idx]
            denom = math.sqrt(self._stds[idx] ** 2 + 1e-8)
            out.append((val - self._means[idx]) / denom)
        return out

    def _slot_risk_score(self, std_vec: list[float], mux: GaugeMuxDecision) -> float:
        # Linear scoring over locked standardized features + safe sigmoid
        raw_score = (
            0.35 * std_vec[7]  # stow_stress_index
            + 0.25 * std_vec[4]  # axle_load_ratio
            + 0.20 * std_vec[2]  # ramp_slope_deg
            - 0.25 * std_vec[5]  # ukc_margin_m
            + 0.15 * std_vec[9]  # swell_height_m
        )
        if mux.ood_rejected:
            raw_score += 2.0
        clamped = max(-40.0, min(40.0, raw_score))
        return 1.0 / (1.0 + math.exp(-clamped))

    def score_item(
        self,
        vehicle: BridgedVehicleFeatures,
        mux: GaugeMuxDecision,
        slot_index: int = 0,
        hydro: TideHydroContext | None = None,
        align: bool = True,
    ) -> ItemScore:
        """Score exactly one vehicle slot through the shared per-item core.

        This is the single source of truth used by ``pack_batch``; callers computing
        standalone per-vehicle recommendations must call the same method (or the pipeline
        bridge + packer alignment) to guarantee mixed-batch / per-item agreement.
        """
        hydro = resolve_hydro(hydro, mux)
        raw_vec: list[float]
        aligned: dict[str, float]
        if align:
            raw_vec, aligned = align_slot_raw_vector(vehicle, mux, hydro)
        else:
            vec = vehicle.as_vector()
            raw_vec = [vec[0], vec[1], vec[2], vec[3], vec[4], vec[5], vec[6], vec[7],
                       mux.resolved_tide_m, mux.resolved_swell_m]
            aligned = {
                "ukc_margin_m": raw_vec[5],
                "effective_clearance_ratio": raw_vec[6],
                "ramp_slope_deg": raw_vec[2],
                "stow_stress_index": raw_vec[7],
            }
        std_vec = self._standardize_slot(raw_vec)
        risk = self._slot_risk_score(std_vec, mux)
        digest_payload = {
            # Position-independent identity: the per-vehicle digest must survive row
            # shuffling and relocation between lanes/batches; slot_index is carried separately.
            "vehicle_id": vehicle.vehicle_id,
            "raw": [round(v, 9) if math.isfinite(v) else _NON_FINITE_DIGEST_TOKEN for v in raw_vec],
            "contract_version": mux.contract_version,
            "config_hash": mux.config_hash,
            "tier": mux.selected_tier,
            "ood": bool(mux.ood_rejected),
        }
        return ItemScore(
            vehicle_id=str(vehicle.vehicle_id),
            slot_index=int(slot_index),
            raw_vector=raw_vec,
            standardized_vector=std_vec,
            risk_score=risk,
            aligned_tide_m=float(raw_vec[8]),
            aligned_swell_m=float(raw_vec[9]),
            ukc_margin_m=float(aligned.get("ukc_margin_m", raw_vec[5])),
            effective_clearance_ratio=float(aligned.get("effective_clearance_ratio", raw_vec[6])),
            ramp_slope_deg=float(aligned.get("ramp_slope_deg", raw_vec[2])),
            stow_stress_index=float(aligned.get("stow_stress_index", raw_vec[7])),
            feature_digest=canonical_digest(digest_payload),
        )

    def evaluate_request(self, req: StowPackRequest) -> list[ItemScore]:
        """Return per-vehicle item scores for one pack request in vehicle-list order."""
        return [
            self.score_item(
                vehicle=vehicle,
                mux=req.mux_decision,
                slot_index=idx,
                hydro=req.hydro,
                align=req.align_tide_derived,
            )
            for idx, vehicle in enumerate(req.vehicles)
        ]

    # ------------------------------------------------------------------ dense packing
    def pack_batch(
        self,
        requests: list[StowPackRequest],
        target_max_slots: int | None = None,
    ) -> PackedBatchResult:
        """Pack a batch of variable-length requests with strict valid_mask=0 zeroing."""
        if not requests:
            return PackedBatchResult(
                batch_size=0,
                max_slots=0,
                feature_dim=self.feature_dim,
                frames=[],
                batch_digest=hashlib.sha256(b"empty-batch").hexdigest()[:16],
            )

        observed_max = max((len(req.vehicles) for req in requests), default=0)
        max_slots = max(observed_max, int(target_max_slots or 0), 1)
        frames: list[PackedBerthFrame] = []

        for req in requests:
            valid_count = len(req.vehicles)
            valid_mask: list[int] = []
            standardized_slots: list[list[float]] = []
            slot_risk_scores: list[float] = []
            item_results = self.evaluate_request(req)

            # Build rectangular [max_slots, feature_dim] frame with optional poison values in padded tail
            for slot_idx in range(max_slots):
                if slot_idx < valid_count:
                    valid_mask.append(1)
                    item = item_results[slot_idx]
                    std_vec = item.standardized_vector
                    standardized_slots.append(std_vec)
                    slot_risk_scores.append(item.risk_score)
                else:
                    valid_mask.append(0)
                    # Even if caller provides extreme padding noise, mask=0 strictly zeroes it out
                    pad_idx = slot_idx - valid_count
                    if pad_idx < len(req.padding_poison_vectors):
                        _poison = req.padding_poison_vectors[pad_idx]
                    standardized_slots.append([0.0] * self.feature_dim)
                    slot_risk_scores.append(0.0)

            # Strictly masked aggregation: only indices with mask == 1 contribute
            active_indices = [idx for idx, m in enumerate(valid_mask) if m == 1]
            if active_indices:
                berth_mean_vector: list[float] = []
                for col in range(self.feature_dim):
                    col_sum = math.fsum(standardized_slots[i][col] for i in active_indices)
                    berth_mean_vector.append(col_sum / float(len(active_indices)))
                # Max stress follows the aligned per-item derivation so tide fallback changes
                # propagate to the berth-level aggregate exactly as they do to item scores.
                berth_max_stress = max(item_results[i].stow_stress_index for i in active_indices)
                mean_risk = math.fsum(slot_risk_scores[i] for i in active_indices) / float(len(active_indices))
                # Berth stow suitability score in [0, 1], penalized by OOD or fallback uncertainty
                berth_stow_score = max(0.0, min(1.0, (1.0 - mean_risk) * req.mux_decision.base_confidence))
            else:
                berth_mean_vector = [0.0] * self.feature_dim
                berth_max_stress = 0.0
                berth_stow_score = 0.0

            # Frame digest depends ONLY on valid slots & request metadata, never on trailing pad length
            digest_payload = {
                "request_id": req.request_id,
                "route_code": req.route_code,
                "voyage_id": req.voyage_id,
                "valid_count": valid_count,
                "vehicle_ids": [item.vehicle_id for item in item_results],
                "item_digests": [item.feature_digest for item in item_results],
                "valid_slots": [
                    [round(v, 9) for v in standardized_slots[i]] for i in active_indices
                ],
                "berth_mean_vector": [round(v, 9) for v in berth_mean_vector],
                "berth_max_stress": round(berth_max_stress, 9),
                "berth_stow_score": round(berth_stow_score, 9),
                "config_hash": req.mux_decision.config_hash,
                "contract_version": req.mux_decision.contract_version,
                "resolved_tide_m": round(req.mux_decision.resolved_tide_m, 6),
                "resolved_swell_m": round(req.mux_decision.resolved_swell_m, 6),
            }
            frame_digest = canonical_digest(digest_payload)

            frames.append(
                PackedBerthFrame(
                    request_id=req.request_id,
                    route_code=req.route_code,
                    valid_count=valid_count,
                    padded_length=max_slots,
                    valid_mask=valid_mask,
                    standardized_slots=standardized_slots,
                    slot_risk_scores=slot_risk_scores,
                    berth_mean_vector=berth_mean_vector,
                    berth_max_stress=berth_max_stress,
                    berth_stow_score=berth_stow_score,
                    selected_tier=req.mux_decision.selected_tier,
                    ood_rejected=req.mux_decision.ood_rejected,
                    contract_version=req.mux_decision.contract_version,
                    config_hash=req.mux_decision.config_hash,
                    frame_digest=frame_digest,
                    resolved_tide_m=float(req.mux_decision.resolved_tide_m),
                    resolved_swell_m=float(req.mux_decision.resolved_swell_m),
                    vehicle_ids=[item.vehicle_id for item in item_results],
                    item_results=item_results,
                    voyage_id=req.voyage_id,
                )
            )

        batch_digest = canonical_digest([f.frame_digest for f in frames])

        return PackedBatchResult(
            batch_size=len(frames),
            max_slots=max_slots,
            feature_dim=self.feature_dim,
            frames=frames,
            batch_digest=batch_digest,
        )

    # ------------------------------------------------------------------ compact memory path
    def _compact_lane(self, req: StowPackRequest) -> CompactLaneFrame:
        """Build a valid-only packed-array lane frame for one request."""
        items = self.evaluate_request(req)
        values = array.array("d")
        risks = array.array("d")
        for item in items:
            values.extend(float(v) for v in item.standardized_vector)
            risks.append(float(item.risk_score))

        digest_payload = {
            "request_id": req.request_id,
            "route_code": req.route_code,
            "voyage_id": req.voyage_id,
            "valid_count": len(items),
            "vehicle_ids": [it.vehicle_id for it in items],
            "item_digests": [it.feature_digest for it in items],
            "values": [round(v, 9) for v in values],
            "config_hash": req.mux_decision.config_hash,
            "contract_version": req.mux_decision.contract_version,
        }
        return CompactLaneFrame(
            request_id=req.request_id,
            route_code=req.route_code,
            vehicle_ids=[it.vehicle_id for it in items],
            valid_count=len(items),
            feature_dim=self.feature_dim,
            slot_values=values,
            risk_scores=risks,
            item_digests=[it.feature_digest for it in items],
            frame_digest=canonical_digest(digest_payload),
            voyage_id=req.voyage_id,
            selected_tier=req.mux_decision.selected_tier,
            contract_version=req.mux_decision.contract_version,
            config_hash=req.mux_decision.config_hash,
        )

    def pack_compact(
        self,
        requests: list[StowPackRequest],
        chunk_size: int = 64,
        progress: Callable[[int, int], None] | None = None,
    ) -> CompactBatchResult:
        """Pack lanes into valid-only float64 arrays, processing in bounded chunks.

        Peak live memory is O(total valid slots * dim * 8 bytes + chunk working set) instead
        of O(lanes * global_max_slots * dim) Python floats, which is the spike seen when a
        long lane is mixed with many short lanes during the vehicle-release peak.
        """
        if not requests:
            return CompactBatchResult(
                lane_count=0,
                feature_dim=self.feature_dim,
                total_valid_slots=0,
                chunk_size=max(1, int(chunk_size)),
                max_chunk_lanes=0,
                lanes=[],
                batch_digest=canonical_digest("empty-compact-batch"),
            )
        chunk = max(1, int(chunk_size))
        lanes: list[CompactLaneFrame] = []
        total_valid = 0
        max_chunk = 0
        for start in range(0, len(requests), chunk):
            block = requests[start : start + chunk]
            max_chunk = max(max_chunk, len(block))
            for req in block:
                lane = self._compact_lane(req)
                lanes.append(lane)
                total_valid += lane.valid_count
            if progress is not None:
                progress(min(start + chunk, len(requests)), len(requests))
        batch_digest = canonical_digest([lane.frame_digest for lane in lanes])
        return CompactBatchResult(
            lane_count=len(lanes),
            feature_dim=self.feature_dim,
            total_valid_slots=total_valid,
            chunk_size=chunk,
            max_chunk_lanes=max_chunk,
            lanes=lanes,
            batch_digest=batch_digest,
        )

    def compact_matches_dense(
        self,
        compact: CompactBatchResult,
        dense: PackedBatchResult,
        tol: float = 1e-12,
    ) -> dict[str, Any]:
        """Cross-check compact valid-only lanes against the dense rectangular frames."""
        dense_by_id = {f.request_id: f for f in dense.frames}
        max_diff = 0.0
        checked = 0
        for lane in compact.lanes:
            frame = dense_by_id.get(lane.request_id)
            if frame is None:
                return {"match": False, "reason": f"missing dense frame {lane.request_id}", "max_abs_diff": max_diff}
            if lane.valid_count != frame.valid_count:
                return {"match": False, "reason": "valid_count mismatch", "max_abs_diff": max_diff}
            for slot in range(lane.valid_count):
                row = lane.slot_row(slot)
                for col in range(self.feature_dim):
                    max_diff = max(max_diff, abs(row[col] - frame.standardized_slots[slot][col]))
                max_diff = max(max_diff, abs(float(lane.risk_scores[slot]) - frame.slot_risk_scores[slot]))
                checked += 1
        return {"match": max_diff <= tol, "max_abs_diff": max_diff, "slots_checked": checked}

    # ------------------------------------------------------------------ invariants / verification
    def compare_single_vs_batch(
        self,
        single_req: StowPackRequest,
        padded_batch: list[StowPackRequest],
        target_idx_in_batch: int = 0,
    ) -> dict[str, Any]:
        """Verify batch=1 output matches target slot in mixed-length padded batch within 1e-9."""
        single_res = self.pack_batch([single_req])
        batch_res = self.pack_batch(padded_batch)
        f1 = single_res.frames[0]
        f8 = batch_res.frames[target_idx_in_batch]

        max_vec_diff = 0.0
        for s_idx in range(f1.valid_count):
            for col in range(self.feature_dim):
                diff = abs(f1.standardized_slots[s_idx][col] - f8.standardized_slots[s_idx][col])
                if diff > max_vec_diff:
                    max_vec_diff = diff
        for col in range(self.feature_dim):
            diff = abs(f1.berth_mean_vector[col] - f8.berth_mean_vector[col])
            if diff > max_vec_diff:
                max_vec_diff = diff

        score_diff = abs(f1.berth_stow_score - f8.berth_stow_score)
        stress_diff = abs(f1.berth_max_stress - f8.berth_max_stress)
        max_total_diff = max(max_vec_diff, score_diff, stress_diff)

        return {
            "batch_invariant": max_total_diff < 1e-9 and f1.frame_digest == f8.frame_digest,
            "max_abs_diff": max_total_diff,
            "single_digest": f1.frame_digest,
            "batch_digest": f8.frame_digest,
            "single_padded_len": f1.padded_length,
            "batch_padded_len": f8.padded_length,
        }

    def item_scores_by_vehicle(self, result: PackedBatchResult) -> dict[str, ItemScore]:
        """Index every valid item score across frames by ``vehicle_id`` (ids are unique per pack)."""
        index: dict[str, ItemScore] = {}
        for frame in result.frames:
            for item in frame.item_results:
                index[item.vehicle_id] = item
        return index

    def verify_order_and_slot_invariance(
        self,
        base_request: StowPackRequest,
        mixed_requests: list[StowPackRequest],
        target_idx_in_mixed: int = 0,
        shuffled_target: StowPackRequest | None = None,
        tol: float = 1e-9,
    ) -> dict[str, Any]:
        """Prove per-vehicle scores survive batch mixing, peer padding, and row shuffling.

        Parameters
        ----------
        base_request:
            The target lane packed alone (authoritative per-item results).
        mixed_requests:
            The mixed long/short batch containing ``base_request`` at ``target_idx_in_mixed``
            (or an equivalent request with the same vehicles/order).
        shuffled_target:
            Optional request with the same vehicles in a permuted order; when provided its
            per-vehicle scores must still match the base results keyed by vehicle id.
        """
        solo = self.pack_batch([base_request])
        mixed = self.pack_batch(mixed_requests)
        solo_items = self.item_scores_by_vehicle(solo)
        mixed_items = self.item_scores_by_vehicle(mixed)

        max_score_diff = 0.0
        max_vec_diff = 0.0
        mismatched: list[str] = []
        for vid, solo_item in solo_items.items():
            mixed_item = mixed_items.get(vid)
            if mixed_item is None:
                mismatched.append(f"{vid}:missing-in-mixed")
                continue
            max_score_diff = max(max_score_diff, abs(solo_item.risk_score - mixed_item.risk_score))
            for col in range(self.feature_dim):
                max_vec_diff = max(
                    max_vec_diff,
                    abs(solo_item.standardized_vector[col] - mixed_item.standardized_vector[col]),
                )
            if solo_item.feature_digest != mixed_item.feature_digest:
                mismatched.append(f"{vid}:digest")

        shuffle_report: dict[str, Any] | None = None
        if shuffled_target is not None:
            shuffled_res = self.pack_batch([shuffled_target])
            shuffled_items = self.item_scores_by_vehicle(shuffled_res)
            shuf_max_score = 0.0
            shuf_max_vec = 0.0
            for vid, base_item in solo_items.items():
                shuf_item = shuffled_items.get(vid)
                if shuf_item is None:
                    mismatched.append(f"{vid}:missing-in-shuffle")
                    continue
                shuf_max_score = max(shuf_max_score, abs(base_item.risk_score - shuf_item.risk_score))
                for col in range(self.feature_dim):
                    shuf_max_vec = max(
                        shuf_max_vec,
                        abs(base_item.standardized_vector[col] - shuf_item.standardized_vector[col]),
                    )
                if base_item.feature_digest != shuf_item.feature_digest:
                    mismatched.append(f"{vid}:shuffle-digest")
            shuffle_report = {
                "shuffle_invariant": shuf_max_score < tol and shuf_max_vec < tol and not any(
                    x.endswith("shuffle-digest") or "missing-in-shuffle" in x for x in mismatched
                ),
                "max_score_diff": shuf_max_score,
                "max_vec_diff": shuf_max_vec,
                "vehicle_order": [it.vehicle_id for it in shuffled_res.frames[0].item_results],
            }

        target_frame = mixed.frames[target_idx_in_mixed]
        frame_digest_match = target_frame.frame_digest == solo.frames[0].frame_digest

        ok = (
            not mismatched
            and max_score_diff < tol
            and max_vec_diff < tol
            and frame_digest_match
            and (shuffle_report is None or shuffle_report["shuffle_invariant"])
        )
        return {
            "invariant": ok,
            "tol": tol,
            "max_item_score_diff": max_score_diff,
            "max_item_vec_diff": max_vec_diff,
            "frame_digest_match": frame_digest_match,
            "mismatches": mismatched,
            "solo_digest": solo.frames[0].frame_digest,
            "mixed_target_digest": target_frame.frame_digest,
            "shuffle": shuffle_report,
            "compared_vehicle_count": len(solo_items),
        }
