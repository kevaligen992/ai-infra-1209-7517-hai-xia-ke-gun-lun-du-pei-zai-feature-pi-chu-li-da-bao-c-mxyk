"""Contracts for batch-invariant Ro-Ro stowage feature frame packing."""

from __future__ import annotations

import array
from dataclasses import dataclass, field
from typing import Any

from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision

FEATURE_NAMES: tuple[str, ...] = (
    "vessel_draft_m",
    "axle_load_ton",
    "ramp_slope_deg",
    "draft_utilization",
    "axle_load_ratio",
    "ukc_margin_m",
    "effective_clearance_ratio",
    "stow_stress_index",
    "resolved_tide_m",
    "resolved_swell_m",
)

# Locked inference standardization statistics ensure batch=1 matches batch=N identically
LOCKED_FEATURE_MEANS: tuple[float, ...] = (4.65, 11.2, 4.1, 0.68, 0.61, 2.85, 0.62, 0.52, 1.75, 0.72)
LOCKED_FEATURE_STDS: tuple[float, ...] = (0.85, 4.2, 1.8, 0.14, 0.22, 0.95, 0.24, 0.21, 0.55, 0.35)


@dataclass(frozen=True)
class TideHydroContext:
    """Route hydrography and active contract limits needed to re-align tide-derived features.

    The packer must recompute the tide-dependent derived columns (UKC, clearance ratio,
    hydro-blended ramp angle, stow stress) against the *resolved* mux tide -- including the
    value produced by a Tier-2 buoy or Tier-3 baseline fallback -- so that mixed-batch frame
    features and standalone per-item scoring always share one derivation.
    """

    chart_depth_m: float = 7.9
    apron_elev_m: float = 4.25
    ramp_length_m: float = 14.0
    max_draft_m: float = 6.8
    axle_load_limit_ton: float = 18.5
    ramp_angle_limit_deg: float = 7.5
    min_under_keel_clearance_m: float = 0.95

    @classmethod
    def from_route(
        cls,
        chart_depth_m: float | None = None,
        apron_elev_m: float | None = None,
        *,
        ramp_length_m: float = 14.0,
        max_draft_m: float = 6.8,
        axle_load_limit_ton: float = 18.5,
        ramp_angle_limit_deg: float = 7.5,
        min_under_keel_clearance_m: float = 0.95,
    ) -> "TideHydroContext":
        """Build a context from explicit route/contract parameters with safe defaults."""
        return cls(
            chart_depth_m=7.9 if chart_depth_m is None else float(chart_depth_m),
            apron_elev_m=4.25 if apron_elev_m is None else float(apron_elev_m),
            ramp_length_m=float(ramp_length_m),
            max_draft_m=float(max_draft_m),
            axle_load_limit_ton=float(axle_load_limit_ton),
            ramp_angle_limit_deg=float(ramp_angle_limit_deg),
            min_under_keel_clearance_m=float(min_under_keel_clearance_m),
        )

    def to_dict(self) -> dict[str, float]:
        """Serialize hydro context to JSON-compatible dict."""
        return {
            "chart_depth_m": self.chart_depth_m,
            "apron_elev_m": self.apron_elev_m,
            "ramp_length_m": self.ramp_length_m,
            "max_draft_m": self.max_draft_m,
            "axle_load_limit_ton": self.axle_load_limit_ton,
            "ramp_angle_limit_deg": self.ramp_angle_limit_deg,
            "min_under_keel_clearance_m": self.min_under_keel_clearance_m,
        }


@dataclass(frozen=True)
class ItemScore:
    """Per-vehicle (per-lane-slot) scoring result shared by single-item and batch paths."""

    vehicle_id: str
    slot_index: int
    raw_vector: list[float]
    standardized_vector: list[float]
    risk_score: float
    aligned_tide_m: float
    aligned_swell_m: float
    ukc_margin_m: float
    effective_clearance_ratio: float
    ramp_slope_deg: float
    stow_stress_index: float
    feature_digest: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize one item-level result with full aligned vectors."""
        return {
            "vehicle_id": self.vehicle_id,
            "slot_index": self.slot_index,
            "raw_vector": [round(x, 9) for x in self.raw_vector],
            "standardized_vector": [round(x, 8) for x in self.standardized_vector],
            "risk_score": round(self.risk_score, 8),
            "aligned_tide_m": round(self.aligned_tide_m, 6),
            "aligned_swell_m": round(self.aligned_swell_m, 6),
            "ukc_margin_m": round(self.ukc_margin_m, 6),
            "effective_clearance_ratio": round(self.effective_clearance_ratio, 6),
            "ramp_slope_deg": round(self.ramp_slope_deg, 6),
            "stow_stress_index": round(self.stow_stress_index, 6),
            "feature_digest": self.feature_digest,
        }


@dataclass(frozen=True)
class StowPackRequest:
    """Single berth dispatch request containing variable-length vehicle features and mux state."""

    request_id: str
    route_code: str
    vehicles: list[BridgedVehicleFeatures]
    mux_decision: GaugeMuxDecision
    padding_poison_vectors: list[list[float]] = field(default_factory=list)
    # Route hydrography + contract limits used to re-align tide-derived features.
    hydro: TideHydroContext | None = None
    # When True (default) tide-dependent derived columns are recomputed from the resolved
    # mux tide so fallback corrections propagate into batch features and per-item scores.
    align_tide_derived: bool = True
    # Voyage identity for same-voyage tide revision CAS governance (optional for legacy calls).
    voyage_id: str | None = None


@dataclass(frozen=True)
class PackedBerthFrame:
    """Batch-invariant packed feature frame for one berth request."""

    request_id: str
    route_code: str
    valid_count: int
    padded_length: int
    valid_mask: list[int]
    standardized_slots: list[list[float]]
    slot_risk_scores: list[float]
    berth_mean_vector: list[float]
    berth_max_stress: float
    berth_stow_score: float
    selected_tier: str
    ood_rejected: bool
    contract_version: int
    config_hash: str
    frame_digest: str
    # Hardening additions (all defaulted so legacy constructions keep working).
    resolved_tide_m: float = 0.0
    resolved_swell_m: float = 0.0
    vehicle_ids: list[str] = field(default_factory=list)
    item_results: list[ItemScore] = field(default_factory=list)
    voyage_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize packed frame to JSON-compatible dict."""
        return {
            "request_id": self.request_id,
            "route_code": self.route_code,
            "valid_count": self.valid_count,
            "padded_length": self.padded_length,
            "valid_mask": list(self.valid_mask),
            "standardized_slots": [[round(x, 8) for x in row] for row in self.standardized_slots],
            "slot_risk_scores": [round(s, 8) for s in self.slot_risk_scores],
            "berth_mean_vector": [round(x, 8) for x in self.berth_mean_vector],
            "berth_max_stress": round(self.berth_max_stress, 8),
            "berth_stow_score": round(self.berth_stow_score, 8),
            "selected_tier": self.selected_tier,
            "ood_rejected": self.ood_rejected,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
            "resolved_tide_m": round(self.resolved_tide_m, 6),
            "resolved_swell_m": round(self.resolved_swell_m, 6),
            "vehicle_ids": list(self.vehicle_ids),
            "voyage_id": self.voyage_id,
            "item_results": [item.to_dict() for item in self.item_results],
        }


@dataclass(frozen=True)
class PackedBatchResult:
    """Packed rectangular batch of berth frames."""

    batch_size: int
    max_slots: int
    feature_dim: int
    frames: list[PackedBerthFrame]
    batch_digest: str


@dataclass
class CompactLaneFrame:
    """Memory-compact per-lane packing storing only valid slots in packed float64 arrays.

    Unlike ``PackedBerthFrame`` this never materializes global-rectangle padding rows, so a
    batch mixing one very long lane with many short lanes stays linear in total valid slots.
    """

    request_id: str
    route_code: str
    vehicle_ids: list[str]
    valid_count: int
    feature_dim: int
    slot_values: "array.array[float]"
    risk_scores: "array.array[float]"
    item_digests: list[str]
    frame_digest: str
    voyage_id: str | None = None
    selected_tier: str = ""
    contract_version: int = 0
    config_hash: str = ""

    def slot_row(self, slot_idx: int) -> list[float]:
        """Return one valid slot's standardized vector as a Python list."""
        start = slot_idx * self.feature_dim
        return [float(self.slot_values[start + col]) for col in range(self.feature_dim)]

    def to_dict(self) -> dict[str, Any]:
        """Serialize compact lane to JSON-compatible dict (arrays expanded)."""
        rows = [self.slot_row(i) for i in range(self.valid_count)]
        return {
            "request_id": self.request_id,
            "route_code": self.route_code,
            "voyage_id": self.voyage_id,
            "vehicle_ids": list(self.vehicle_ids),
            "valid_count": self.valid_count,
            "feature_dim": self.feature_dim,
            "standardized_slots": [[round(x, 8) for x in row] for row in rows],
            "slot_risk_scores": [round(float(s), 8) for s in self.risk_scores],
            "item_digests": list(self.item_digests),
            "frame_digest": self.frame_digest,
            "selected_tier": self.selected_tier,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "storage": "packed_float64_only_valid_slots",
        }


@dataclass
class CompactBatchResult:
    """Chunked, memory-bounded compact batch packing result."""

    lane_count: int
    feature_dim: int
    total_valid_slots: int
    chunk_size: int
    max_chunk_lanes: int
    lanes: list[CompactLaneFrame]
    batch_digest: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize compact batch result."""
        return {
            "lane_count": self.lane_count,
            "feature_dim": self.feature_dim,
            "total_valid_slots": self.total_valid_slots,
            "chunk_size": self.chunk_size,
            "max_chunk_lanes": self.max_chunk_lanes,
            "batch_digest": self.batch_digest,
            "lanes": [lane.to_dict() for lane in self.lanes],
        }
