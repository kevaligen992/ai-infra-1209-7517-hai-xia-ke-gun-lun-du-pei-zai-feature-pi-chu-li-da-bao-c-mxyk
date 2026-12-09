"""Peak-memory profiling for long/short lane mixed batches.

The release-peak workload mixes a small number of very long lanes (many vehicles on one
ferry lane) with a large number of short lanes. The legacy dense rectangle expands every
lane to the global ``max_slots`` and stores Python float objects; :meth:`compact` packs only
valid slots into ``array('d')`` and processes lanes in chunks.

This module measures tracemalloc peak for both paths and reports the reduction ratio used by
the ``ferry_berth_feats bench`` CLI and the hardening test suite.
"""

from __future__ import annotations

import gc
import math
import tracemalloc
from dataclasses import dataclass
from typing import Any, Callable

from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision

from .contracts import StowPackRequest, TideHydroContext
from .service import StowBatchPackerService


def make_mux(
    tide: float = 1.72,
    swell: float = 0.61,
    *,
    tier: str = "LIVE_SENSOR",
    contract_version: int = 3,
    config_hash: str = "hash-v3",
    ood: bool = False,
) -> GaugeMuxDecision:
    """Build a deterministic mux decision for benchmark workloads."""
    return GaugeMuxDecision(
        route_code="HAIKOU_XUWEI",
        selected_tier=tier,
        source_station_id="TG-HKX-01",
        resolved_tide_m=tide,
        resolved_swell_m=swell,
        base_confidence=0.25 if ood else 0.96,
        calibrated_probs={"SAFE_STOW": 0.7, "CAUTION_TRIM": 0.2, "HOLD_SURGE": 0.1},
        free_energy=1.2,
        z_norm=0.4,
        ood_rejected=ood,
        reason_codes=["OOD_SURGE_REJECTED"] if ood else [],
        contract_version=contract_version,
        config_hash=config_hash,
    )


def make_bench_vehicle(vid: str, seq: int, *, long_lane: bool = False) -> BridgedVehicleFeatures:
    """Construct a deterministic bridged vehicle with varied but finite features."""
    draft = 4.5 + 0.013 * (seq % 25) + (0.02 if long_lane else 0.0)
    axle = 10.0 + 0.37 * (seq % 40)
    slope = 3.2 + 0.09 * (seq % 12)
    return BridgedVehicleFeatures(
        vehicle_id=vid,
        source_schema_gen="v3",
        vessel_draft_m=round(draft, 4),
        axle_load_ton=round(axle, 3),
        ramp_slope_deg=round(slope, 4),
        draft_utilization=draft / 6.8,
        axle_load_ratio=axle / 18.5,
        ukc_margin_m=2.8,
        effective_clearance_ratio=0.58,
        stow_stress_index=min(0.95, 0.35 + 0.01 * (seq % 50)),
        draft_bin_idx=2,
        axle_bin_idx=2,
        derived_eval_order=["ukc_margin_m", "effective_clearance_ratio", "ramp_slope_deg", "stow_stress_index"],
        contract_version=3,
        config_hash="hash-v3",
    )


def build_long_short_mixed_requests(
    short_lanes: int = 200,
    short_slots: int = 2,
    long_lanes: int = 1,
    long_slots: int = 2000,
    *,
    seed: int = 20261209,
    mux: GaugeMuxDecision | None = None,
    hydro: TideHydroContext | None = None,
) -> list[StowPackRequest]:
    """Build the canonical release-peak workload: many short lanes + few very long lanes."""
    mux = mux or make_mux()
    hydro = hydro or TideHydroContext.from_route(7.9, 4.25)
    requests: list[StowPackRequest] = []
    seq = seed
    for lane_idx in range(short_lanes):
        vehicles = [
            make_bench_vehicle(f"SHORT-{lane_idx:04d}-V{s:02d}", seq + s)
            for s in range(short_slots)
        ]
        seq += short_slots
        requests.append(
            StowPackRequest(
                request_id=f"LANE-SHORT-{lane_idx:04d}",
                route_code="HAIKOU_XUWEI",
                vehicles=vehicles,
                mux_decision=mux,
                hydro=hydro,
                voyage_id=f"VOY-SHORT-{lane_idx % 7:02d}",
            )
        )
    for lane_idx in range(long_lanes):
        vehicles = [
            make_bench_vehicle(f"LONG-{lane_idx:02d}-V{s:05d}", seq + s, long_lane=True)
            for s in range(long_slots)
        ]
        seq += long_slots
        requests.append(
            StowPackRequest(
                request_id=f"LANE-LONG-{lane_idx:02d}",
                route_code="HAIKOU_XUWEI",
                vehicles=vehicles,
                mux_decision=mux,
                hydro=hydro,
                voyage_id="VOY-LONG-01",
            )
        )
    return requests


@dataclass
class MemorySample:
    label: str
    peak_bytes: int
    current_bytes: int
    result: Any = None


def measure_peak_memory(fn: Callable[[], Any], *, warmup_gc: bool = True) -> MemorySample:
    """Run ``fn`` under tracemalloc and return peak/current traced Python memory."""
    if warmup_gc:
        gc.collect()
    tracemalloc.start()
    try:
        result = fn()
        current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return MemorySample(label=fn.__name__ if hasattr(fn, "__name__") else "bench",
                        peak_bytes=int(peak), current_bytes=int(current), result=result)


def run_memory_benchmark(
    short_lanes: int = 200,
    short_slots: int = 2,
    long_lanes: int = 1,
    long_slots: int = 2000,
    chunk_size: int = 64,
    *,
    seed: int = 20261209,
    tol: float = 1e-12,
) -> dict[str, Any]:
    """Compare dense rectangular packing peak memory against compact chunked packing."""
    packer = StowBatchPackerService()
    requests = build_long_short_mixed_requests(
        short_lanes=short_lanes,
        short_slots=short_slots,
        long_lanes=long_lanes,
        long_slots=long_slots,
        seed=seed,
    )
    total_valid = sum(len(r.vehicles) for r in requests)
    global_max_slots = max(len(r.vehicles) for r in requests)

    dense_sample = measure_peak_memory(lambda: packer.pack_batch(requests))
    dense_result = dense_sample.result

    compact_sample = measure_peak_memory(lambda: packer.pack_compact(requests, chunk_size=chunk_size))
    compact_result = compact_sample.result

    cross_check = packer.compact_matches_dense(compact_result, dense_result, tol=tol)

    dense_peak = dense_sample.peak_bytes
    compact_peak = compact_sample.peak_bytes
    reduction_ratio = 1.0 - (compact_peak / dense_peak) if dense_peak > 0 else 0.0
    halved = compact_peak <= 0.5 * dense_peak

    return {
        "workload": {
            "short_lanes": short_lanes,
            "short_slots_per_lane": short_slots,
            "long_lanes": long_lanes,
            "long_slots_per_lane": long_slots,
            "lane_count": len(requests),
            "total_valid_slots": total_valid,
            "global_max_slots": global_max_slots,
            "rectangular_cells": len(requests) * global_max_slots * packer.feature_dim,
            "valid_cells": total_valid * packer.feature_dim,
            "chunk_size": chunk_size,
            "seed": seed,
        },
        "dense_peak_bytes": dense_peak,
        "dense_peak_kb": round(dense_peak / 1024.0, 2),
        "compact_peak_bytes": compact_peak,
        "compact_peak_kb": round(compact_peak / 1024.0, 2),
        "dense_current_bytes": dense_sample.current_bytes,
        "compact_current_bytes": compact_sample.current_bytes,
        "memory_reduction_ratio": round(reduction_ratio, 6),
        "reduction_ratio": round(reduction_ratio, 6),
        "peak_memory_reduction_ratio": round(reduction_ratio, 6),
        "compact_to_dense_ratio": round(compact_peak / dense_peak, 6) if dense_peak else None,
        "peak_memory_halved": bool(halved),
        "halved": bool(halved),
        "cross_check": cross_check,
        "compact_batch_digest": compact_result.batch_digest,
        "dense_batch_digest": dense_result.batch_digest,
        "ok": bool(halved and cross_check["match"]),
    }


def format_bench_report(report: dict[str, Any]) -> str:
    """Human-readable terminal summary for the ``bench`` CLI."""
    wl = report["workload"]
    lines = [
        "=== Ferry Stow Packer Memory Benchmark (long/short lane mix) ===",
        f"lanes={wl['lane_count']} (short={wl['short_lanes']}x{wl['short_slots_per_lane']}, "
        f"long={wl['long_lanes']}x{wl['long_slots_per_lane']})",
        f"valid_slots={wl['total_valid_slots']}  global_max_slots={wl['global_max_slots']}  "
        f"rectangular_cells={wl['rectangular_cells']}  valid_cells={wl['valid_cells']}",
        f"dense rectangular peak : {report['dense_peak_kb']} KiB",
        f"compact chunked peak  : {report['compact_peak_kb']} KiB (chunk={wl['chunk_size']})",
        f"reduction             : {report['memory_reduction_ratio']:.2%} "
        f"(compact/dense={report['compact_to_dense_ratio']})",
        f"peak memory halved    : {report['peak_memory_halved']}",
        f"compact==dense slots  : {report['cross_check']['match']} "
        f"(max_diff={report['cross_check'].get('max_abs_diff')})",
        f"result                : {'PASS' if report['ok'] else 'FAIL'}",
    ]
    return "\n".join(lines)
