"""Deterministic adversarial fault-replay harness for the hardening invariants.

Exercised by ``python -m ferry_berth_feats.cli fuzz`` (alias ``fault-replay``) and by the
hardening test suite. Every check is deterministic given ``seed`` and returns a structured
pass/fail record; the harness never raises for a single failed invariant -- failures are
collected in the report so operators get the full adjudication picture.
"""

from __future__ import annotations

import random
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from ferry_berth_feats.draft_schema_bridge.service import DraftSchemaBridgeService
from ferry_berth_feats.release_scope_arbiter.contracts import (
    BatchScopeFingerprint,
    TRIGGER_TIDE_CORRECTION,
)
from ferry_berth_feats.release_scope_arbiter.service import ReleaseScopeArbiterService
from ferry_berth_feats.stow_batch_packer.contracts import StowPackRequest, TideHydroContext
from ferry_berth_feats.stow_batch_packer.memory_profile import (
    make_bench_vehicle,
    make_mux,
    run_memory_benchmark,
)
from ferry_berth_feats.stow_batch_packer.publish import FramePublicationRegistry
from ferry_berth_feats.stow_batch_packer.service import StowBatchPackerService
from ferry_berth_feats.voyage_tide_guard.contracts import (
    StaleTideRevisionError,
    TideCorrection,
    VoyageBatchCommit,
)
from ferry_berth_feats.voyage_tide_guard.service import VoyageTideRevisionGuard


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    duration_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """JSON-serializable check result."""
        return {
            "name": self.name,
            "ok": self.ok,
            "detail": self.detail,
            "error": self.error,
            "duration_ms": round(self.duration_ms, 2),
        }


def _check(name: str, fn: Callable[[], dict[str, Any]]) -> CheckResult:
    started = time.perf_counter()
    try:
        detail = fn() or {}
        ok = bool(detail.pop("ok", True))
        return CheckResult(name=name, ok=ok, detail=detail, duration_ms=(time.perf_counter() - started) * 1000)
    except Exception as exc:  # noqa: BLE001 - replay harness collects all failures
        return CheckResult(
            name=name,
            ok=False,
            error=f"{type(exc).__name__}: {exc}",
            detail={"traceback_tail": traceback.format_exc(limit=3)},
            duration_ms=(time.perf_counter() - started) * 1000,
        )


def _check_batch_order_empty_slots(seed: int, iterations: int) -> dict[str, Any]:
    packer = StowBatchPackerService()
    rng = random.Random(seed)
    worst = {"score": 0.0, "vec": 0.0}
    cases = 0
    for it in range(iterations):
        tide = round(rng.uniform(0.9, 2.4), 3)
        mux = make_mux(tide=tide, swell=round(rng.uniform(0.3, 1.1), 3),
                       tier=rng.choice(["LIVE_SENSOR", "CORRIDOR_BUOY", "ROUTE_BASELINE"]))
        hydro = TideHydroContext.from_route(
            chart_depth_m=round(rng.uniform(7.4, 9.2), 2),
            apron_elev_m=round(rng.uniform(4.0, 4.9), 2),
        )
        n_target = rng.randint(1, 6)
        target_vehicles = [
            make_bench_vehicle(f"T{it}-{s}", seed + it * 100 + s) for s in range(n_target)
        ]
        rng.shuffle(target_vehicles)
        target = StowPackRequest(
            request_id=f"TARGET-{it}", route_code="HAIKOU_XUWEI",
            vehicles=target_vehicles, mux_decision=mux, hydro=hydro,
            padding_poison_vectors=[[rng.uniform(-1e6, 1e6)] * 10 for _ in range(rng.randint(0, 3))],
            voyage_id=f"VOY-{it % 3}",
        )
        peers: list[StowPackRequest] = []
        for p in range(rng.randint(1, 6)):
            n_peer = rng.choice([0, 1, 2, rng.randint(1, 12)])
            peers.append(StowPackRequest(
                request_id=f"PEER-{it}-{p}", route_code="HAIKOU_XUWEI",
                vehicles=[make_bench_vehicle(f"P{it}-{p}-{s}", seed + 5000 + it * 50 + p * 7 + s)
                          for s in range(n_peer)],
                mux_decision=mux, hydro=hydro,
            ))
        shuffled = StowPackRequest(
            request_id=f"TARGET-SHUFFLE-{it}", route_code="HAIKOU_XUWEI",
            vehicles=list(reversed(target_vehicles)), mux_decision=mux, hydro=hydro,
        )
        report = packer.verify_order_and_slot_invariance(
            target, [target] + peers, target_idx_in_mixed=0, shuffled_target=shuffled
        )
        cases += 1
        worst["score"] = max(worst["score"], report["max_item_score_diff"])
        worst["vec"] = max(worst["vec"], report["max_item_vec_diff"])
        if not report["invariant"]:
            return {"ok": False, "cases": cases, "worst": worst, "report": report}
    return {"cases": cases, "worst_diffs": worst, "tol": 1e-9}


def _check_tide_alignment_matches_bridge(seed: int, iterations: int) -> dict[str, Any]:
    bridge = DraftSchemaBridgeService()
    packer = StowBatchPackerService()
    rng = random.Random(seed + 1)
    max_ukc_diff = 0.0
    max_stress_diff = 0.0
    for it in range(iterations):
        tide = round(rng.uniform(0.6, 3.0), 4)
        chart = round(rng.uniform(7.6, 9.0), 3)
        apron = round(rng.uniform(4.0, 4.9), 3)
        draft = round(rng.uniform(4.2, 5.6), 4)
        axle = round(rng.uniform(9.0, 16.0), 3)
        ramp = round(rng.uniform(2.5, 6.5), 3)
        payload = {
            "vehicle_id": f"ALIGN-{it}", "schema_gen": "v3",
            "vessel_draft_m": draft, "axle_load_ton": axle, "ramp_slope_deg": ramp,
        }
        bridged = bridge.bridge_record(
            payload, tide_height_m=tide, chart_depth_m=chart, berth_apron_elev_m=apron
        )
        mux = make_mux(tide=tide, swell=0.6)
        hydro = TideHydroContext.from_route(chart_depth_m=chart, apron_elev_m=apron)
        item = packer.score_item(bridged, mux, slot_index=0, hydro=hydro)
        max_ukc_diff = max(max_ukc_diff, abs(item.ukc_margin_m - bridged.ukc_margin_m))
        max_stress_diff = max(max_stress_diff, abs(item.stow_stress_index - bridged.stow_stress_index))
        if abs(item.ukc_margin_m - bridged.ukc_margin_m) > 1e-9:
            return {"ok": False, "ukc_diff": max_ukc_diff, "it": it}
        if abs(item.stow_stress_index - bridged.stow_stress_index) > 1e-9:
            return {"ok": False, "stress_diff": max_stress_diff, "it": it}
    return {"iterations": iterations, "max_ukc_diff": max_ukc_diff, "max_stress_diff": max_stress_diff}


def _check_voyage_cas() -> dict[str, Any]:
    guard = VoyageTideRevisionGuard()
    corr1 = guard.register_correction(TideCorrection(
        route_code="HAIKOU_XUWEI", voyage_id="VOY-CAS-1",
        corrected_tide_m=1.82, corrected_swell_m=0.7, revision=1, correction_id="CORR-1"))
    guard.commit_batch(VoyageBatchCommit(
        route_code="HAIKOU_XUWEI", voyage_id="VOY-CAS-1", tide_revision=1,
        result_digest="digest-new", request_id="BATCH-NEW", contract_version=3, config_hash="h3"))
    # Old batch retry at revision 0 (pre-correction) must be rejected.
    rejected = False
    code = None
    try:
        guard.commit_batch(VoyageBatchCommit(
            route_code="HAIKOU_XUWEI", voyage_id="VOY-CAS-1", tide_revision=0,
            result_digest="digest-old", request_id="BATCH-OLD"))
    except StaleTideRevisionError as exc:
        rejected = True
        code = exc.error_code
    state = guard.get_state("HAIKOU_XUWEI", "VOY-CAS-1")
    # Identical retry of the new result is idempotent.
    receipt = guard.commit_batch(VoyageBatchCommit(
        route_code="HAIKOU_XUWEI", voyage_id="VOY-CAS-1", tide_revision=1,
        result_digest="digest-new", request_id="BATCH-NEW", contract_version=3, config_hash="h3"))
    chain = guard.verify_chain()
    ok = (
        rejected and code == "STALE_TIDE_REVISION"
        and state is not None and state.latest_result_digest == "digest-new"
        and state.rejected_count == 1
        and receipt.action == "IDEMPOTENT_RETRY"
        and chain["valid"]
        and corr1.revision == 1
    )
    return {
        "ok": ok,
        "stale_rejected": rejected,
        "error_code": code,
        "stored_digest": state.latest_result_digest if state else None,
        "idempotent_action": receipt.action,
        "chain_valid": chain["valid"],
        "events": chain.get("total_events"),
    }


def _check_publish_gate() -> dict[str, Any]:
    from ferry_berth_feats.contract_wal_db import ContractSnapshot

    registry = FramePublicationRegistry()
    packer = StowBatchPackerService()
    mux3 = make_mux(contract_version=3, config_hash="cfg-v3")
    req = StowPackRequest("PUB-1", "HAIKOU_XUWEI", [make_bench_vehicle("VPUB", 1)], mux3,
                          hydro=TideHydroContext())
    frame = packer.pack_batch([req]).frames[0]
    snap3 = ContractSnapshot(version=3, version_tag="v3", config_hash="cfg-v3",
                             payload={}, created_at_utc="2026-12-09T00:00:00Z", change_note="seed")
    snap4 = ContractSnapshot(version=4, version_tag="v4", config_hash="cfg-v4",
                             payload={}, created_at_utc="2026-12-09T01:00:00Z", change_note="upgrade")
    receipt = registry.register(frame, snap3)
    stale_blocked = False
    try:
        registry.register(frame, snap4)
    except Exception as exc:  # noqa: BLE001
        stale_blocked = type(exc).__name__ == "StaleFrameContractError"
    rejections = registry.list_rejections()
    stats = registry.stats()
    ok = receipt.publication_seq == 1 and stale_blocked and stats["published"] == 1 and stats["rejected"] >= 0
    # The direct publish() helper records the rejection itself.
    try:
        registry.publish(frame, lambda: snap4)
    except Exception:  # noqa: BLE001
        pass
    stats2 = registry.stats()
    return {
        "ok": ok and stats2["rejected"] >= 1 and stats2["published"] == 1,
        "first_published_seq": receipt.publication_seq,
        "stale_blocked": stale_blocked,
        "rejection_records": len(rejections),
        "stats_after": stats2,
    }


def _check_scope_arbitration() -> dict[str, Any]:
    arbiter = ReleaseScopeArbiterService()
    regs = [
        BatchScopeFingerprint("B-A-OLD", "REQ-A-OLD", "HAIKOU_XUWEI", "VOY-A", tide_revision=0,
                              config_hash="h3", contract_version=3, frame_digest="d-a-old"),
        BatchScopeFingerprint("B-A-CUR", "REQ-A-CUR", "HAIKOU_XUWEI", "VOY-A", tide_revision=2,
                              tide_basis_digest="corr2", config_hash="h3", contract_version=3, frame_digest="d-a-cur"),
        BatchScopeFingerprint("B-B", "REQ-B", "HAIKOU_XUWEI", "VOY-B", tide_revision=0,
                              config_hash="h3", contract_version=3, frame_digest="d-b"),
        BatchScopeFingerprint("B-C", "REQ-C", "XINHAIGANG_HAIAN", "VOY-C", tide_revision=0,
                              config_hash="h3", contract_version=3, frame_digest="d-c"),
    ]
    arbiter.register_batches(regs)
    decision = arbiter.arbitrate(TRIGGER_TIDE_CORRECTION, {
        "route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-A", "tide_revision": 2,
        "correction_digest": "corr2", "tide_basis_digest": "corr2",
    })
    chunks = arbiter.plan_chunks(decision, chunk_size=2)
    chain = arbiter.verify_ledger()
    d = decision.to_dict()
    ok = (
        decision.affected_batch_ids == ["B-A-OLD"]
        and set(decision.released_batch_ids) == {"B-A-CUR", "B-B", "B-C"}
        and chunks == [["B-A-OLD"]]
        and chain["valid"]
        and d["counts"]["recompute"] == 1
        and d["counts"]["released"] == 3
    )
    return {
        "ok": ok,
        "decision_id": decision.decision_id,
        "affected": decision.affected_batch_ids,
        "released": decision.released_batch_ids,
        "chunks": chunks,
        "chain_valid": chain["valid"],
        "basis_rules": [i.matched_rule for i in decision.items],
    }


def _check_pipeline_e2e_governance() -> dict[str, Any]:
    from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline

    with tempfile.TemporaryDirectory() as tmp:
        pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "fuzz.sqlite")
        vehicles = [
            {"vehicle_id": "FUZZ-V1", "event_ts": "2026-06-15T08:40:00+08:00",
             "schema_gen": "v3", "vessel_draft_m": 4.8, "axle_load_ton": 11.5, "ramp_slope_deg": 3.9},
        ]
        outage_obs = [
            {"station_id": "TG-HKX-01", "status": "OFFLINE", "age_minutes": 40.0,
             "tide_height_m": None, "swell_height_m": None},
            {"station_id": "BUOY-QZ-MID", "status": "ONLINE", "age_minutes": 5.0,
             "tide_height_m": 1.79, "swell_height_m": 0.68},
        ]
        first = pipe.featurize_dispatch(
            "FUZZ-REQ-A", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
            vehicles, outage_obs, voyage_id="VOY-FUZZ-A",
        )
        first_digest = first["packed_frame"]["frame_digest"]
        first_tide = first["gauge_mux"]["resolved_tide_m"]
        # Tide correction for the same voyage -> revision 2 + scope decision.
        corr = pipe.record_tide_correction({
            "route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-FUZZ-A",
            "corrected_tide_m": 2.05, "corrected_swell_m": 0.72, "revision": 2,
            "correction_id": "CORR-FUZZ-A-2",
        })
        decision = corr["scope_decision"]
        recompute = pipe.run_scoped_recompute(decision, chunk_size=4)
        recomputed = next((r for r in recompute["results"] if r.get("batch_id") == "FUZZ-REQ-A"), {})
        state = pipe.voyage_guard.get_state("HAIKOU_XUWEI", "VOY-FUZZ-A")
        # The scoped recompute replayed FUZZ-REQ-A at revision 2 with corrected tide.
        replay_out = pipe.featurize_dispatch(
            "FUZZ-REQ-A", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
            vehicles, outage_obs, voyage_id="VOY-FUZZ-A", tide_revision=2,
            tide_correction={"route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-FUZZ-A",
                             "corrected_tide_m": 2.05, "corrected_swell_m": 0.72, "revision": 2,
                             "correction_id": "CORR-FUZZ-A-2"},
        )
        new_digest = replay_out["packed_frame"]["frame_digest"]
        new_tide = replay_out["gauge_mux"]["resolved_tide_m"]
        # Old batch retry at revision 0 must be rejected and must not overwrite state.
        stale_error = None
        try:
            pipe.featurize_dispatch(
                "FUZZ-REQ-A-OLDRETRY", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
                vehicles, outage_obs, voyage_id="VOY-FUZZ-A", tide_revision=0,
            )
        except StaleTideRevisionError as exc:
            stale_error = exc.error_code
        state_after = pipe.voyage_guard.get_state("HAIKOU_XUWEI", "VOY-FUZZ-A")
        # A second unaffected voyage must have been registered and released by the decision.
        pipe.featurize_dispatch(
            "FUZZ-REQ-B", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
            vehicles, outage_obs, voyage_id="VOY-FUZZ-B",
        )
        ok = (
            first["gauge_mux"]["selected_tier"] == "CORRIDOR_BUOY"
            and abs(first_tide - 1.84) < 1e-6  # 1.79 + BUOY-QZ-MID offset 0.05
            and decision["counts"]["recompute"] == 1
            and decision["released_batch_ids"] == []  # only A registered at correction time
            and recompute["succeeded"] >= 1
            and abs(new_tide - 2.05) < 1e-6
            and new_digest != first_digest
            and stale_error == "STALE_TIDE_REVISION"
            and state_after is not None and state_after.latest_result_digest == new_digest
            and pipe.scope_arbiter.verify_ledger()["valid"]
            and pipe.voyage_guard.verify_chain()["valid"]
        )
        return {
            "ok": ok,
            "first_tier": first["gauge_mux"]["selected_tier"],
            "first_tide": first_tide,
            "first_digest": first_digest,
            "new_tide": new_tide,
            "new_digest": new_digest,
            "stale_error": stale_error,
            "state_digest_after_stale_retry": state_after.latest_result_digest if state_after else None,
            "recompute_summary": {k: recompute[k] for k in ("chunk_count", "succeeded", "failed", "max_chunk_peak_kb")},
            "decision_counts": decision["counts"],
        }


def _check_memory_halving() -> dict[str, Any]:
    report = run_memory_benchmark(short_lanes=48, short_slots=2, long_lanes=1, long_slots=500, chunk_size=16)
    return {
        "ok": report["ok"],
        "dense_peak_kb": report["dense_peak_kb"],
        "compact_peak_kb": report["compact_peak_kb"],
        "reduction_ratio": report["memory_reduction_ratio"],
        "halved": report["peak_memory_halved"],
        "cross_check_match": report["cross_check"]["match"],
    }


def run_fault_replay(seed: int = 20261209, iterations: int = 24) -> dict[str, Any]:
    """Run the full deterministic adversarial replay and return a structured report."""
    checks: list[CheckResult] = [
        _check("batch_order_empty_slot_invariance", lambda: _check_batch_order_empty_slots(seed, iterations)),
        _check("tide_fallback_alignment_matches_per_item", lambda: _check_tide_alignment_matches_bridge(seed, max(iterations, 8))),
        _check("voyage_tide_revision_cas", _check_voyage_cas),
        _check("contract_stale_frame_publish_gate", _check_publish_gate),
        _check("release_scope_partial_adjudication", _check_scope_arbitration),
        _check("pipeline_correction_recompute_stale_retry", _check_pipeline_e2e_governance),
        _check("long_short_mix_peak_memory_halved", _check_memory_halving),
    ]
    passed = sum(1 for c in checks if c.ok)
    report = {
        "tool": "ferry_berth_feats.fault_replay",
        "seed": seed,
        "iterations": iterations,
        "check_total": len(checks),
        "check_passed": passed,
        "check_failed": len(checks) - passed,
        "passed": passed,
        "failed": len(checks) - passed,
        "all_passed": passed == len(checks),
        "ok": passed == len(checks),
        "checks": [c.to_dict() for c in checks],
    }
    return report


def format_fault_report(report: dict[str, Any]) -> str:
    """Human-readable replay summary."""
    lines = [
        "=== Ferry Stow Hardening Fault Replay ===",
        f"seed={report['seed']} iterations={report['iterations']} "
        f"checks={report['check_passed']}/{report['check_total']} passed",
    ]
    for check in report["checks"]:
        mark = "PASS" if check["ok"] else "FAIL"
        lines.append(f"[{mark}] {check['name']} ({check['duration_ms']} ms)")
        if not check["ok"]:
            lines.append(f"       error: {check.get('error')}")
            lines.append(f"       detail: {json_dumps(check.get('detail'))}")
    lines.append(f"overall: {'PASS' if report['ok'] else 'FAIL'}")
    return "\n".join(lines)


def json_dumps(obj: Any) -> str:
    """Compact JSON helper for report formatting."""
    import json

    return json.dumps(obj, ensure_ascii=False, default=str)[:600]
