"""Hardening regression tests for the pre-departure stowage packing incident.

Covers the seven acceptance themes from the issue:
1. Tide-gauge outage fallback must propagate into tide-derived draft features and keep
   mixed-batch features identical to per-item results.
2. Long/short lane mixed batches must not spike peak memory (compact chunked path halving).
3. Shuffled order and empty/padded slots must not change per-vehicle scores/digests.
4. Stale contract versions (concurrent upgrade/rollback) must never publish frames.
5. Same-voyage tide corrections must make old batch retries fail CAS without overwriting.
6. The system must adjudicate recompute/release scope per voyage and retain evidence.
7. CLI bench/fuzz/scope and HTTP governance surfaces expose the same guarantees.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from ferry_berth_feats.cli import execute_cli
from ferry_berth_feats.contract_wal_db import ContractSnapshot
from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.gauge_outage_mux.service import GaugeOutageMuxService
from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline
from ferry_berth_feats.release_scope_arbiter.contracts import (
    BatchScopeFingerprint,
    TRIGGER_CONTRACT_CHANGE,
    TRIGGER_TIDE_CORRECTION,
)
from ferry_berth_feats.release_scope_arbiter.service import ReleaseScopeArbiterService
from ferry_berth_feats.server import create_berth_http_server
from ferry_berth_feats.stow_batch_packer.contracts import (
    StowPackRequest,
    TideHydroContext,
)
from ferry_berth_feats.stow_batch_packer.memory_profile import (
    build_long_short_mixed_requests,
    make_bench_vehicle,
    run_memory_benchmark,
)
from ferry_berth_feats.stow_batch_packer.publish import (
    FramePublicationRegistry,
    StaleFrameContractError,
)
from ferry_berth_feats.stow_batch_packer.service import StowBatchPackerService
from ferry_berth_feats.voyage_tide_guard.contracts import (
    StaleTideRevisionError,
    TideCorrection,
    VoyageBatchCommit,
)
from ferry_berth_feats.voyage_tide_guard.service import VoyageTideRevisionGuard

SEED_PATH = Path(__file__).resolve().parents[1] / "configs" / "berth_baselines_seed.json"
CONFIG_PATH = Path(__file__).resolve().parents[1] / "configs" / "ferry_contract.json"


def _seed_mux() -> GaugeOutageMuxService:
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
    return GaugeOutageMuxService.from_seed_dict(seed)


def _outage_observations() -> list[dict]:
    return [
        {"station_id": "TG-HKX-01", "status": "OFFLINE", "age_minutes": 42.0,
         "tide_height_m": None, "swell_height_m": None},
        {"station_id": "BUOY-QZ-EAST", "status": "ONLINE", "age_minutes": 34.0,
         "tide_height_m": 1.85, "swell_height_m": 0.72},
        {"station_id": "BUOY-QZ-MID", "status": "ONLINE", "age_minutes": 4.5,
         "tide_height_m": 1.79, "swell_height_m": 0.68},
    ]


class TestTideFallbackDerivedAlignment(unittest.TestCase):
    def test_buoy_fallback_tide_aligns_ukc_and_stress_with_per_item_bridge(self) -> None:
        mux_svc = _seed_mux()
        decision = mux_svc.resolve_hydrology("HAIKOU_XUWEI", _outage_observations())
        self.assertEqual(decision.selected_tier, "CORRIDOR_BUOY")
        self.assertAlmostEqual(decision.resolved_tide_m, 1.84, places=6)  # 1.79 + 0.05 offset

        from ferry_berth_feats.draft_schema_bridge.service import DraftSchemaBridgeService

        bridge = DraftSchemaBridgeService()
        payload = {"vehicle_id": "ALIGN-1", "schema_gen": "v3", "vessel_draft_m": 4.8,
                   "axle_load_ton": 11.5, "ramp_slope_deg": 3.9}
        hydro = TideHydroContext.from_route(7.9, 4.25)
        bridged = bridge.bridge_record(
            payload, tide_height_m=decision.resolved_tide_m,
            chart_depth_m=7.9, berth_apron_elev_m=4.25,
        )
        packer = StowBatchPackerService()
        item = packer.score_item(bridged, decision, slot_index=0, hydro=hydro)

        self.assertAlmostEqual(item.ukc_margin_m, bridged.ukc_margin_m, places=9)
        self.assertAlmostEqual(item.effective_clearance_ratio, bridged.effective_clearance_ratio, places=9)
        self.assertAlmostEqual(item.stow_stress_index, bridged.stow_stress_index, places=9)
        # Physical expectation: chart 7.9 + tide 1.84 - draft 4.8 = 4.94
        self.assertAlmostEqual(item.ukc_margin_m, 4.94, places=9)

    def test_other_route_hydro_context_resolved_from_mux_diagnostics(self) -> None:
        seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
        mux_svc = GaugeOutageMuxService.from_seed_dict(seed)
        # YANTAI_DALIAN primary gauge healthy at tide 2.10; chart depth 8.8.
        decision = mux_svc.resolve_hydrology(
            "YANTAI_DALIAN",
            [{"station_id": "TG-YDL-01", "status": "ONLINE", "age_minutes": 2.0,
              "tide_height_m": 2.10, "swell_height_m": 0.80}],
        )
        self.assertEqual(decision.diagnostics["chart_depth_m"], 8.8)
        vehicle = BridgedVehicleFeatures(
            vehicle_id="YD-1", source_schema_gen="v3", vessel_draft_m=5.2,
            axle_load_ton=12.0, ramp_slope_deg=4.0, draft_utilization=5.2 / 6.8,
            axle_load_ratio=12.0 / 18.5, ukc_margin_m=0.0, effective_clearance_ratio=0.0,
            stow_stress_index=0.5, draft_bin_idx=2, axle_bin_idx=2,
            derived_eval_order=[], contract_version=3, config_hash="h",
        )
        # No explicit hydro -> packer must pick chart 8.8 from mux diagnostics.
        item = StowBatchPackerService().score_item(vehicle, decision, slot_index=0)
        self.assertAlmostEqual(item.ukc_margin_m, 8.8 + 2.10 - 5.2, places=9)

    def test_baseline_fallback_tide_propagates_through_pipeline_frame(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "align.sqlite")
            res = pipe.featurize_dispatch(
                request_id="ALIGN-PIPE", route_code="HAIKOU_XUWEI",
                decision_ts="2026-06-15T09:00:00+08:00",
                raw_vehicles=[{"vehicle_id": "V1", "event_ts": "2026-06-15T08:40:00+08:00",
                               "schema_gen": "v3", "vessel_draft_m": 5.0,
                               "axle_load_ton": 12.0, "ramp_slope_deg": 4.0}],
                gauge_observations=[{"station_id": "TG-HKX-01", "status": "MAINTENANCE",
                                     "age_minutes": 1.0, "tide_height_m": 1.0, "swell_height_m": 0.5}],
                voyage_id="VOY-ALIGN",
            )
            self.assertEqual(res["gauge_mux"]["selected_tier"], "ROUTE_BASELINE")
            tide = res["gauge_mux"]["resolved_tide_m"]
            self.assertAlmostEqual(tide, 1.68, places=6)
            item = res["packed_frame"]["item_results"][0]
            self.assertAlmostEqual(item["ukc_margin_m"], 7.9 + tide - 5.0, places=6)
            self.assertTrue(res["publication"] is not None)
            self.assertEqual(res["voyage_commit"]["action"], "COMMITTED")


class TestOrderShuffleEmptySlotInvariance(unittest.TestCase):
    def test_shuffled_mixed_batch_and_empty_slots_keep_item_scores(self) -> None:
        packer = StowBatchPackerService()
        mux_svc = _seed_mux()
        mux = mux_svc.resolve_hydrology(
            "HAIKOU_XUWEI",
            [{"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 2.0,
              "tide_height_m": 1.72, "swell_height_m": 0.61}],
        )
        hydro = TideHydroContext.from_route(7.9, 4.25)
        vehicles = [make_bench_vehicle(f"ORD-{s}", 100 + s) for s in range(5)]
        import random
        rng = random.Random(7)
        rng.shuffle(vehicles)
        target = StowPackRequest("ORD-TARGET", "HAIKOU_XUWEI", vehicles, mux, hydro=hydro,
                                  padding_poison_vectors=[[1e6] * 10, [-1e6] * 10])
        short_peer = StowPackRequest(
            "ORD-SHORT", "HAIKOU_XUWEI",
            [make_bench_vehicle("ORD-SHORT-V", 200)],
            mux, hydro=hydro,
        )
        long_peer = StowPackRequest(
            "ORD-LONG", "HAIKOU_XUWEI",
            [make_bench_vehicle(f"ORD-LONG-{s}", 300 + s) for s in range(9)],
            mux, hydro=hydro,
        )
        shuffled = StowPackRequest("ORD-SHUFFLED", "HAIKOU_XUWEI", list(reversed(vehicles)), mux, hydro=hydro)
        report = packer.verify_order_and_slot_invariance(
            target, [target, short_peer, long_peer], target_idx_in_mixed=0, shuffled_target=shuffled
        )
        self.assertTrue(report["invariant"], msg=json.dumps(report, default=str))
        self.assertLess(report["max_item_score_diff"], 1e-9)
        self.assertLess(report["max_item_vec_diff"], 1e-9)
        self.assertTrue(report["shuffle"]["shuffle_invariant"])

        # Empty vehicle lane in a mixed batch yields a zero score and no crash.
        empty_req = StowPackRequest("ORD-EMPTY", "HAIKOU_XUWEI", [], mux, hydro=hydro)
        res = packer.pack_batch([empty_req, long_peer])
        self.assertEqual(res.frames[0].valid_mask, [0] * 9)
        self.assertEqual(res.frames[0].berth_stow_score, 0.0)


class TestCompactMemoryHalving(unittest.TestCase):
    def test_compact_chunked_peak_is_under_half_dense_and_values_match(self) -> None:
        report = run_memory_benchmark(
            short_lanes=60, short_slots=2, long_lanes=1, long_slots=600, chunk_size=16
        )
        self.assertTrue(report["cross_check"]["match"], msg=str(report["cross_check"]))
        self.assertTrue(report["peak_memory_halved"], msg=str(report))
        self.assertGreater(report["memory_reduction_ratio"], 0.5)
        self.assertLessEqual(report["compact_to_dense_ratio"], 0.5)

    def test_compact_lane_stores_only_valid_slots(self) -> None:
        requests = build_long_short_mixed_requests(short_lanes=4, short_slots=2, long_lanes=1, long_slots=20)
        packer = StowBatchPackerService()
        compact = packer.pack_compact(requests, chunk_size=3)
        dense = packer.pack_batch(requests)
        self.assertEqual(compact.lane_count, len(requests))
        self.assertEqual(compact.total_valid_slots, sum(len(r.vehicles) for r in requests))
        check = packer.compact_matches_dense(compact, dense)
        self.assertTrue(check["match"])
        # The long lane compact array has exactly valid_count * dim doubles (no padding).
        long_lane = next(l for l in compact.lanes if l.request_id == "LANE-LONG-00")
        self.assertEqual(len(long_lane.slot_values), 20 * compact.feature_dim)


class TestContractPublishGate(unittest.TestCase):
    def _frame_from_pipeline(self, pipe: FerryBerthFeaturePipeline, request_id: str) -> StowPackRequest:
        obs = [{"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 2.0,
                "tide_height_m": 1.72, "swell_height_m": 0.61}]
        mux = pipe.gauge_mux.resolve_hydrology("HAIKOU_XUWEI", obs)
        hydro = pipe.hydro_context_for_route("HAIKOU_XUWEI")
        veh = pipe.schema_bridge.bridge_record(
            {"vehicle_id": f"{request_id}-V", "schema_gen": "v3", "vessel_draft_m": 4.8,
             "axle_load_ton": 11.5, "ramp_slope_deg": 3.9},
            tide_height_m=mux.resolved_tide_m, chart_depth_m=7.9, berth_apron_elev_m=4.25,
        )
        return StowPackRequest(request_id, "HAIKOU_XUWEI", [veh], mux, hydro=hydro)

    def test_stale_frame_rejected_after_concurrent_upgrade_and_never_published(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "gate.sqlite")
            req = self._frame_from_pipeline(pipe, "GATE-OLD")
            frame = pipe.batch_packer.pack_batch([req]).frames[0]
            snap = pipe.contract_vault.current_snapshot()
            self.assertEqual((frame.contract_version, frame.config_hash), (snap.version, snap.config_hash))
            receipt = pipe.publish_frame(frame)
            self.assertEqual(receipt.contract_version, 3)
            self.assertEqual(pipe.publish_registry.stats()["published"], 1)

            # Concurrent-style contract upgrade advances the active version/hash.
            pipe.upgrade_and_invalidate(
                ContractUpgradeSpec(expected_version=3, max_draft_m=6.2, version_tag="v4-gate")
            )
            with self.assertRaises(StaleFrameContractError) as ctx:
                pipe.publish_frame(frame)
            self.assertEqual(ctx.exception.error_code, "STALE_FRAME_CONTRACT")
            self.assertEqual(ctx.exception.active_version, 4)
            # The stale frame is not in the registry; a rejection record is retained.
            self.assertEqual(pipe.publish_registry.stats()["published"], 1)
            self.assertGreaterEqual(pipe.publish_registry.stats()["rejected"], 1)
            self.assertTrue(any(r["frame_digest"] == frame.frame_digest
                                for r in pipe.publish_registry.list_rejections()))

            # A frame built under the new contract publishes fine.
            req4 = self._frame_from_pipeline(pipe, "GATE-NEW")
            frame4 = pipe.batch_packer.pack_batch([req4]).frames[0]
            self.assertEqual(frame4.contract_version, 4)
            receipt4 = pipe.publish_frame(frame4)
            self.assertEqual(receipt4.contract_version, 4)

    def test_publish_batch_all_or_nothing_on_mixed_contract_frames(self) -> None:
        registry = FramePublicationRegistry()
        snap3 = ContractSnapshot(3, "v3", "h3", {}, "2026-12-09T00:00:00Z", "seed")
        snap4 = ContractSnapshot(4, "v4", "h4", {}, "2026-12-09T01:00:00Z", "up")
        packer = StowBatchPackerService()
        from ferry_berth_feats.stow_batch_packer.memory_profile import make_mux
        f3 = packer.pack_batch([StowPackRequest("F3", "R", [make_bench_vehicle("V3", 1)],
                                                 make_mux(contract_version=3, config_hash="h3"))]).frames[0]
        f4 = packer.pack_batch([StowPackRequest("F4", "R", [make_bench_vehicle("V4", 2)],
                                                 make_mux(contract_version=4, config_hash="h4"))]).frames[0]
        with self.assertRaises(StaleFrameContractError):
            registry.publish_batch([f3, f4], lambda: snap4)
        # All-or-nothing: the stale f3 is rejected; the matching f4 is not registered either.
        self.assertEqual(registry.stats()["published"], 0)
        self.assertEqual(registry.stats()["rejected"], 1)
        receipts = registry.publish_batch([f4], lambda: snap4)
        self.assertEqual(len(receipts), 1)
        self.assertEqual(registry.stats()["published"], 1)


class TestVoyageTideRevisionCas(unittest.TestCase):
    def test_old_retry_cannot_overwrite_corrected_result(self) -> None:
        guard = VoyageTideRevisionGuard()
        guard.register_correction(TideCorrection(
            route_code="R", voyage_id="V", corrected_tide_m=2.0, revision=1, correction_id="C1"))
        guard.commit_batch(VoyageBatchCommit("R", "V", 1, "new-digest", request_id="NEW",
                                              contract_version=3, config_hash="h3"))
        with self.assertRaises(StaleTideRevisionError) as ctx:
            guard.commit_batch(VoyageBatchCommit("R", "V", 0, "old-digest", request_id="OLD"))
        self.assertEqual(ctx.exception.error_code, "STALE_TIDE_REVISION")
        state = guard.get_state("R", "V")
        self.assertEqual(state.latest_result_digest, "new-digest")
        self.assertEqual(state.rejected_count, 1)
        # Identical retry of the new result is idempotent.
        receipt = guard.commit_batch(VoyageBatchCommit("R", "V", 1, "new-digest", request_id="NEW",
                                                        contract_version=3, config_hash="h3"))
        self.assertEqual(receipt.action, "IDEMPOTENT_RETRY")
        self.assertTrue(guard.verify_chain()["valid"])
        self.assertEqual(guard.stats()["rejections"], 1)

    def test_pipeline_same_request_old_retry_rejected_after_corrected_recompute(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "voy.sqlite")
            vehicles = [{"vehicle_id": "V", "event_ts": "2026-06-15T08:40:00+08:00", "schema_gen": "v3",
                         "vessel_draft_m": 4.8, "axle_load_ton": 11.5, "ramp_slope_deg": 3.9}]
            obs = _outage_observations()
            first = pipe.featurize_dispatch("BATCH-V", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
                                            vehicles, obs, voyage_id="VOY-CAS")
            old_digest = first["packed_frame"]["frame_digest"]
            pipe.record_tide_correction({"route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-CAS",
                                         "corrected_tide_m": 2.05, "corrected_swell_m": 0.7, "revision": 2})
            decision = pipe.scope_arbiter.list_decisions()[-1]
            recompute = pipe.run_scoped_recompute(decision, chunk_size=4)
            self.assertEqual(recompute["failed"], 0)
            new_digest = pipe.voyage_guard.get_state("HAIKOU_XUWEI", "VOY-CAS").latest_result_digest
            self.assertNotEqual(old_digest, new_digest)

            # The SAME batch id retried with the old revision must be refused and keep new result.
            with self.assertRaises(StaleTideRevisionError):
                pipe.featurize_dispatch("BATCH-V", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
                                        vehicles, obs, voyage_id="VOY-CAS", tide_revision=0)
            state = pipe.voyage_guard.get_state("HAIKOU_XUWEI", "VOY-CAS")
            self.assertEqual(state.latest_result_digest, new_digest)
            self.assertGreaterEqual(state.rejected_count, 1)
            self.assertTrue(pipe.voyage_guard.verify_chain()["valid"])


class TestVoyageStorePersistence(unittest.TestCase):
    def test_guard_state_and_chain_survive_new_instance(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "voyage.sqlite"
            guard1 = VoyageTideRevisionGuard(db_path=db_path)
            guard1.register_correction(TideCorrection(
                route_code="R", voyage_id="V", corrected_tide_m=2.1, revision=2, correction_id="C2"))
            guard1.commit_batch(VoyageBatchCommit("R", "V", 2, "digest-2", request_id="N",
                                                   contract_version=4, config_hash="h4"))
            with self.assertRaises(StaleTideRevisionError):
                guard1.commit_batch(VoyageBatchCommit("R", "V", 1, "digest-old"))
            self.assertTrue(guard1.verify_chain()["valid"])
            guard1 = None  # drop the first instance

            # A fresh guard (new process/worker analogue) restores state + chain and enforces CAS.
            guard2 = VoyageTideRevisionGuard(db_path=db_path)
            state = guard2.get_state("R", "V")
            self.assertEqual(state.tide_revision, 2)
            self.assertEqual(state.result_revision, 2)
            self.assertEqual(state.latest_result_digest, "digest-2")
            self.assertEqual(state.rejected_count, 1)
            self.assertTrue(guard2.verify_chain()["valid"])
            with self.assertRaises(StaleTideRevisionError):
                guard2.commit_batch(VoyageBatchCommit("R", "V", 0, "digest-even-older"))
            self.assertEqual(guard2.get_state("R", "V").latest_result_digest, "digest-2")

            diag = guard2.store.diagnostics()
            self.assertFalse(diag["degraded_storage"])


class TestScopeArbitrationEvidence(unittest.TestCase):
    def test_tide_correction_scopes_only_matching_voyage_and_keeps_evidence(self) -> None:
        arbiter = ReleaseScopeArbiterService()
        arbiter.register_batches([
            BatchScopeFingerprint("A-OLD", "REQ-A-OLD", "ROUTE", "VOY-A", tide_revision=0, frame_digest="d1"),
            BatchScopeFingerprint("A-NEW", "REQ-A-NEW", "ROUTE", "VOY-A", tide_revision=2,
                                  tide_basis_digest="c2", frame_digest="d2"),
            BatchScopeFingerprint("B", "REQ-B", "ROUTE", "VOY-B", tide_revision=0, frame_digest="d3"),
            BatchScopeFingerprint("C", "REQ-C", "OTHER-ROUTE", "VOY-C", tide_revision=0, frame_digest="d4"),
        ])
        decision = arbiter.arbitrate(TRIGGER_TIDE_CORRECTION, {
            "route_code": "ROUTE", "voyage_id": "VOY-A", "tide_revision": 2, "tide_basis_digest": "c2"})
        self.assertEqual(decision.affected_batch_ids, ["A-OLD"])
        self.assertEqual(set(decision.released_batch_ids), {"A-NEW", "B", "C"})
        self.assertEqual(arbiter.plan_chunks(decision, chunk_size=1), [["A-OLD"]])
        self.assertTrue(arbiter.verify_ledger()["valid"])

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "evidence" / "scope.json"
            receipt = arbiter.export_evidence(out)
            self.assertTrue(out.is_file())
            bundle = json.loads(out.read_text(encoding="utf-8"))
            self.assertTrue(bundle["chain_valid"])
            self.assertEqual(bundle["decisions"][0]["decision_digest"], decision.decision_digest)

    def test_contract_change_blocks_unpublished_and_releases_published_immutable(self) -> None:
        arbiter = ReleaseScopeArbiterService()
        arbiter.register_batches([
            BatchScopeFingerprint("PUB-OLD", "P1", "R", "V", contract_version=3, config_hash="h3",
                                  frame_digest="d", published=True),
            BatchScopeFingerprint("PEND-OLD", "P2", "R", "V", contract_version=3, config_hash="h3",
                                  frame_digest="d2", published=False),
            BatchScopeFingerprint("PEND-NEW", "P3", "R", "V", contract_version=4, config_hash="h4",
                                  frame_digest="d3", published=False),
        ])
        decision = arbiter.arbitrate(TRIGGER_CONTRACT_CHANGE, {"contract_version": 4, "config_hash": "h4"})
        self.assertEqual(decision.blocked_batch_ids, ["PEND-OLD"])
        self.assertEqual(decision.affected_batch_ids, [])
        self.assertEqual(set(decision.released_batch_ids), {"PUB-OLD", "PEND-NEW"})
        rules = {i.batch_id: i.matched_rule for i in decision.items}
        self.assertEqual(rules["PUB-OLD"], "SCOPE_PUBLISHED_FRAME_IMMUTABLE")
        self.assertEqual(rules["PEND-OLD"], "SCOPE_CONTRACT_STALE_UNPUBLISHED")

    def test_pipeline_scoped_recompute_touches_only_affected_voyage(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "scope.sqlite")
            vehicles = [{"vehicle_id": "V", "event_ts": "2026-06-15T08:40:00+08:00", "schema_gen": "v3",
                         "vessel_draft_m": 4.8, "axle_load_ton": 11.5, "ramp_slope_deg": 3.9}]
            obs = _outage_observations()
            pipe.featurize_dispatch("BATCH-A", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
                                    vehicles, obs, voyage_id="VOY-A")
            pipe.featurize_dispatch("BATCH-B", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00",
                                    vehicles, obs, voyage_id="VOY-B")
            b_before = pipe.scope_arbiter.get_batch("BATCH-B").frame_digest
            pipe.record_tide_correction({"route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-A",
                                         "corrected_tide_m": 2.05, "corrected_swell_m": 0.7, "revision": 1})
            decision_dict = pipe.scope_arbiter.list_decisions()[-1]
            recompute = pipe.run_scoped_recompute(decision_dict, chunk_size=2)
            self.assertEqual(recompute["planned_recompute_count"], 1)
            self.assertEqual(recompute["succeeded"], 1)
            self.assertEqual([r["batch_id"] for r in recompute["results"]], ["BATCH-A"])
            # Unaffected voyage B fingerprint/result is untouched.
            self.assertEqual(pipe.scope_arbiter.get_batch("BATCH-B").frame_digest, b_before)
            self.assertTrue(recompute["scope_ledger_valid"])


class TestCliHardeningCommands(unittest.TestCase):
    def test_cli_run_bench_fuzz_scope(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli_hard.sqlite")
            code_run, out_run = execute_cli(["--db-path", db, "run"])
            self.assertEqual(code_run, 0)
            self.assertEqual(out_run["contract_version"], 3)

            code_bench, bench = execute_cli(
                ["--db-path", db, "bench", "--short-lanes", "40", "--long-slots", "300",
                 "--chunk-size", "16", "--assert-halved"])
            self.assertEqual(code_bench, 0, msg=json.dumps(bench)[:500])
            self.assertTrue(bench["peak_memory_halved"])
            self.assertTrue(bench["cross_check"]["match"])

            code_fuzz, fuzz = execute_cli(["--db-path", db, "fuzz", "--iterations", "6"])
            self.assertEqual(code_fuzz, 0, msg=json.dumps(fuzz, default=str)[:1000])
            self.assertTrue(fuzz["ok"])
            self.assertEqual(fuzz["check_failed"], 0)

            export_path = str(Path(tmp) / "scope_evidence.json")
            code_scope, scope = execute_cli(
                ["--db-path", db, "scope", "--demo", "--export", export_path])
            self.assertEqual(code_scope, 0)
            self.assertEqual(scope["decision"]["counts"]["recompute"], 1)
            self.assertTrue(Path(export_path).is_file())

    def test_cli_fault_replay_alias(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "alias.sqlite")
            code, out = execute_cli(["--db-path", db, "fault-replay", "--iterations", "2"])
            self.assertEqual(code, 0)
            self.assertTrue(out["ok"])


class TestHttpHardeningEndpoints(unittest.TestCase):
    def _server(self, tmp: str):
        pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "http_hard.sqlite")
        srv = create_berth_http_server(host="127.0.0.1", port=0, pipeline=pipe)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        return pipe, srv, thread

    def _call(self, base: str, method: str, path: str, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(base + path, data=data,
                                     headers={"Content-Type": "application/json"}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_pack_alignment_correction_and_stale_retry_over_http(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe, srv, thread = self._server(tmp)
            port = srv.server_address[1]
            base = f"http://127.0.0.1:{port}"
            try:
                with urllib.request.urlopen(f"{base}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode())["routes"]
                paths = {r["path"] for r in routes}
                self.assertIn("/api/v1/release/arbitrate", paths)
                self.assertIn("/api/v1/voyage/tide-correction", paths)

                obs = _outage_observations()
                vehicles = [{"vehicle_id": "HTTP-V", "schema_gen": "v3", "vessel_draft_m": 4.8,
                             "axle_load_ton": 11.5, "ramp_slope_deg": 3.9}]
                old_pack = {"requests": [{
                    "request_id": "HTTP-OLD", "route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-HTTP",
                    "tide_revision": 0, "observations": obs, "vehicles": vehicles}]}
                st, out = self._call(base, "POST", "/api/v1/stow/pack", old_pack)
                self.assertEqual(st, 200)
                data = out["data"]
                self.assertEqual(data["mux_decisions"][0]["selected_tier"], "CORRIDOR_BUOY")
                self.assertAlmostEqual(data["mux_decisions"][0]["resolved_tide_m"], 1.84, places=5)
                item = data["frames"][0]["item_results"][0]
                self.assertAlmostEqual(item["ukc_margin_m"], 4.94, places=5)
                self.assertEqual(data["voyage_commits"]["HTTP-OLD"]["action"], "COMMITTED")

                st, corr = self._call(base, "POST", "/api/v1/voyage/tide-correction", {
                    "route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-HTTP",
                    "corrected_tide_m": 2.05, "corrected_swell_m": 0.7, "revision": 2})
                self.assertEqual(st, 200)
                self.assertEqual(corr["data"]["scope_decision"]["counts"]["recompute"], 1)

                new_pack = {"requests": [{
                    "request_id": "HTTP-NEW", "route_code": "HAIKOU_XUWEI", "voyage_id": "VOY-HTTP",
                    "tide_revision": 2,
                    "observations": [{"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 0,
                                      "tide_height_m": 2.05, "swell_height_m": 0.7}],
                    "vehicles": vehicles}]}
                st, new_out = self._call(base, "POST", "/api/v1/stow/pack", new_pack)
                self.assertEqual(st, 200)
                self.assertEqual(new_out["data"]["voyage_commits"]["HTTP-NEW"]["action"], "COMMITTED")

                # Old batch retry now conflicts with the newer voyage result -> 409.
                st, stale = self._call(base, "POST", "/api/v1/stow/pack", old_pack)
                self.assertEqual(st, 409)
                self.assertEqual(stale["error_code"], "STALE_TIDE_REVISION")
                self.assertEqual(stale["current_revision"], 2)

                st, decisions = self._call(base, "GET", "/api/v1/release/decisions")
                self.assertEqual(st, 200)
                self.assertTrue(decisions["data"]["ledger_verification"]["valid"])
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
