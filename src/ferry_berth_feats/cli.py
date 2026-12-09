"""Structured JSON CLI for ferry_berth_feats."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from ferry_berth_feats.contract_wal_db import ContractConflictError
from ferry_berth_feats.fault_replay import format_fault_report, run_fault_replay
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline
from ferry_berth_feats.release_scope_arbiter.contracts import BatchScopeFingerprint
from ferry_berth_feats.release_scope_arbiter.service import ReleaseScopeArbiterService
from ferry_berth_feats.stow_batch_packer.memory_profile import (
    format_bench_report,
    run_memory_benchmark,
)
from ferry_berth_feats.stow_batch_packer.publish import StaleFrameContractError
from ferry_berth_feats.voyage_tide_guard.contracts import StaleTideRevisionError


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json_file(path_str: str) -> dict[str, Any]:
    path = Path(path_str)
    if not path.is_file():
        raise FileNotFoundError(f"Input JSON file not found: {path}")
    raw = path.read_text(encoding="utf-8-sig")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("Input JSON root must be an object")
    return data


def build_parser() -> argparse.ArgumentParser:
    """Construct CLI argument parser with demo, degraded, featurize, contract, and probe subcommands."""
    parser = argparse.ArgumentParser(
        prog="ferry_berth_feats.cli",
        description="Cross-strait Ro-Ro ferry berth stowage feature versioning & tide fallback CLI",
    )
    parser.add_argument("--db-path", default=None, help="Override SQLite WAL contract database path")
    parser.add_argument("--config-path", default=None, help="Override seed contract JSON path")
    parser.add_argument("--baselines-path", default=None, help="Override route baseline seed JSON path")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", aliases=["run"], help="Run healthy cross-strait Ro-Ro feature pipeline demo")
    subparsers.add_parser("degraded", help="Run tide outage & dirty stream degraded pipeline demo")

    feat_p = subparsers.add_parser("featurize", help="Featurize Ro-Ro vehicle stream JSON payload")
    feat_p.add_argument("--input", required=True, help="Path to JSON input payload")
    feat_p.add_argument("--request-id", default="CLI-FEAT-001", help="Dispatch request identifier")
    feat_p.add_argument("--route-code", default=None, help="Override route code")
    feat_p.add_argument("--decision-ts", default=None, help="Override causal decision timestamp")
    feat_p.add_argument("--export-audit", default=None, help="Optional path for atomic audit JSON export")
    feat_p.add_argument("--voyage-id", default=None, help="Same-voyage identity for tide revision CAS")
    feat_p.add_argument("--tide-revision", type=int, default=None, help="Tide revision this batch is built on")
    feat_p.add_argument("--tide-correction-input", default=None,
                        help="Optional JSON file with a tide correction applied before featurization")

    contract_p = subparsers.add_parser("contract", help="Inspect, upgrade, or rollback schema/binning contract")
    contract_p.add_argument(
        "--action",
        choices=["status", "history", "upgrade", "rollback"],
        default="status",
        help="Contract operation to perform",
    )
    contract_p.add_argument("--expected-version", type=int, default=None, help="Expected current contract version")
    contract_p.add_argument("--target-version", type=int, default=None, help="Target version for rollback")
    contract_p.add_argument("--version-tag", default=None, help="New version tag on upgrade")
    contract_p.add_argument("--draft-unit", choices=["m", "ft"], default=None, help="Draft unit override")
    contract_p.add_argument("--max-draft-m", type=float, default=None, help="Max draft limit in meters")
    contract_p.add_argument("--temperature", type=float, default=None, help="Calibration temperature")
    contract_p.add_argument("--note", default="cli_mutation", help="Audit change note")

    probe_p = subparsers.add_parser("probe", help="Run offline PSI/KS drift & calibration probe")
    probe_p.add_argument("--input", default=None, help="Path to drift/calibration eval JSON")
    probe_p.add_argument("--psi-bins", type=int, default=5, help="Number of quantile bins for PSI")

    bench_p = subparsers.add_parser(
        "bench", help="Long/short lane mixed-batch peak-memory benchmark (dense vs compact chunked)"
    )
    bench_p.add_argument("--short-lanes", type=int, default=200)
    bench_p.add_argument("--short-slots", type=int, default=2)
    bench_p.add_argument("--long-lanes", type=int, default=1)
    bench_p.add_argument("--long-slots", type=int, default=2000)
    bench_p.add_argument("--chunk-size", type=int, default=64)
    bench_p.add_argument("--seed", type=int, default=20261209)
    bench_p.add_argument("--assert-halved", action="store_true", help="Exit 1 unless compact peak <= 50% dense peak")

    fuzz_p = subparsers.add_parser(
        "fuzz", aliases=["fault-replay"],
        help="Deterministic adversarial replay: shuffle/empty slots, tide alignment, CAS, publish gate, scope",
    )
    fuzz_p.add_argument("--seed", type=int, default=20261209)
    fuzz_p.add_argument("--iterations", type=int, default=24)

    scope_p = subparsers.add_parser(
        "scope", help="Adjudicate release/recompute scope for a tide-correction/contract/manual change"
    )
    scope_p.add_argument("--input", "--scenario", dest="input", default=None,
                         help="JSON scenario with trigger/change/batches")
    scope_p.add_argument("--demo", action="store_true", help="Run the built-in same-voyage correction scope scenario")
    scope_p.add_argument("--ledger", default=None, help="Optional JSONL evidence ledger path")
    scope_p.add_argument("--export", default=None, help="Optional atomic JSON evidence export path")

    return parser


def _handle_featurize(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    doc = _load_json_file(args.input)
    route_code = args.route_code or str(doc.get("route_code", "HAIKOU_XUWEI"))
    decision_ts = args.decision_ts or doc.get("decision_ts", "2026-06-15T09:00:00+08:00")
    raw_vehicles = doc.get("rows", doc.get("vehicles", []))
    observations = doc.get("observations", [])
    telemetry_hist = doc.get("telemetry_history", [])
    tide_correction = doc.get("tide_correction")
    if args.tide_correction_input:
        tide_correction = _load_json_file(args.tide_correction_input)
    res = pipeline.featurize_dispatch(
        request_id=args.request_id,
        route_code=route_code,
        decision_ts=decision_ts,
        raw_vehicles=raw_vehicles,
        gauge_observations=observations,
        telemetry_history=telemetry_hist,
        voyage_id=args.voyage_id or doc.get("voyage_id"),
        tide_revision=args.tide_revision if args.tide_revision is not None else doc.get("tide_revision"),
        tide_correction=tide_correction,
    )
    if args.export_audit:
        receipt = pipeline.feat_audit.export_atomic_json(args.export_audit)
        res["audit_export"] = receipt.to_dict()
    return res


def _handle_contract(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    vault = pipeline.contract_vault
    if args.action == "status":
        snap = vault.current_snapshot()
        return {
            "action": "status",
            "active_version": snap.version,
            "version_tag": snap.version_tag,
            "config_hash": snap.config_hash,
            "storage": vault.storage_status(),
            "payload": snap.payload,
        }
    if args.action == "history":
        hist = vault.history()
        return {
            "action": "history",
            "active_version": hist.active_version,
            "version_tag": hist.version_tag,
            "config_hash": hist.config_hash,
            "degraded_storage": hist.degraded_storage,
            "fallback_reason": hist.fallback_reason,
            "revisions": hist.revisions,
        }
    if args.expected_version is None:
        raise ValueError("--expected-version is required for upgrade and rollback")
    if args.action == "upgrade":
        spec = ContractUpgradeSpec(
            expected_version=args.expected_version,
            version_tag=args.version_tag,
            draft_unit=args.draft_unit,
            max_draft_m=args.max_draft_m,
            temperature=args.temperature,
            change_note=args.note,
        )
        return vault.upgrade_contract(spec).to_dict()
    if args.target_version is None:
        raise ValueError("--target-version is required for rollback")
    return vault.rollback_contract(
        expected_version=args.expected_version,
        target_version=args.target_version,
        change_note=args.note,
    ).to_dict()


def _handle_probe(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    input_path = args.input or str(_project_root() / "sample_data" / "drift_calibration_eval.json")
    doc = _load_json_file(input_path)
    pipeline.drift_probe.psi_bins = max(2, int(args.psi_bins))
    report = pipeline.drift_probe.run_probe(
        baseline_features=doc.get("baseline_features", {}),
        current_features=doc.get("current_features", {}),
        eval_records=doc.get("eval_records", []),
    )
    return report.to_dict()


def _handle_bench(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    report = run_memory_benchmark(
        short_lanes=int(args.short_lanes),
        short_slots=int(args.short_slots),
        long_lanes=int(args.long_lanes),
        long_slots=int(args.long_slots),
        chunk_size=int(args.chunk_size),
        seed=int(args.seed),
    )
    payload = dict(report)
    payload["text_report"] = format_bench_report(report)
    code = 1 if args.assert_halved and not report["ok"] else 0
    return code, payload


def _handle_fuzz(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    report = run_fault_replay(seed=int(args.seed), iterations=int(args.iterations))
    payload = dict(report)
    payload["text_report"] = format_fault_report(report)
    return (0 if report["ok"] else 1), payload


def _handle_scope(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    arbiter = ReleaseScopeArbiterService(ledger_path=args.ledger)
    if args.demo or args.input is None:
        scenario = {
            "trigger": "TIDE_CORRECTION",
            "change": {
                "route_code": "HAIKOU_XUWEI",
                "voyage_id": "VOY-SCOPE-DEMO",
                "tide_revision": 2,
                "correction_digest": "corr-demo-2",
                "tide_basis_digest": "corr-demo-2",
            },
            "batches": [
                {"batch_id": "B-A-OLD", "request_id": "REQ-A-OLD", "route_code": "HAIKOU_XUWEI",
                 "voyage_id": "VOY-SCOPE-DEMO", "tide_revision": 0, "config_hash": "h3",
                 "contract_version": 3, "frame_digest": "d-old"},
                {"batch_id": "B-A-CUR", "request_id": "REQ-A-CUR", "route_code": "HAIKOU_XUWEI",
                 "voyage_id": "VOY-SCOPE-DEMO", "tide_revision": 2, "tide_basis_digest": "corr-demo-2",
                 "config_hash": "h3", "contract_version": 3, "frame_digest": "d-cur"},
                {"batch_id": "B-B", "request_id": "REQ-B", "route_code": "HAIKOU_XUWEI",
                 "voyage_id": "VOY-OTHER", "tide_revision": 0, "config_hash": "h3",
                 "contract_version": 3, "frame_digest": "d-b"},
                {"batch_id": "B-C", "request_id": "REQ-C", "route_code": "YANTAI_DALIAN",
                 "voyage_id": "VOY-YD", "tide_revision": 0, "config_hash": "h3",
                 "contract_version": 3, "frame_digest": "d-c"},
            ],
        }
    else:
        scenario = _load_json_file(args.input)
    trigger = str(scenario.get("trigger", "TIDE_CORRECTION"))
    change = scenario.get("change") or {k: v for k, v in scenario.items() if k != "batches"}
    for raw_fp in scenario.get("batches", []):
        known = {f for f in BatchScopeFingerprint.__dataclass_fields__}
        arbiter.register_batch(BatchScopeFingerprint(**{k: v for k, v in raw_fp.items() if k in known}))
    batch_ids = scenario.get("batch_ids")
    decision = arbiter.arbitrate(trigger, change, batch_ids=batch_ids)
    export_receipt = arbiter.export_evidence(args.export) if args.export else None
    payload = {
        "action": "scope",
        "decision": decision.to_dict(),
        "ledger_verification": arbiter.verify_ledger(),
        "evidence": arbiter.list_evidence(),
        "export": export_receipt,
    }
    # Non-zero exit only when the adjudication itself found an internal ledger inconsistency.
    code = 0 if payload["ledger_verification"]["valid"] else 1
    return code, payload


def execute_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, Any]]:
    """Execute CLI command and return (exit_code, json_payload)."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    pipeline = FerryBerthFeaturePipeline(
        db_path=args.db_path,
        config_path=args.config_path,
        baselines_path=args.baselines_path,
    )
    try:
        if args.command in ("demo", "run"):
            return 0, pipeline.run_demo_scenario()
        if args.command == "degraded":
            return 0, pipeline.run_degraded_scenario()
        if args.command == "featurize":
            return 0, _handle_featurize(pipeline, args)
        if args.command == "contract":
            return 0, _handle_contract(pipeline, args)
        if args.command == "probe":
            return 0, _handle_probe(pipeline, args)
        if args.command == "bench":
            return _handle_bench(args)
        if args.command in ("fuzz", "fault-replay"):
            return _handle_fuzz(args)
        if args.command == "scope":
            return _handle_scope(args)
        return 2, {"error_code": "UNKNOWN_COMMAND", "detail": str(args.command)}
    except ContractConflictError as exc:
        return 1, {
            "error_code": "STALE_CONTRACT_VERSION",
            "expected_version": exc.expected_version,
            "actual_version": exc.actual_version,
            "detail": str(exc),
        }
    except StaleFrameContractError as exc:
        return 1, exc.to_dict()
    except StaleTideRevisionError as exc:
        return 1, exc.to_dict()
    except (FileNotFoundError, ValueError, KeyError) as exc:
        return 1, {"error_code": "INVALID_INPUT", "detail": str(exc)}


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint printing structured JSON output."""
    code, payload = execute_cli(argv)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
