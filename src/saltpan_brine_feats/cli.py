"""CLI entrypoints for saltpan_brine_feats."""

from __future__ import annotations

import argparse
import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Sequence

from saltpan_brine_feats.baume_schema_bridge.service import CyclicTransformDagError
from saltpan_brine_feats.brine_contract_vault.service import ContractValidationError
from saltpan_brine_feats.brine_stream_guard.service import BrineStreamGuardError
from saltpan_brine_feats.pipeline import SaltpanFeaturePipeline
from saltpan_brine_feats.rollout_governor.contracts import ResourceBudget, RolloutProposal
from saltpan_brine_feats.saltpan_store import SaltpanStoreError


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_files() -> tuple[Path, Path, Path, Path]:
    root = _repo_root()
    contract = Path(os.environ.get("SALTPAN_CONTRACT_PATH") or (root / "configs/brine_policy.json"))
    seed = Path(os.environ.get("SALTPAN_SEED_PATH") or (root / "configs/brine_seed.json"))
    db = Path(os.environ.get("SALTPAN_DB_PATH") or (Path(tempfile.gettempdir()) / "saltpan_cli.sqlite"))
    rollout = Path(os.environ.get("SALTPAN_ROLLOUT_POLICY_PATH") or (root / "configs/rollout_policy.json"))
    return db, contract, seed, rollout


def _read_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def execute_rollout(
    db_path: Path,
    contract_path: Path,
    seed_path: Path,
    proposal_file: Path,
    stream_file: Path | None = None,
    rollout_policy_path: Path | None = None,
) -> dict[str, Any]:
    payload = _read_json(proposal_file)
    pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)

    measure_probe = None
    if stream_file is not None:
        stream = _read_json(stream_file)
        measure_probe = lambda: pipe.measure_switch_frame(  # noqa: E731
            historical_records=stream["historical_records"],
            live_stream=stream["live_stream"],
            cutoff_ts=int(stream["cutoff_ts"]),
        )

    proposal = RolloutProposal(
        proposal_id=str(payload.get("proposal_id") or "cli-rollout"),
        target_schema=str(payload.get("target_schema") or payload["updates"].get("active_schema")),
        updates=dict(payload["updates"]),
        expected_version=int(payload["expected_version"]),
        requires_past_reconciliation=bool(payload.get("requires_past_reconciliation", True)),
        cadence_consent=bool(payload.get("cadence_consent", False)),
        budget=ResourceBudget(**{k: v for k, v in (payload.get("budget") or {}).items()}),
    )
    return pipe.try_rollout(proposal, measure_probe=measure_probe)


def execute_demo(db_path: Path, contract_path: Path, seed_path: Path) -> dict[str, Any]:
    root = _repo_root()
    stream = _read_json(root / "sample_data/solar_pan_stream.json")
    pipe = SaltpanFeaturePipeline(db_location=db_path, contract_path=contract_path, seed_path=seed_path)

    first = pipe.build_brine_features(
        batch_id="batch-solar-01",
        historical_records=stream["historical_records"],
        live_stream=stream["live_stream"],
        cutoff_ts=int(stream["cutoff_ts"]),
    )
    upgraded = pipe.upgrade_brine_contract(
        updates={
            "baume_bin_edges": [0.0, 10.0, 16.0, 22.0, 26.0, 32.0],
            "calibration_temperature": 1.35,
        },
        expected_version=first["contract_version"],
    )
    second = pipe.build_brine_features(
        batch_id="batch-solar-01",
        historical_records=stream["historical_records"],
        live_stream=stream["live_stream"],
        cutoff_ts=int(stream["cutoff_ts"]),
    )
    return {
        "mode": "demo",
        "initial_contract_version": first["contract_version"],
        "initial_config_hash": first["config_hash"],
        "initial_outage_count": first["outage_count"],
        "upgrade": {
            "new_version": upgraded["new_version"],
            "new_config_hash": upgraded["new_config_hash"],
            "invalidated_stages": upgraded["invalidated_stages"],
        },
        "post_upgrade_bridge_cache": second["bridge_cache_status"],
        "post_upgrade_fallback_cache": second["fallback_cache_status"],
        "bins_after": [r["baume_bin_id"] for r in second["resolved_readings"]],
    }


def execute_degraded(contract_path: Path, seed_path: Path) -> dict[str, Any]:
    root = _repo_root()
    degraded_stream = _read_json(root / "sample_data/degraded_outage_leak_stream.json")
    probe_data = _read_json(root / "sample_data/probe_eval_slices.json")

    mutated = copy.deepcopy(degraded_stream["historical_records"])
    mutated[0]["future_harvest_yield_kg"] = -555.0
    mutated[3]["raw_baume"] = 99.0

    with tempfile.TemporaryDirectory() as tmpdir:
        blocker = Path(tmpdir) / "readonly_blocker"
        blocker.write_text("file-blocker", encoding="utf-8")
        pipe = SaltpanFeaturePipeline(
            db_location=blocker / "nested.sqlite",
            contract_path=contract_path,
            seed_path=seed_path,
        )
        feat = pipe.build_brine_features(
            batch_id="batch-degraded-01",
            historical_records=degraded_stream["historical_records"],
            live_stream=degraded_stream["live_stream"],
            cutoff_ts=int(degraded_stream["cutoff_ts"]),
        )
        probe = pipe.probe_leakage_and_outage(
            base_records=degraded_stream["historical_records"],
            mutated_records=mutated,
            cutoff_ts=int(degraded_stream["cutoff_ts"]),
            probe_cases=probe_data["empty_outage_slice"],
        )
        return {
            "mode": "degraded",
            "is_degraded": feat["is_degraded"],
            "fallback_notice": feat["fallback_notice"],
            "leaks_blocked_count": feat["leaks_blocked_count"],
            "ood_rejected_count": feat["ood_rejected_count"],
            "outage_count": feat["outage_count"],
            "zero_leakage_verified": probe["leakage_probe"]["zero_leakage_verified"],
            "empty_outage_status": probe["outage_probe"]["status_code"],
        }


def build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="saltpan_brine_feats", description="Saltpan brine feature compatibility CLI")
    parser.add_argument("--db-path", type=Path, default=None)
    parser.add_argument("--contract-path", type=Path, default=None)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run feature assembly + contract upgrade invalidation demo")
    sub.add_parser("degraded", help="Run leakage isolation, OOD rejection, empty bucket, and unwritable DB demo")

    feat_cmd = sub.add_parser("featurize", help="Assemble brine features from a stream JSON file")
    feat_cmd.add_argument("--input", type=Path, required=True)
    feat_cmd.add_argument("--batch-id", default="cli-batch")

    up_cmd = sub.add_parser("contract-upgrade", help="Upgrade brine contract with optimistic version lock")
    up_cmd.add_argument("--expected-version", type=int, required=True)
    up_cmd.add_argument("--updates", type=Path, required=True)

    probe_cmd = sub.add_parser("probe", help="Run outage calibration & empty bucket probe")
    probe_cmd.add_argument("--input", type=Path, required=True)

    rollout_cmd = sub.add_parser("rollout", help="Adjudicate contract rollout cadence and budget line")
    rollout_cmd.add_argument("--proposal", type=Path, required=True)
    rollout_cmd.add_argument("--stream", type=Path, default=None)

    rollback_cmd = sub.add_parser("rollback", help="Roll an applied rollout back to its previous contract")
    rollback_cmd.add_argument("--journal-id", required=True)
    rollback_cmd.add_argument("--reason", default="manual")

    journal_cmd = sub.add_parser("journal", help="Inspect the reviewable rollout adjudication journal")
    journal_cmd.add_argument("--limit", type=int, default=50)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_cli_parser()
    args = parser.parse_args(argv)
    default_db, default_contract, seed_path, rollout_policy_path = _default_files()
    db_path = args.db_path or default_db
    contract_path = args.contract_path or default_contract

    try:
        if args.command == "demo":
            with tempfile.TemporaryDirectory() as tmpdir:
                out = execute_demo(args.db_path or (Path(tmpdir) / "demo.sqlite"), contract_path, seed_path)
        elif args.command == "degraded":
            out = execute_degraded(contract_path, seed_path)
        elif args.command == "featurize":
            payload = _read_json(args.input)
            pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)
            out = pipe.build_brine_features(
                batch_id=args.batch_id,
                historical_records=payload["historical_records"],
                live_stream=payload["live_stream"],
                cutoff_ts=int(payload["cutoff_ts"]),
            )
        elif args.command == "contract-upgrade":
            updates = _read_json(args.updates)
            pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)
            out = pipe.upgrade_brine_contract(updates=updates, expected_version=args.expected_version)
        elif args.command == "probe":
            payload = _read_json(args.input)
            pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)
            out = pipe.probe_leakage_and_outage(probe_cases=payload.get("probe_cases"))
        elif args.command == "rollout":
            out = execute_rollout(
                db_path, contract_path, seed_path, args.proposal, args.stream, rollout_policy_path
            )
        elif args.command == "rollback":
            pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)
            out = pipe.rollback_rollout(args.journal_id, reason=args.reason)
        elif args.command == "journal":
            pipe = SaltpanFeaturePipeline(db_path, contract_path, seed_path, rollout_policy_path)
            out = pipe.inspect_rollout_journal(limit=args.limit)
        else:
            parser.error(f"Unknown command {args.command}")
            return 2
    except (SaltpanStoreError, ContractValidationError, BrineStreamGuardError, CyclicTransformDagError, ValueError) as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc)}, ensure_ascii=False, indent=2))
        return 1

    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
