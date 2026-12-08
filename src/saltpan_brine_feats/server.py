"""ThreadingHTTPServer and dispatch() pure-function router for saltpan_brine_feats."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from saltpan_brine_feats.baume_schema_bridge.service import CyclicTransformDagError
from saltpan_brine_feats.brine_contract_vault.service import ContractValidationError
from saltpan_brine_feats.brine_stream_guard.service import BrineStreamGuardError
from saltpan_brine_feats.pipeline import SaltpanFeaturePipeline
from saltpan_brine_feats.rollout_governor.contracts import ResourceBudget, RolloutProposal
from saltpan_brine_feats.saltpan_store import (
    ContractVersionConflict,
    SaltpanStoreError,
    StaleContractFingerprint,
)


_API_ROUTES = (
    {"method": "GET", "path": "/healthz", "summary": "Health and active contract fingerprint"},
    {"method": "GET", "path": "/routes", "summary": "API route directory"},
    {"method": "POST", "path": "/api/features/assemble", "summary": "Assemble time-safe and fallback-resolved brine features"},
    {"method": "POST", "path": "/api/contracts/upgrade", "summary": "Upgrade brine schema contract with optimistic lock"},
    {"method": "GET", "path": "/api/audit/logs", "summary": "Query feature provenance ledger and expired cache states"},
    {"method": "POST", "path": "/api/probe/leak", "summary": "Run temporal leakage counterfactual and outage ECE probe"},
    {"method": "POST", "path": "/api/rollout/adjudicate", "summary": "Adjudicate contract rollout cadence, budget line, and reviewable journal"},
    {"method": "POST", "path": "/api/rollout/rollback", "summary": "Roll an applied rollout back to its recorded previous contract"},
    {"method": "GET", "path": "/api/rollout/journal", "summary": "Inspect the reviewable rollout adjudication journal"},
)


def _resource_budget_from(body: dict[str, Any]) -> ResourceBudget:
    raw = body.get("budget") or {}
    defaults = ResourceBudget()
    return ResourceBudget(
        max_tail_latency_ms=float(raw.get("max_tail_latency_ms", defaults.max_tail_latency_ms)),
        max_peak_memory_mb=float(raw.get("max_peak_memory_mb", defaults.max_peak_memory_mb)),
        require_measurement=bool(raw.get("require_measurement", defaults.require_measurement)),
    )


def _rollout_proposal_from(body: dict[str, Any]) -> RolloutProposal:
    updates = body.get("updates") or {}
    target = str(body.get("target_schema") or updates.get("active_schema") or "")
    if not target:
        raise ValueError("Rollout proposal must include target_schema or updates.active_schema.")
    return RolloutProposal(
        proposal_id=str(body.get("proposal_id") or "api-rollout"),
        target_schema=target,
        updates=dict(updates),
        expected_version=int(body["expected_version"]),
        requires_past_reconciliation=bool(body.get("requires_past_reconciliation", True)),
        cadence_consent=bool(body.get("cadence_consent", False)),
        budget=_resource_budget_from(body),
    )


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    *,
    db_location: str | Path | None = None,
    contract_path: str | Path | None = None,
    seed_path: str | Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure-function router enabling port-free unit testing and HTTP serving."""
    root = _repo_root()
    resolved_contract = Path(contract_path or os.environ.get("SALTPAN_CONTRACT_PATH") or (root / "configs/brine_policy.json"))
    resolved_seed = Path(seed_path or os.environ.get("SALTPAN_SEED_PATH") or (root / "configs/brine_seed.json"))
    resolved_rollout = Path(
        os.environ.get("SALTPAN_ROLLOUT_POLICY_PATH") or (root / "configs/rollout_policy.json")
    )
    resolved_db = Path(
        db_location or os.environ.get("SALTPAN_DB_PATH") or (Path(tempfile.gettempdir()) / "saltpan_http.sqlite")
    )

    parsed = urlparse(path)
    clean_path = parsed.path.rstrip("/") or "/"
    params = parse_qs(parsed.query)
    verb = method.upper()
    body = payload if isinstance(payload, dict) else {}

    try:
        if verb == "GET" and clean_path == "/healthz":
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            snap = pipe.vault.get_active_contract()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "saltpan_brine_feats",
                "contract_version": snap.contract_version,
                "config_hash": snap.config_hash,
                "is_degraded": pipe.store.is_degraded,
            }

        if verb == "GET" and clean_path == "/routes":
            return HTTPStatus.OK, {"routes": list(_API_ROUTES)}

        if verb == "POST" and clean_path == "/api/features/assemble":
            for req_key in ("historical_records", "live_stream", "cutoff_ts"):
                if req_key not in body:
                    return HTTPStatus.BAD_REQUEST, {
                        "error_code": "MISSING_ASSEMBLE_FIELD",
                        "message": f"Missing required field: {req_key}",
                    }
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            res = pipe.build_brine_features(
                batch_id=str(body.get("batch_id") or "api-batch"),
                historical_records=body["historical_records"],
                live_stream=body["live_stream"],
                cutoff_ts=int(body["cutoff_ts"]),
            )
            return HTTPStatus.OK, res

        if verb == "POST" and clean_path == "/api/contracts/upgrade":
            if "expected_version" not in body or "updates" not in body:
                return HTTPStatus.BAD_REQUEST, {
                    "error_code": "MISSING_UPGRADE_FIELD",
                    "message": "Body must include expected_version and updates.",
                }
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            res = pipe.upgrade_brine_contract(
                updates=body["updates"],
                expected_version=int(body["expected_version"]),
            )
            return HTTPStatus.OK, res

        if verb == "GET" and clean_path == "/api/audit/logs":
            limit = int((params.get("limit") or ["20"])[0])
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            return HTTPStatus.OK, pipe.inspect_audit_logs(limit=limit)

        if verb == "POST" and clean_path == "/api/probe/leak":
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            res = pipe.probe_leakage_and_outage(
                base_records=body.get("base_records"),
                mutated_records=body.get("mutated_records"),
                cutoff_ts=int(body["cutoff_ts"]) if "cutoff_ts" in body else None,
                probe_cases=body.get("probe_cases"),
            )
            return HTTPStatus.OK, res

        if verb == "POST" and clean_path == "/api/rollout/adjudicate":
            if "expected_version" not in body:
                return HTTPStatus.BAD_REQUEST, {
                    "error_code": "MISSING_ROLLOUT_FIELD",
                    "message": "Body must include expected_version.",
                }
            try:
                proposal = _rollout_proposal_from(body)
            except (KeyError, TypeError, ValueError) as exc:
                return HTTPStatus.BAD_REQUEST, {"error_code": "MISSING_ROLLOUT_FIELD", "message": str(exc)}
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            measure_probe = None
            if all(k in body for k in ("historical_records", "live_stream", "cutoff_ts")):
                measure_probe = lambda: pipe.measure_switch_frame(  # noqa: E731
                    historical_records=body["historical_records"],
                    live_stream=body["live_stream"],
                    cutoff_ts=int(body["cutoff_ts"]),
                    stage_source_policy=body.get("stage_source_policy"),
                )
            res = pipe.try_rollout(proposal, measure_probe=measure_probe)
            return HTTPStatus.OK, res

        if verb == "POST" and clean_path == "/api/rollout/rollback":
            journal_id = body.get("journal_id")
            if not journal_id:
                return HTTPStatus.BAD_REQUEST, {
                    "error_code": "MISSING_ROLLBACK_FIELD",
                    "message": "Body must include journal_id.",
                }
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            res = pipe.rollback_rollout(str(journal_id), reason=str(body.get("reason") or "manual"))
            return HTTPStatus.OK, res

        if verb == "GET" and clean_path == "/api/rollout/journal":
            limit = int((params.get("limit") or ["50"])[0])
            pipe = SaltpanFeaturePipeline(resolved_db, resolved_contract, resolved_seed, resolved_rollout)
            return HTTPStatus.OK, pipe.inspect_rollout_journal(limit=limit)

        return HTTPStatus.NOT_FOUND, {
            "error_code": "ROUTE_NOT_FOUND",
            "message": f"Unknown route {verb} {clean_path}",
        }
    except (ContractVersionConflict, StaleContractFingerprint) as exc:
        return HTTPStatus.CONFLICT, {"error_code": exc.reason_code, "message": exc.detail}
    except (ContractValidationError, BrineStreamGuardError, CyclicTransformDagError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error_code": exc.reason_code, "message": str(exc)}
    except (SaltpanStoreError, ValueError, TypeError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error_code": "BAD_PAYLOAD", "message": str(exc)}


def create_handler(db_location: Path, contract_path: Path, seed_path: Path) -> type[BaseHTTPRequestHandler]:
    class SaltpanHandler(BaseHTTPRequestHandler):
        def _reply(self, code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            code, body = dispatch(
                "GET",
                self.path,
                db_location=db_location,
                contract_path=contract_path,
                seed_path=seed_path,
            )
            self._reply(code, body)

        def do_POST(self) -> None:
            size = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(size) if size > 0 else b"{}"
            try:
                body_obj = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._reply(HTTPStatus.BAD_REQUEST, {"error_code": "INVALID_JSON", "message": str(exc)})
                return
            code, body = dispatch(
                "POST",
                self.path,
                body_obj,
                db_location=db_location,
                contract_path=contract_path,
                seed_path=seed_path,
            )
            self._reply(code, body)

        def log_message(self, format: str, *args: object) -> None:
            return

    return SaltpanHandler


def main() -> int:
    parser = argparse.ArgumentParser(description="Run saltpan_brine_feats HTTP server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("SALTPAN_PORT", "8000")))
    parser.add_argument("--db-path", type=Path, default=None)
    parser.add_argument("--contract-path", type=Path, default=None)
    args = parser.parse_args()

    root = _repo_root()
    contract_path = args.contract_path or Path(os.environ.get("SALTPAN_CONTRACT_PATH") or (root / "configs/brine_policy.json"))
    seed_path = Path(os.environ.get("SALTPAN_SEED_PATH") or (root / "configs/brine_seed.json"))
    db_path = args.db_path or Path(os.environ.get("SALTPAN_DB_PATH") or (Path(tempfile.gettempdir()) / "saltpan_brine_feats.sqlite"))

    srv = ThreadingHTTPServer((args.host, args.port), create_handler(db_path, contract_path, seed_path))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
