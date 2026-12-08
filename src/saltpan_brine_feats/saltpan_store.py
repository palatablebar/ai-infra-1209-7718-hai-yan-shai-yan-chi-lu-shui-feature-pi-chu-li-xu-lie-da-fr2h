"""SQLite WAL contract registry, stage invalidation tracker, and feature audit persistence."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class SaltpanStoreError(RuntimeError):
    """Domain storage error carrying diagnostic error code."""

    def __init__(self, reason_code: str, detail: str) -> None:
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail


class ContractVersionConflict(SaltpanStoreError):
    """Raised when optimistic locking detects a stale contract_version."""

    def __init__(self, supplied_version: int, active_version: int) -> None:
        super().__init__(
            "STALE_CONTRACT_VERSION",
            f"Contract upgrade expected version {supplied_version}, active version is {active_version}.",
        )
        self.supplied_version = supplied_version
        self.active_version = active_version


class StaleContractFingerprint(SaltpanStoreError):
    """Raised when downstream feature audit attempts to persist under an outdated config_hash."""

    def __init__(self, supplied_hash: str, active_hash: str) -> None:
        super().__init__(
            "STALE_CONFIG_HASH",
            f"Feature audit fingerprint {supplied_hash!r} differs from active {active_hash!r}.",
        )
        self.supplied_hash = supplied_hash
        self.active_hash = active_hash


@dataclass(frozen=True)
class StoredBrineContract:
    contract_version: int
    config_hash: str
    contract_body: dict[str, Any]
    activated_at: str


def fingerprint_contract(contract_body: dict[str, Any]) -> str:
    """Hash canonical contract body (excluding contract_version) into a 16-hex fingerprint."""
    stripped = {k: v for k, v in contract_body.items() if k != "contract_version"}
    raw = json.dumps(stripped, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def write_json_atomic(destination: Path, payload: dict[str, Any]) -> Path:
    """Safely persist JSON snapshot via temp file + fsync + replace."""
    dest = Path(destination)
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
        return dest
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


class SaltpanStore:
    """SQLite WAL ledger for brine feature contracts, cache invalidations, and audit rows."""

    PROPAGATED_STAGES = ("baume_schema_bridge", "hydrometer_fallback", "saltpan_feat_audit")

    def __init__(self, db_location: str | Path, seed_contract_file: str | Path | None = None) -> None:
        self.db_location = Path(db_location)
        self.seed_contract_file = Path(seed_contract_file) if seed_contract_file else None
        self.is_degraded = False
        self.fallback_notice: str | None = None
        self._mem_db: sqlite3.Connection | None = None
        self._bootstrap()

    def _default_contract(self) -> dict[str, Any]:
        if self.seed_contract_file and self.seed_contract_file.is_file():
            with self.seed_contract_file.open("r", encoding="utf-8") as fh:
                return json.load(fh)
        return {
            "contract_version": 1,
            "active_schema": "baume_v2",
            "baume_bin_edges": [0.0, 12.0, 18.5, 24.0, 26.5, 32.0],
            "ood_mahalanobis_threshold": 4.2,
            "calibration_temperature": 1.15,
            "lag_decay_alpha": 0.72,
            "welford_eps": 1e-8,
            "transform_dag": {
                "baume_compensated": ["raw_baume", "brine_temp_c"],
                "salinity_g_per_l": ["baume_compensated"],
                "evap_drive_index": ["salinity_g_per_l", "wind_mps", "solar_wm2"],
                "baume_bin_id": ["baume_compensated"],
            },
        }

    def _open_conn(self) -> sqlite3.Connection:
        if self._mem_db is not None:
            return self._mem_db
        conn = sqlite3.connect(str(self.db_location), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _bootstrap(self) -> None:
        try:
            self.db_location.parent.mkdir(parents=True, exist_ok=True)
            conn = self._open_conn()
            try:
                self._create_tables(conn)
            finally:
                if conn is not self._mem_db:
                    conn.close()
        except (OSError, sqlite3.Error) as exc:
            self.is_degraded = True
            self.fallback_notice = f"STORE_UNWRITABLE_FALLBACK: {exc}"
            self._mem_db = sqlite3.connect(":memory:", isolation_level=None)
            self._mem_db.row_factory = sqlite3.Row
            self._create_tables(self._mem_db)

    def _create_tables(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS brine_contracts (
                slot_id INTEGER PRIMARY KEY CHECK (slot_id = 1),
                contract_version INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                contract_json TEXT NOT NULL,
                activated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS contract_revisions (
                contract_version INTEGER PRIMARY KEY,
                config_hash TEXT NOT NULL,
                contract_json TEXT NOT NULL,
                activated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS feat_cache_states (
                stage_key TEXT PRIMARY KEY,
                config_hash TEXT NOT NULL,
                contract_version INTEGER NOT NULL,
                validity_state TEXT NOT NULL,
                state_json TEXT NOT NULL,
                touched_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS brine_audit_entries (
                audit_id TEXT PRIMARY KEY,
                batch_id TEXT NOT NULL,
                contract_version INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                audit_status TEXT NOT NULL,
                summary_json TEXT NOT NULL,
                recorded_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS brine_rollout_journal (
                journal_id TEXT PRIMARY KEY,
                proposal_id TEXT NOT NULL,
                proposal_signature TEXT NOT NULL,
                decision TEXT NOT NULL,
                status_code TEXT NOT NULL,
                reason TEXT NOT NULL,
                expected_version INTEGER NOT NULL,
                previous_version INTEGER NOT NULL,
                resulting_version INTEGER NOT NULL,
                from_schema TEXT NOT NULL,
                to_schema TEXT NOT NULL,
                previous_config_hash TEXT NOT NULL,
                new_config_hash TEXT NOT NULL,
                invalidated_stages TEXT NOT NULL,
                tail_latency_ms REAL,
                peak_memory_delta_mb REAL,
                recorded_at TEXT NOT NULL
            )
            """
        )
        existing = conn.execute("SELECT contract_version FROM brine_contracts WHERE slot_id = 1").fetchone()
        if existing is None:
            seed = self._default_contract()
            ver = int(seed.get("contract_version", 1))
            fp = fingerprint_contract(seed)
            now = datetime.now(timezone.utc).isoformat()
            raw = json.dumps(seed, sort_keys=True, ensure_ascii=False)
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO brine_contracts (slot_id, contract_version, config_hash, contract_json, activated_at) VALUES (1, ?, ?, ?, ?)",
                    (ver, fp, raw, now),
                )
                conn.execute(
                    "INSERT INTO contract_revisions (contract_version, config_hash, contract_json, activated_at) VALUES (?, ?, ?, ?)",
                    (ver, fp, raw, now),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

    def fetch_active_contract(self) -> StoredBrineContract:
        conn = self._open_conn()
        try:
            row = conn.execute(
                "SELECT contract_version, config_hash, contract_json, activated_at FROM brine_contracts WHERE slot_id = 1"
            ).fetchone()
            assert row is not None
            return StoredBrineContract(
                contract_version=int(row["contract_version"]),
                config_hash=str(row["config_hash"]),
                contract_body=json.loads(str(row["contract_json"])),
                activated_at=str(row["activated_at"]),
            )
        finally:
            if conn is not self._mem_db:
                conn.close()

    def fetch_contract_revision(self, contract_version: int) -> StoredBrineContract | None:
        """Load an immutable historical contract body by version for exact rollback."""
        conn = self._open_conn()
        try:
            row = conn.execute(
                "SELECT contract_version, config_hash, contract_json, activated_at FROM contract_revisions WHERE contract_version = ?",
                (contract_version,),
            ).fetchone()
            if row is None:
                return None
            return StoredBrineContract(
                contract_version=int(row["contract_version"]),
                config_hash=str(row["config_hash"]),
                contract_body=json.loads(str(row["contract_json"])),
                activated_at=str(row["activated_at"]),
            )
        finally:
            if conn is not self._mem_db:
                conn.close()

    def upgrade_contract(self, updated_body: dict[str, Any], expected_version: int) -> StoredBrineContract:
        """Optimistically upgrade active brine contract and invalidate downstream feature caches."""
        conn = self._open_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT contract_version FROM brine_contracts WHERE slot_id = 1").fetchone()
            assert row is not None
            cur_ver = int(row["contract_version"])
            if expected_version != cur_ver:
                conn.execute("ROLLBACK")
                raise ContractVersionConflict(expected_version, cur_ver)

            next_ver = cur_ver + 1
            body = dict(updated_body)
            body["contract_version"] = next_ver
            new_hash = fingerprint_contract(body)
            now = datetime.now(timezone.utc).isoformat()
            raw = json.dumps(body, sort_keys=True, ensure_ascii=False)

            conn.execute(
                "UPDATE brine_contracts SET contract_version = ?, config_hash = ?, contract_json = ?, activated_at = ? WHERE slot_id = 1",
                (next_ver, new_hash, raw, now),
            )
            conn.execute(
                "INSERT INTO contract_revisions (contract_version, config_hash, contract_json, activated_at) VALUES (?, ?, ?, ?)",
                (next_ver, new_hash, raw, now),
            )
            conn.execute(
                """
                UPDATE feat_cache_states
                SET validity_state = 'EXPIRED_BY_CONTRACT', touched_at = ?
                WHERE stage_key IN ('baume_schema_bridge', 'hydrometer_fallback', 'saltpan_feat_audit')
                  AND config_hash != ?
                """,
                (now, new_hash),
            )
            conn.execute("COMMIT")
            return StoredBrineContract(
                contract_version=next_ver,
                config_hash=new_hash,
                contract_body=body,
                activated_at=now,
            )
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            if conn is not self._mem_db:
                conn.close()

    def save_stage_state(self, stage_key: str, config_hash: str, contract_version: int, state: dict[str, Any]) -> None:
        conn = self._open_conn()
        try:
            now = datetime.now(timezone.utc).isoformat()
            raw = json.dumps(state, sort_keys=True, ensure_ascii=False)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO feat_cache_states (stage_key, config_hash, contract_version, validity_state, state_json, touched_at)
                VALUES (?, ?, ?, 'ACTIVE', ?, ?)
                ON CONFLICT(stage_key) DO UPDATE SET
                    config_hash = excluded.config_hash,
                    contract_version = excluded.contract_version,
                    validity_state = 'ACTIVE',
                    state_json = excluded.state_json,
                    touched_at = excluded.touched_at
                """,
                (stage_key, config_hash, contract_version, raw, now),
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            if conn is not self._mem_db:
                conn.close()

    def load_stage_state(self, stage_key: str) -> dict[str, Any] | None:
        conn = self._open_conn()
        try:
            row = conn.execute(
                "SELECT stage_key, config_hash, contract_version, validity_state, state_json, touched_at FROM feat_cache_states WHERE stage_key = ?",
                (stage_key,),
            ).fetchone()
            if row is None:
                return None
            return {
                "stage_key": str(row["stage_key"]),
                "config_hash": str(row["config_hash"]),
                "contract_version": int(row["contract_version"]),
                "validity_state": str(row["validity_state"]),
                "state": json.loads(str(row["state_json"])),
                "touched_at": str(row["touched_at"]),
            }
        finally:
            if conn is not self._mem_db:
                conn.close()

    def append_audit_entry(
        self,
        audit_id: str,
        batch_id: str,
        expected_config_hash: str,
        audit_status: str,
        summary: dict[str, Any],
    ) -> dict[str, Any]:
        conn = self._open_conn()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT contract_version, config_hash FROM brine_contracts WHERE slot_id = 1").fetchone()
            assert row is not None
            active_ver = int(row["contract_version"])
            active_hash = str(row["config_hash"])
            if expected_config_hash != active_hash:
                conn.execute("ROLLBACK")
                raise StaleContractFingerprint(expected_config_hash, active_hash)
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(
                """
                INSERT OR REPLACE INTO brine_audit_entries
                (audit_id, batch_id, contract_version, config_hash, audit_status, summary_json, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (audit_id, batch_id, active_ver, active_hash, audit_status, json.dumps(summary, ensure_ascii=False), now),
            )
            conn.execute("COMMIT")
            return {
                "audit_id": audit_id,
                "batch_id": batch_id,
                "contract_version": active_ver,
                "config_hash": active_hash,
                "audit_status": audit_status,
                "recorded_at": now,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            if conn is not self._mem_db:
                conn.close()

    def query_audit_entries(self, limit: int = 30) -> list[dict[str, Any]]:
        conn = self._open_conn()
        try:
            rows = conn.execute(
                """
                SELECT audit_id, batch_id, contract_version, config_hash, audit_status, summary_json, recorded_at
                FROM brine_audit_entries ORDER BY recorded_at DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [
                {
                    "audit_id": str(r["audit_id"]),
                    "batch_id": str(r["batch_id"]),
                    "contract_version": int(r["contract_version"]),
                    "config_hash": str(r["config_hash"]),
                    "audit_status": str(r["audit_status"]),
                    "summary": json.loads(str(r["summary_json"])),
                    "recorded_at": str(r["recorded_at"]),
                }
                for r in rows
            ]
        finally:
            if conn is not self._mem_db:
                conn.close()

    def append_rollout_journal(
        self,
        *,
        journal_id: str,
        proposal_id: str,
        proposal_signature: str,
        decision: str,
        status_code: str,
        reason: str,
        expected_version: int,
        previous_version: int,
        resulting_version: int,
        from_schema: str,
        to_schema: str,
        previous_config_hash: str,
        new_config_hash: str,
        invalidated_stages: tuple[str, ...],
        tail_latency_ms: float | None,
        peak_memory_delta_mb: float | None,
    ) -> dict[str, Any]:
        """Append an immutable rollout adjudication row for later review."""
        conn = self._open_conn()
        try:
            now = datetime.now(timezone.utc).isoformat()
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO brine_rollout_journal
                (journal_id, proposal_id, proposal_signature, decision, status_code, reason,
                 expected_version, previous_version, resulting_version, from_schema, to_schema,
                 previous_config_hash, new_config_hash, invalidated_stages, tail_latency_ms,
                 peak_memory_delta_mb, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    journal_id,
                    proposal_id,
                    proposal_signature,
                    decision,
                    status_code,
                    reason,
                    expected_version,
                    previous_version,
                    resulting_version,
                    from_schema,
                    to_schema,
                    previous_config_hash,
                    new_config_hash,
                    ",".join(invalidated_stages),
                    tail_latency_ms,
                    peak_memory_delta_mb,
                    now,
                ),
            )
            conn.execute("COMMIT")
            return {
                "journal_id": journal_id,
                "proposal_id": proposal_id,
                "proposal_signature": proposal_signature,
                "decision": decision,
                "status_code": status_code,
                "reason": reason,
                "expected_version": expected_version,
                "previous_version": previous_version,
                "resulting_version": resulting_version,
                "from_schema": from_schema,
                "to_schema": to_schema,
                "previous_config_hash": previous_config_hash,
                "new_config_hash": new_config_hash,
                "invalidated_stages": list(invalidated_stages),
                "tail_latency_ms": tail_latency_ms,
                "peak_memory_delta_mb": peak_memory_delta_mb,
                "recorded_at": now,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            if conn is not self._mem_db:
                conn.close()

    def query_rollout_journal(self, limit: int = 50) -> list[dict[str, Any]]:
        conn = self._open_conn()
        try:
            rows = conn.execute(
                """
                SELECT journal_id, proposal_id, proposal_signature, decision, status_code, reason,
                       expected_version, previous_version, resulting_version, from_schema, to_schema,
                       previous_config_hash, new_config_hash, invalidated_stages,
                       tail_latency_ms, peak_memory_delta_mb, recorded_at
                FROM brine_rollout_journal ORDER BY recorded_at DESC, rowid DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                stages = str(r["invalidated_stages"])
                out.append(
                    {
                        "journal_id": str(r["journal_id"]),
                        "proposal_id": str(r["proposal_id"]),
                        "proposal_signature": str(r["proposal_signature"]),
                        "decision": str(r["decision"]),
                        "status_code": str(r["status_code"]),
                        "reason": str(r["reason"]),
                        "expected_version": int(r["expected_version"]),
                        "previous_version": int(r["previous_version"]),
                        "resulting_version": int(r["resulting_version"]),
                        "from_schema": str(r["from_schema"]),
                        "to_schema": str(r["to_schema"]),
                        "previous_config_hash": str(r["previous_config_hash"]),
                        "new_config_hash": str(r["new_config_hash"]),
                        "invalidated_stages": [s for s in stages.split(",") if s],
                        "tail_latency_ms": None if r["tail_latency_ms"] is None else float(r["tail_latency_ms"]),
                        "peak_memory_delta_mb": (
                            None if r["peak_memory_delta_mb"] is None else float(r["peak_memory_delta_mb"])
                        ),
                        "recorded_at": str(r["recorded_at"]),
                    }
                )
            return out
        finally:
            if conn is not self._mem_db:
                conn.close()

    def export_contract_snapshot(self, output_path: str | Path) -> Path:
        active = self.fetch_active_contract()
        stages = {k: self.load_stage_state(k) for k in self.PROPAGATED_STAGES}
        audits = self.query_audit_entries(limit=50)
        return write_json_atomic(
            Path(output_path),
            {
                "is_degraded": self.is_degraded,
                "fallback_notice": self.fallback_notice,
                "active_contract": {
                    "contract_version": active.contract_version,
                    "config_hash": active.config_hash,
                    "contract_body": active.contract_body,
                    "activated_at": active.activated_at,
                },
                "stage_cache_states": stages,
                "audit_entries": audits,
            },
        )
