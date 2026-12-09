"""SQLite WAL persistence for same-voyage tide revision state and evidence events.

The in-memory guard is the default for unit tests; when a ``db_path`` is supplied the guard
loads prior voyage states and the hash-chained event ledger on construction and persists
every mutation, so sequential CLI invocations / restarted workers still enforce the
anti-overwrite CAS for the same voyage. An unwritable target transparently falls back to a
per-target SQLite file under the system temp directory (same resilience pattern as
``contract_wal_db``).
"""

from __future__ import annotations

import hashlib
import sqlite3
import tempfile
import threading
from pathlib import Path
from typing import Any

from .contracts import VoyageRevisionEvent, VoyageState


class VoyageRevisionStore:
    """Thread-safe SQLite backend for voyage revision states and chained events."""

    def __init__(self, db_path: str | Path) -> None:
        self.requested_path = Path(db_path)
        self._lock = threading.RLock()
        self.degraded_storage = False
        self.fallback_reason: str | None = None
        self.active_path = self._resolve_writable_path(self.requested_path)
        self._init_schema()

    def _resolve_writable_path(self, target: Path) -> Path:
        try:
            parent = target.parent
            parent.mkdir(parents=True, exist_ok=True)
            if target.exists() and target.is_dir():
                raise IsADirectoryError(f"Voyage db path points to directory: {target}")
            conn = sqlite3.connect(str(target), timeout=5.0, isolation_level=None)
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("CREATE TABLE IF NOT EXISTS _probe_voy (k INTEGER PRIMARY KEY);")
                conn.execute("DROP TABLE IF EXISTS _probe_voy;")
            finally:
                conn.close()
            return target
        except (OSError, sqlite3.Error) as exc:
            self.degraded_storage = True
            self.fallback_reason = f"UNWRITABLE_VOYAGE_DB_FALLBACK: {type(exc).__name__}"
            digest = hashlib.sha256(str(target).encode("utf-8")).hexdigest()[:12]
            fallback_dir = Path(tempfile.gettempdir()) / "ferry_voyage_guard"
            fallback_dir.mkdir(parents=True, exist_ok=True)
            return fallback_dir / f"voyage_{digest}.sqlite"

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.active_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS voyage_state (
                        route_code TEXT NOT NULL,
                        voyage_id TEXT NOT NULL,
                        tide_revision INTEGER NOT NULL DEFAULT 0,
                        result_revision INTEGER NOT NULL DEFAULT 0,
                        latest_result_digest TEXT,
                        latest_batch_id TEXT,
                        latest_request_id TEXT,
                        latest_contract_version INTEGER,
                        latest_config_hash TEXT,
                        latest_correction_digest TEXT,
                        latest_correction_json TEXT,
                        correction_count INTEGER NOT NULL DEFAULT 0,
                        commit_count INTEGER NOT NULL DEFAULT 0,
                        rejected_count INTEGER NOT NULL DEFAULT 0,
                        updated_at_utc TEXT,
                        PRIMARY KEY (route_code, voyage_id)
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS voyage_events (
                        seq_no INTEGER PRIMARY KEY,
                        recorded_at_utc TEXT NOT NULL,
                        event_kind TEXT NOT NULL,
                        route_code TEXT NOT NULL,
                        voyage_id TEXT NOT NULL,
                        revision INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        detail TEXT NOT NULL,
                        payload_digest TEXT NOT NULL,
                        prev_hash TEXT NOT NULL,
                        event_hash TEXT NOT NULL
                    );
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def load_states(self) -> dict[tuple[str, str], VoyageState]:
        """Load all persisted voyage states."""
        import json

        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute("SELECT * FROM voyage_state").fetchall()
            finally:
                conn.close()
        states: dict[tuple[str, str], VoyageState] = {}
        for row in rows:
            correction = None
            if row["latest_correction_json"]:
                try:
                    correction = json.loads(row["latest_correction_json"])
                except json.JSONDecodeError:
                    correction = None
            state = VoyageState(
                route_code=str(row["route_code"]),
                voyage_id=str(row["voyage_id"]),
                tide_revision=int(row["tide_revision"]),
                result_revision=int(row["result_revision"]),
                latest_result_digest=row["latest_result_digest"],
                latest_batch_id=row["latest_batch_id"],
                latest_request_id=row["latest_request_id"],
                latest_contract_version=row["latest_contract_version"],
                latest_config_hash=row["latest_config_hash"],
                latest_correction_digest=row["latest_correction_digest"],
                latest_correction=correction,
                correction_count=int(row["correction_count"]),
                commit_count=int(row["commit_count"]),
                rejected_count=int(row["rejected_count"]),
                updated_at_utc=row["updated_at_utc"],
            )
            states[state.key()] = state
        return states

    def load_events(self) -> list[VoyageRevisionEvent]:
        """Load the hash-chained event ledger in sequence order."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute("SELECT * FROM voyage_events ORDER BY seq_no ASC").fetchall()
            finally:
                conn.close()
        return [
            VoyageRevisionEvent(
                seq_no=int(r["seq_no"]),
                recorded_at_utc=str(r["recorded_at_utc"]),
                event_kind=str(r["event_kind"]),
                route_code=str(r["route_code"]),
                voyage_id=str(r["voyage_id"]),
                revision=int(r["revision"]),
                status=str(r["status"]),
                detail=str(r["detail"]),
                payload_digest=str(r["payload_digest"]),
                prev_hash=str(r["prev_hash"]),
                event_hash=str(r["event_hash"]),
            )
            for r in rows
        ]

    def upsert_state(self, state: VoyageState) -> None:
        """Insert or replace one voyage state row."""
        import json

        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT INTO voyage_state (
                        route_code, voyage_id, tide_revision, result_revision,
                        latest_result_digest, latest_batch_id, latest_request_id,
                        latest_contract_version, latest_config_hash,
                        latest_correction_digest, latest_correction_json,
                        correction_count, commit_count, rejected_count, updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(route_code, voyage_id) DO UPDATE SET
                        tide_revision=excluded.tide_revision,
                        result_revision=excluded.result_revision,
                        latest_result_digest=excluded.latest_result_digest,
                        latest_batch_id=excluded.latest_batch_id,
                        latest_request_id=excluded.latest_request_id,
                        latest_contract_version=excluded.latest_contract_version,
                        latest_config_hash=excluded.latest_config_hash,
                        latest_correction_digest=excluded.latest_correction_digest,
                        latest_correction_json=excluded.latest_correction_json,
                        correction_count=excluded.correction_count,
                        commit_count=excluded.commit_count,
                        rejected_count=excluded.rejected_count,
                        updated_at_utc=excluded.updated_at_utc;
                    """,
                    (
                        state.route_code, state.voyage_id, state.tide_revision, state.result_revision,
                        state.latest_result_digest, state.latest_batch_id, state.latest_request_id,
                        state.latest_contract_version, state.latest_config_hash,
                        state.latest_correction_digest,
                        json.dumps(state.latest_correction, ensure_ascii=False, sort_keys=True)
                        if state.latest_correction is not None else None,
                        state.correction_count, state.commit_count, state.rejected_count, state.updated_at_utc,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def insert_event(self, event: VoyageRevisionEvent) -> None:
        """Append one chained event row (seq_no is the chain sequence)."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO voyage_events (
                        seq_no, recorded_at_utc, event_kind, route_code, voyage_id,
                        revision, status, detail, payload_digest, prev_hash, event_hash
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        event.seq_no, event.recorded_at_utc, event.event_kind, event.route_code,
                        event.voyage_id, event.revision, event.status, event.detail,
                        event.payload_digest, event.prev_hash, event.event_hash,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def diagnostics(self) -> dict[str, Any]:
        """Return storage health metadata."""
        return {
            "requested_path": str(self.requested_path),
            "active_path": str(self.active_path),
            "degraded_storage": self.degraded_storage,
            "fallback_reason": self.fallback_reason,
        }
