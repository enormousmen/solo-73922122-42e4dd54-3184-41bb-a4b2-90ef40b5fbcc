"""SQLite storage for the waybill scan maintenance app.

The store keeps one long-lived "keeper" connection open for the whole process.
Keeping that connection open prevents SQLite's "last connection closed"
checkpoint from silently truncating the WAL between HTTP requests, which makes
the WAL diagnostics on the maintenance page deterministic.  All writes and
checkpoint attempts are serialised through ``_write_lock``.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCAN_TYPES = ("揽收", "到件", "转运", "派送", "签收", "异常")

SCHEMA = """
CREATE TABLE IF NOT EXISTS scans (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    waybill_no  TEXT    NOT NULL,
    scan_type   TEXT    NOT NULL,
    location    TEXT    NOT NULL DEFAULT '',
    scanned_at  TEXT    NOT NULL,
    note        TEXT    NOT NULL DEFAULT '',
    revision    INTEGER NOT NULL DEFAULT 1,
    created_at  TEXT    NOT NULL,
    updated_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scans_waybill ON scans(waybill_no, id);
CREATE INDEX IF NOT EXISTS idx_scans_order ON scans(scanned_at, id);

CREATE TABLE IF NOT EXISTS scan_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    scan_id     INTEGER NOT NULL,
    action      TEXT    NOT NULL,
    before_json TEXT,
    after_json  TEXT    NOT NULL,
    created_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scan_audit_scan ON scan_audit(scan_id, id);

-- Single-row metadata.  ``data_version`` is bumped inside the same write
-- transaction as every committed insert/correction.  Because this service is
-- the only process that writes the database, two reports opened without a
-- commit in between observe the same data_version and therefore the same
-- database snapshot; they can share one read connection/transaction.
CREATE TABLE IF NOT EXISTS app_meta (
    key          TEXT PRIMARY KEY,
    value        INTEGER NOT NULL
);
INSERT OR IGNORE INTO app_meta (key, value) VALUES ('data_version', 0);
"""

SCAN_COLUMNS = (
    "id, waybill_no, scan_type, location, scanned_at, note, "
    "revision, created_at, updated_at"
)

# 23 built-in scan records across six waybills.  Times are UTC and already
# sorted, so the report order matches the insert order at first boot.
SEED_ROWS = [
    ("YD20261127001", "揽收", "上海虹桥分拨中心", "2026-11-27 00:45:00", "客户交件，外箱完好"),
    ("YD20261127001", "转运", "上海虹桥分拨中心", "2026-11-27 03:10:00", "发往南京"),
    ("YD20261127001", "到件", "南京鼓楼网点", "2026-11-27 08:25:00", "干线到达"),
    ("YD20261127001", "派送", "南京鼓楼网点", "2026-11-27 09:05:00", "派件员 王磊"),
    ("YD20261127001", "签收", "南京市鼓楼区", "2026-11-27 14:20:00", "本人签收"),
    ("YD20261127002", "揽收", "苏州工业园网点", "2026-11-27 01:30:00", "客户自送"),
    ("YD20261127002", "转运", "苏州分拨中心", "2026-11-27 05:50:00", "发往合肥"),
    ("YD20261127002", "到件", "合肥蜀山网点", "2026-11-27 12:15:00", "外包装轻微磨损"),
    ("YD20261127002", "派送", "合肥蜀山网点", "2026-11-27 16:40:00", "派件员 李婷"),
    ("YD20261128003", "揽收", "杭州萧山分拨中心", "2026-11-28 02:05:00", "电商批量交件"),
    ("YD20261128003", "转运", "杭州萧山分拨中心", "2026-11-28 04:30:00", "发往宁波"),
    ("YD20261128003", "到件", "宁波鄞州网点", "2026-11-28 07:55:00", "干线到达"),
    ("YD20261128003", "派送", "宁波鄞州网点", "2026-11-28 10:10:00", "派件员 陈凯"),
    ("YD20261128003", "签收", "宁波市鄞州区", "2026-11-28 13:35:00", "前台代收"),
    ("YD20261128003", "异常", "宁波鄞州网点", "2026-11-28 15:20:00", "收件人电话无法接通"),
    ("YD20261128004", "揽收", "无锡锡山网点", "2026-11-28 03:45:00", "客户交件"),
    ("YD20261128004", "转运", "无锡分拨中心", "2026-11-28 06:20:00", "发往上海"),
    ("YD20261128004", "到件", "上海浦东网点", "2026-11-28 11:05:00", "干线到达"),
    ("YD20261129005", "揽收", "广州白云分拨中心", "2026-11-29 01:15:00", "跨境包裹"),
    ("YD20261129005", "转运", "广州白云分拨中心", "2026-11-29 03:50:00", "发往深圳"),
    ("YD20261129005", "到件", "深圳福田网点", "2026-11-29 07:30:00", "干线到达"),
    ("YD20261129005", "派送", "深圳福田网点", "2026-11-29 09:10:00", "派件员 赵敏"),
    ("YD20261129006", "异常", "深圳福田网点", "2026-11-29 12:45:00", "收件地址不详，待核实"),
]


def utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def connect(path: str | os.PathLike[str], *, set_journal_mode: bool = False) -> sqlite3.Connection:
    """Open a configured autocommit connection.

    ``wal_autocheckpoint`` is disabled on every connection so that WAL growth
    and explicit checkpoint results are observable and reproducible.
    """

    conn = sqlite3.connect(
        os.fspath(path),
        timeout=5.0,
        isolation_level=None,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA wal_autocheckpoint = 0")
    if set_journal_mode:
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            conn.close()
            raise RuntimeError(f"无法启用 WAL 日志模式，SQLite 返回: {mode!r}")
    return conn


def wal_path(db_path: str | os.PathLike[str]) -> Path:
    return Path(f"{os.fspath(db_path)}-wal")


def file_size(path: str | os.PathLike[str]) -> int | None:
    try:
        return os.stat(path).st_size
    except FileNotFoundError:
        return None


def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


class Store:
    """Keeper connection plus the handful of write paths the UI needs."""

    def __init__(self, db_path: str | os.PathLike[str], *, seed: bool = True) -> None:
        self.db_path = os.fspath(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._write_lock = threading.RLock()
        self._closed = False
        self._keeper = connect(self.db_path, set_journal_mode=True)
        self._keeper.executescript(SCHEMA)
        seeded = 0
        if seed:
            seeded = self._seed_if_empty()
        # Start with an empty WAL; no report exists yet at boot.
        with self._write_lock:
            self._keeper.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.last_checkpoint: dict[str, Any] | None = None
        self.seeded_rows = seeded

    # ------------------------------------------------------------------ setup

    def _seed_if_empty(self) -> int:
        with self._write_lock:
            count = self._keeper.execute("SELECT COUNT(*) FROM scans").fetchone()[0]
            if count:
                return 0
            self._keeper.execute("BEGIN IMMEDIATE")
            try:
                for offset, (waybill, scan_type, location, scanned_at, note) in enumerate(SEED_ROWS):
                    revision = 2 if offset == 7 else 1  # one seeded correction for the UI badge
                    updated_at = "2026-11-27 13:00:00" if revision == 2 else scanned_at
                    self._keeper.execute(
                        """
                        INSERT INTO scans
                            (waybill_no, scan_type, location, scanned_at, note,
                             revision, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (waybill, scan_type, location, scanned_at, note,
                         revision, scanned_at, updated_at),
                    )
                self._keeper.execute("COMMIT")
            except Exception:
                self._keeper.execute("ROLLBACK")
                raise
            return len(SEED_ROWS)

    # --------------------------------------------------------------- queries

    def ping(self) -> bool:
        with self._write_lock:
            self._keeper.execute("SELECT 1").fetchone()
        return True

    def data_version(self) -> int:
        """Return the current committed data version.

        Called from a report's own read connection (inside its long read
        transaction) as well as from the keeper, so it deliberately does not
        take ``_write_lock``: WAL readers never block the single writer, and
        the write lock must not be held while a report pages through a table.
        """

        row = self._keeper.execute(
            "SELECT value FROM app_meta WHERE key = 'data_version'"
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def journal_mode(self) -> str:
        with self._write_lock:
            return str(self._keeper.execute("PRAGMA journal_mode").fetchone()[0]).lower()

    def current_wal_size(self) -> int | None:
        return file_size(wal_path(self.db_path))

    def database_size(self) -> int | None:
        return file_size(self.db_path)

    def scan_count(self) -> int:
        with self._write_lock:
            return int(self._keeper.execute("SELECT COUNT(*) FROM scans").fetchone()[0])

    def stats(self) -> dict[str, Any]:
        with self._write_lock:
            row = self._keeper.execute(
                """
                SELECT COUNT(*) AS scans,
                       COUNT(DISTINCT waybill_no) AS waybills,
                       MAX(scanned_at) AS latest_scan,
                       MAX(updated_at) AS latest_update,
                       SUM(CASE WHEN revision > 1 THEN 1 ELSE 0 END) AS corrected
                FROM scans
                """
            ).fetchone()
        return dict(row)

    def recent_scans(self, limit: int = 25) -> list[dict[str, Any]]:
        with self._write_lock:
            rows = self._keeper.execute(
                f"SELECT {SCAN_COLUMNS} FROM scans ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]

    def get_scan(self, scan_id: int) -> dict[str, Any] | None:
        with self._write_lock:
            row = self._keeper.execute(
                f"SELECT {SCAN_COLUMNS} FROM scans WHERE id = ?", (scan_id,)
            ).fetchone()
        return _row_to_dict(row)

    def all_waybills(self) -> list[str]:
        with self._write_lock:
            rows = self._keeper.execute(
                "SELECT DISTINCT waybill_no FROM scans ORDER BY waybill_no"
            ).fetchall()
        return [r[0] for r in rows]

    def recent_audit(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._write_lock:
            rows = self._keeper.execute(
                """
                SELECT a.id, a.scan_id, a.action, a.created_at,
                       s.waybill_no, s.scan_type
                FROM scan_audit a
                LEFT JOIN scans s ON s.id = a.scan_id
                ORDER BY a.id DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------------------------------------------------------------- writes

    def add_scan(
        self,
        *,
        waybill_no: str,
        scan_type: str,
        location: str,
        scanned_at: str,
        note: str,
    ) -> dict[str, Any]:
        now = utc_now_str()
        with self._write_lock:
            self._keeper.execute("BEGIN IMMEDIATE")
            try:
                cur = self._keeper.execute(
                    """
                    INSERT INTO scans
                        (waybill_no, scan_type, location, scanned_at, note,
                         revision, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                    """,
                    (waybill_no, scan_type, location, scanned_at, note, now, now),
                )
                scan_id = int(cur.lastrowid)
                row = self._keeper.execute(
                    f"SELECT {SCAN_COLUMNS} FROM scans WHERE id = ?", (scan_id,)
                ).fetchone()
                self._keeper.execute(
                    """
                    INSERT INTO scan_audit (scan_id, action, before_json, after_json, created_at)
                    VALUES (?, 'insert', NULL, ?, ?)
                    """,
                    (scan_id, json.dumps(dict(row), ensure_ascii=False), now),
                )
                self._keeper.execute(
                    "UPDATE app_meta SET value = value + 1 WHERE key = 'data_version'"
                )
                self._keeper.execute("COMMIT")
            except Exception:
                self._keeper.execute("ROLLBACK")
                raise
        return dict(row)

    def correct_scan(self, scan_id: int, fields: dict[str, str]) -> tuple[dict[str, Any], bool]:
        """Update a scan.  Returns (row, changed)."""

        now = utc_now_str()
        with self._write_lock:
            before_row = self._keeper.execute(
                f"SELECT {SCAN_COLUMNS} FROM scans WHERE id = ?", (scan_id,)
            ).fetchone()
            if before_row is None:
                raise KeyError(f"扫描记录 #{scan_id} 不存在")
            before = dict(before_row)
            changed_fields = [
                key for key in ("waybill_no", "scan_type", "location", "scanned_at", "note")
                if key in fields and fields[key] != before[key]
            ]
            if not changed_fields:
                return before, False
            assignments = ", ".join(f"{key} = ?" for key in changed_fields)
            params = [fields[key] for key in changed_fields]
            self._keeper.execute("BEGIN IMMEDIATE")
            try:
                self._keeper.execute(
                    f"UPDATE scans SET {assignments}, revision = revision + 1, updated_at = ? "
                    "WHERE id = ?",
                    (*params, now, scan_id),
                )
                after_row = self._keeper.execute(
                    f"SELECT {SCAN_COLUMNS} FROM scans WHERE id = ?", (scan_id,)
                ).fetchone()
                after = dict(after_row)
                self._keeper.execute(
                    """
                    INSERT INTO scan_audit (scan_id, action, before_json, after_json, created_at)
                    VALUES (?, 'update', ?, ?, ?)
                    """,
                    (scan_id, json.dumps(before, ensure_ascii=False),
                     json.dumps(after, ensure_ascii=False), now),
                )
                self._keeper.execute(
                    "UPDATE app_meta SET value = value + 1 WHERE key = 'data_version'"
                )
                self._keeper.execute("COMMIT")
            except Exception:
                self._keeper.execute("ROLLBACK")
                raise
        return after, True

    def try_checkpoint(self, trigger: str) -> dict[str, Any]:
        """Run ``PRAGMA wal_checkpoint(TRUNCATE)`` and record the raw result.

        A pinned reader makes SQLite wait on locks, so the busy timeout is
        lowered for this call only: the operator should see "busy" quickly
        instead of a five-second stall.
        """

        started = time.monotonic()
        before = self.current_wal_size()
        result: dict[str, Any] = {
            "trigger": trigger,
            "at": utc_now_str(),
            "busy": None,
            "log": None,
            "checkpointed": None,
            "before_bytes": before,
            "after_bytes": None,
            "journal_mode": None,
            "error": None,
            "duration_ms": None,
        }
        try:
            with self._write_lock:
                result["journal_mode"] = self.journal_mode()
                self._keeper.execute("PRAGMA busy_timeout = 300")
                try:
                    row = self._keeper.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                finally:
                    self._keeper.execute("PRAGMA busy_timeout = 5000")
                if row is not None:
                    result["busy"], result["log"], result["checkpointed"] = (
                        int(row[0]), int(row[1]), int(row[2]),
                    )
                result["after_bytes"] = self.current_wal_size()
        except Exception as exc:  # e.g. database is locked by an external writer
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["after_bytes"] = self.current_wal_size()
        result["duration_ms"] = round((time.monotonic() - started) * 1000, 1)
        self.last_checkpoint = result
        return result

    # ---------------------------------------------------------------- teardown

    def close(self) -> None:
        with self._write_lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._keeper.close()
            except Exception:
                pass
