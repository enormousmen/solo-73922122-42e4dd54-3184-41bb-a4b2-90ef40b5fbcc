"""Paged report snapshots served from a pool of at most two read connections.

Connection / transaction model
-------------------------------
The process may hold **at most two** report reader SQLite connections
(``MAX_READER_CONNECTIONS``).  Each reader keeps one deferred read transaction
open and therefore pins a WAL snapshot, blocking
``PRAGMA wal_checkpoint(TRUNCATE)`` while un-checkpointed frames exist.

Every committed insert/correction bumps ``app_meta.data_version`` inside the
same write transaction (this service is the only writer).  A report reads that
version through its own read transaction, so:

* reports opened against the same ``data_version`` observe the same committed
  snapshot and **share one reader connection / one read transaction**;
* a new version needs its own connection; when both connections are already
  held by other versions, opening such a report is rejected with HTTP 409;
* when both connections are busy but the current version already owns one,
  further reports of that version keep attaching to it and never need a third
  connection;
* closing, releasing or timing out one report only removes that report from
  its shared transaction.  The connection is rolled back and closed only when
  the last report leaves it;
* a failure while opening (connection error, snapshot too large, ...) frees
  the claim immediately, so failed opens never occupy a connection slot.

Each report still owns its independent materialised snapshot, ordering, page
position, timers and event log.  While its shared transaction is alive, pages
are queried through that connection (``served_from=wal-read-transaction``);
after the report releases the WAL the same rows are served from its in-memory
copy (``served_from=memory-snapshot``).

``wal_autocheckpoint`` is off (see ``db.py``), so a report opened right after a
truncate does not block: there is nothing in the WAL to truncate yet.  Once the
operator adds or corrects a scan, pages read by the report pin the new WAL
frames and the next truncate attempt reports ``busy``.
"""

from __future__ import annotations

import math
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any

from .db import SCAN_COLUMNS, connect, utc_now_str

ORDER_NEWEST = "newest"
ORDER_OLDEST = "oldest"
ORDER_LABELS = {ORDER_NEWEST: "最新在前", ORDER_OLDEST: "最早在前"}

MAX_SNAPSHOT_ROWS = 20000
DEFAULT_MAX_READER_CONNECTIONS = 2


class ReportError(Exception):
    def __init__(self, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


class ReportNotFound(ReportError):
    def __init__(self, message: str = "报表不存在，可能已关闭或服务已重启") -> None:
        super().__init__(message, 404)


class ReportClosed(ReportError):
    def __init__(self, message: str = "报表已关闭，快照已释放") -> None:
        super().__init__(message, 410)


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")


class ReaderSlot:
    """One reader connection / long read transaction shared by same-version reports."""

    def __init__(self, db_path: str, expected_version: int, slot_id: int) -> None:
        self.slot_id = slot_id
        self.expected_version = expected_version
        self.lock = threading.RLock()
        # Attached, fully constructed reports plus one claim per open still
        # materialising its snapshot.  The slot is closable only when both are
        # empty, so the connection always outlives every report using it.
        self._reports: set["Report"] = set()
        self._claims = 0
        self.closed = False
        self.created_at = utc_now_str()

        self.conn = connect(db_path)
        try:
            self.conn.execute("BEGIN")
            row = self.conn.execute(
                "SELECT value FROM app_meta WHERE key = 'data_version'"
            ).fetchone()
            self.data_version = int(row[0]) if row is not None else 0
        except Exception:
            self._shutdown_connection()
            raise

    # ------------------------------------------------------------- membership

    def add_claim(self) -> None:
        self._claims += 1

    def drop_claim(self) -> None:
        self._claims = max(0, self._claims - 1)

    def attach(self, report: "Report") -> None:
        self._reports.add(report)
        self.drop_claim()

    def detach(self, report: "Report") -> None:
        self._reports.discard(report)

    @property
    def holder_count(self) -> int:
        return len(self._reports) + self._claims

    @property
    def is_empty(self) -> bool:
        return self.holder_count == 0

    # ---------------------------------------------------------------- queries

    def query_one(self, sql: str, params: tuple = ()) -> sqlite3.Row:
        with self.lock:
            return self.conn.execute(sql, params).fetchone()

    def query_all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self.lock:
            return self.conn.execute(sql, params).fetchall()

    # -------------------------------------------------------------- teardown

    def _shutdown_connection(self) -> None:
        conn = getattr(self, "conn", None)
        if conn is None:
            return
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass

    def close(self) -> None:
        """Roll back the read transaction and close the shared connection."""

        if self.closed:
            return
        self.closed = True
        with self.lock:
            self._shutdown_connection()


class ReaderPool:
    """Process-wide pool of long-lived report reader connections."""

    def __init__(self, db_path: str, max_connections: int = DEFAULT_MAX_READER_CONNECTIONS) -> None:
        self.db_path = db_path
        self.max_connections = max_connections
        self._lock = threading.RLock()
        self._slots: dict[int, ReaderSlot] = {}
        self._next_slot_id = 1

    def acquire(self, data_version: int) -> tuple[ReaderSlot, bool]:
        """Claim a slot for ``data_version``.

        Returns ``(slot, shared)`` where ``shared`` is True when an existing
        connection for that version was reused.  Raises ``ReportError`` (409)
        when every connection is occupied by other versions.  A failure while
        opening the connection propagates and leaves no slot occupied.
        """

        with self._lock:
            version = data_version
            for _ in range(2):
                slot = self._slots.get(version)
                if slot is not None and not slot.closed:
                    slot.add_claim()
                    return slot, True
                if len(self._slots) >= self.max_connections:
                    raise ReportError(
                        f"报表读连接已满（上限 {self.max_connections} 条，"
                        "当前均被其他版本的读事务占用）；请先关闭或解除一份旧报表后再打开新版本报表",
                        409,
                    )
                # Opening the connection and starting the read transaction is
                # the "open table" step: if it raises, nothing was registered,
                # so no connection slot is consumed.
                slot = ReaderSlot(self.db_path, version, self._next_slot_id)
                self._next_slot_id += 1
                if slot.data_version != version:
                    # A write committed between the version peek and BEGIN;
                    # drop the mismatched connection and retry on the snapshot
                    # the transaction actually captured.
                    slot.close()
                    version = slot.data_version
                    continue
                slot.add_claim()
                self._slots[version] = slot
                return slot, False
            raise ReportError("打开报表读事务时数据库版本变化过快，请重试", 503)

    def bind(self, slot: ReaderSlot, report: "Report") -> None:
        """Turn an open claim into a fully attached report."""

        with self._lock:
            slot.attach(report)

    def release_claim(self, slot: ReaderSlot) -> None:
        """Abandon a claim (e.g. the snapshot materialisation failed)."""

        with self._lock:
            slot.drop_claim()
            self._reap_if_empty(slot)

    def detach(self, report: "Report") -> None:
        """Remove one report from its slot; close the slot when it is the last."""

        with self._lock:
            slot = report.slot
            if slot is None:
                return
            slot.detach(report)
            self._reap_if_empty(slot)

    def _reap_if_empty(self, slot: ReaderSlot) -> None:
        if not slot.is_empty:
            return
        self._slots.pop(slot.data_version, None)
        slot.close()

    def usage(self) -> dict[str, Any]:
        with self._lock:
            slots = [
                {
                    "slot_id": slot.slot_id,
                    "data_version": slot.data_version,
                    "reports": len(slot._reports),
                    "pending": slot._claims,
                    "created_at": slot.created_at,
                }
                for slot in self._slots.values()
                if not slot.closed
            ]
            return {
                "used_connections": len(slots),
                "max_connections": self.max_connections,
                "slots": slots,
            }

    def close_all(self) -> None:
        with self._lock:
            slots = list(self._slots.values())
            self._slots.clear()
        for slot in slots:
            slot.close()


class Report:
    """One open report: its own snapshot, paging and timers on a shared reader."""

    def __init__(
        self,
        token: str,
        slot: ReaderSlot,
        rows: list[dict[str, Any]],
        *,
        order: str,
        page_size: int,
        total: int,
        ttl_seconds: int,
        connection_shared: bool,
        on_release,
    ) -> None:
        self.token = token
        self._slot: ReaderSlot | None = slot
        self.data_version = slot.data_version
        self.slot_id = slot.slot_id
        self.connection_shared_at_open = connection_shared
        self._on_release = on_release
        self._lock = threading.RLock()
        self.rows = rows
        self.order = order
        self.page_size = page_size
        self.total = total
        self.created_at = utc_now_str()
        self.created_at_iso = _now_iso()
        self.status = "open"  # open (WAL pinned) | released (snapshot kept) | closed
        self.page = 1
        self.read_pages: set[int] = set()
        self.events: list[dict[str, Any]] = []
        self.last_release: dict[str, Any] | None = None
        self.release_in_flight = False
        self.ttl_seconds = ttl_seconds
        self.last_access_mono = time.monotonic()
        self.last_access = utc_now_str()
        shared_text = (
            "复用同版本报表已有的读事务连接"
            if connection_shared
            else "新建一条读事务连接"
        )
        self.add_event(
            "open",
            f"打开报表（数据版本 v{self.data_version}，{shared_text}）：已读取 {total} 行快照，"
            "读事务保持打开，将阻止 WAL 截断",
        )
        self._page_cache: dict[int, list[dict[str, Any]]] = {}

    # ----------------------------------------------------------------- events

    def add_event(self, kind: str, text: str) -> None:
        self.events.append({"kind": kind, "at": utc_now_str(), "text": text})
        del self.events[:-80]

    def touch(self) -> None:
        self.last_access_mono = time.monotonic()
        self.last_access = utc_now_str()

    @property
    def idle_seconds(self) -> float:
        return max(0.0, time.monotonic() - self.last_access_mono)

    @property
    def is_expired(self) -> bool:
        return (
            self.status in ("open", "released")
            and not self.release_in_flight
            and self.ttl_seconds > 0
            and self.idle_seconds > self.ttl_seconds
        )

    @property
    def slot(self) -> ReaderSlot | None:
        slot = self._slot
        if slot is not None and slot.closed:
            return None
        return slot

    @property
    def wal_pinned(self) -> bool:
        return self.status == "open" and self.slot is not None

    @property
    def page_count(self) -> int:
        return max(1, math.ceil(self.total / self.page_size))

    # ---------------------------------------------------------------- reading

    def _page_rows(self, page: int) -> list[dict[str, Any]]:
        # While the shared read transaction is alive, pages are read through it
        # so the SQLite snapshot itself (not the Python copy) proves the
        # isolation.  Several reports may share the connection; each query is
        # serialised on the slot lock.  Once this report releases the slot, the
        # same rows come from its own materialised copy.
        slot = self.slot
        if self.wal_pinned and slot is not None:
            try:
                direction = "DESC" if self.order == ORDER_NEWEST else "ASC"
                raw = slot.query_all(
                    f"SELECT {SCAN_COLUMNS} FROM scans "
                    f"ORDER BY scanned_at {direction}, id {direction} "
                    "LIMIT ? OFFSET ?",
                    (self.page_size, (page - 1) * self.page_size),
                )
                rows = [dict(r) for r in raw]
                self._page_cache[page] = rows
                return rows
            except sqlite3.Error as exc:
                # A failed snapshot read must not take the whole report down;
                # the materialised copy below is identical, but record it.
                self.add_event(
                    "fallback",
                    f"共享读事务查询失败（{type(exc).__name__}: {exc}），本页改用打开时的快照副本",
                )
        if page not in self._page_cache:
            start = (page - 1) * self.page_size
            self._page_cache[page] = self.rows[start:start + self.page_size]
        return self._page_cache[page]

    def read_page(self, page: int) -> dict[str, Any]:
        with self._lock:
            if self.status == "closed":
                raise ReportClosed()
            if not isinstance(page, int) or page < 1:
                raise ReportError("页码必须从 1 开始")
            if page > self.page_count:
                raise ReportError(f"页码超出报表快照范围（共 {self.page_count} 页）")
            changed = page != self.page
            self.page = page
            self.read_pages.add(page)
            self.touch()
            if changed:
                self.add_event(
                    "page",
                    f"读取第 {page} 页（{len(self._page_rows(page))} 行，来自打开报表时的快照）",
                )
            return self._page_payload()

    def next_page(self) -> dict[str, Any]:
        with self._lock:
            if self.page >= self.page_count:
                raise ReportError("已经是最后一页，没有更多记录", 409)
            return self.read_page(self.page + 1)

    def prev_page(self) -> dict[str, Any]:
        with self._lock:
            if self.page <= 1:
                raise ReportError("已经是第一页", 409)
            return self.read_page(self.page - 1)

    def current_page(self) -> dict[str, Any]:
        with self._lock:
            return self._page_payload()

    def _page_payload(self) -> dict[str, Any]:
        # "served_from" tells the operator where the page comes from: the live
        # WAL read transaction, or the copy materialised when the report was
        # opened (after release).  "source" is kept as the stable label.
        return {
            "rows": self._page_rows(self.page),
            "page": self.page,
            "page_size": self.page_size,
            "page_count": self.page_count,
            "total": self.total,
            "has_more": self.page < self.page_count,
            "has_prev": self.page > 1,
            "snapshot_at": self.created_at,
            "snapshot_rows": len(self.rows),
            "row_order": ORDER_LABELS[self.order],
            "order": self.order,
            "status": self.status,
            "wal_pinned": self.wal_pinned,
            "source": "report-snapshot",
            "served_from": "wal-read-transaction" if self.wal_pinned else "memory-snapshot",
        }

    # ---------------------------------------------------------------- release

    def begin_release(self, *, simulate_failure: bool, delay_seconds: float) -> None:
        with self._lock:
            if self.status == "closed":
                raise ReportClosed()
            if self.release_in_flight:
                raise ReportError("解除正在进行，请稍候", 409)
            self.release_in_flight = True
            self.add_event(
                "release-start",
                ("开始模拟解除（将在中途失败）" if simulate_failure else "开始解除报表对 WAL 的占用")
                + (f"，延迟 {delay_seconds:.2f}s" if delay_seconds > 0 else ""),
            )

    def _leave_slot(self) -> None:
        """Detach this report from its shared read transaction, if still on it."""

        slot = self._slot
        if slot is None or self._on_release is None:
            self._slot = None
            return
        # Detach while the report still references its slot; the pool closes
        # the shared connection only when this report was the last holder.
        self._on_release(self)
        self._slot = None

    def finish_release_success(self) -> bool:
        with self._lock:
            if self.status == "closed":
                # The idle sweeper closed the report while the release was
                # sleeping; the slot was already left, keep "closed".
                self.release_in_flight = False
                return False
            self._leave_slot()
            self.status = "released"
            self.release_in_flight = False
            self.add_event(
                "release-ok",
                "本报表已退出共享读事务（若为最后一份报表，读事务随即回滚、连接关闭）；"
                "快照保留，可继续翻页",
            )
            return True

    def finish_release_failure(self, reason: str) -> None:
        with self._lock:
            self.release_in_flight = False
            self.add_event(
                "release-fail",
                f"解除途中失败：{reason}；报表、快照和当前页保持不变，WAL 仍被占用",
            )
        # Slot membership, rows and current page are deliberately left untouched.

    def close(self, reason: str = "值班员关闭报表") -> bool:
        with self._lock:
            if self.status == "closed":
                return False
            self._leave_slot()
            self.status = "closed"
            # A closed report can no longer page, so its rows are dropped to
            # keep memory bounded; the audit trail and last checkpoint stay.
            self.rows = []
            self._page_cache.clear()
            self.add_event("close", f"{reason}，退出共享读事务，快照丢弃")
        return True

    def expire(self) -> bool:
        return self.close(reason="报表空闲超时，自动关闭")

    # --------------------------------------------------------------- summary

    def summary(self) -> dict[str, Any]:
        with self._lock:
            slot = self.slot
            return {
                "token": self.token,
                "status": self.status,
                "wal_pinned": self.wal_pinned,
                "data_version": self.data_version,
                "slot_id": self.slot_id if slot is not None else None,
                "connection_shared": slot is not None and slot.holder_count > 1,
                "connection_shared_at_open": self.connection_shared_at_open,
                "slot_reports": slot.holder_count if slot is not None else 0,
                "order": self.order,
                "order_label": ORDER_LABELS[self.order],
                "page_size": self.page_size,
                "page": self.page,
                "page_count": self.page_count,
                "total": self.total,
                # Count against the materialised snapshot so status polling never
                # touches the pinned SQLite connection from another thread.
                "rows_on_page": len(
                    self.rows[(self.page - 1) * self.page_size:self.page * self.page_size]
                ),
                "created_at": self.created_at,
                "last_access": self.last_access,
                "idle_seconds": round(self.idle_seconds, 1),
                "ttl_seconds": self.ttl_seconds,
                "last_release": self.last_release,
                "release_in_flight": self.release_in_flight,
                "events": list(self.events),
                "pages_read": sorted(self.read_pages),
            }


class ReportRegistry:
    """Process-wide report bookkeeping, reader pool, release flow and sweeper."""

    def __init__(self, store, *, ttl_seconds: int = 1800, max_open: int = 8,
                 max_page_size: int = 50, keep_closed: int = 20,
                 max_reader_connections: int = DEFAULT_MAX_READER_CONNECTIONS) -> None:
        self.store = store
        self.ttl_seconds = ttl_seconds
        self.max_open = max_open
        self.max_page_size = max_page_size
        self.keep_closed = keep_closed
        self.pool = ReaderPool(store.db_path, max_connections=max_reader_connections)
        self._reports: dict[str, Report] = {}
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._sweeper: threading.Thread | None = None

    # ------------------------------------------------------------- lifecycle

    def start_sweeper(self, interval: float = 5.0) -> None:
        if interval <= 0 or self._sweeper is not None:
            return

        def loop() -> None:
            while not self._stop.wait(interval):
                try:
                    self.reap_expired()
                    self.prune_closed()
                except Exception:
                    pass

        self._sweeper = threading.Thread(target=loop, name="report-sweeper", daemon=True)
        self._sweeper.start()

    def stop_sweeper(self) -> None:
        self._stop.set()
        if self._sweeper is not None:
            self._sweeper.join(timeout=2)
            self._sweeper = None

    def shutdown(self) -> None:
        self.stop_sweeper()
        self.close_all(reason="服务关闭")
        self.pool.close_all()

    def close_all(self, reason: str = "统一关闭全部报表") -> int:
        with self._lock:
            reports = list(self._reports.values())
            self._reports.clear()
        return sum(1 for r in reports if r.close(reason=reason))

    def reap_expired(self) -> int:
        with self._lock:
            expired = [r for r in self._reports.values() if r.is_expired]
            for report in expired:
                self._reports.pop(report.token, None)
        return sum(1 for report in expired if report.expire())

    def prune_closed(self) -> int:
        """Forget the oldest closed reports beyond ``keep_closed``.

        Closed reports no longer pin the WAL and cannot be paged, so only the
        most recent few are kept around to show their checkpoint result.
        """

        with self._lock:
            closed = sorted(
                (r for r in self._reports.values() if r.status == "closed"),
                key=lambda r: r.created_at,
            )
            excess = closed[: max(0, len(closed) - self.keep_closed)]
            for report in excess:
                self._reports.pop(report.token, None)
        return len(excess)

    # ------------------------------------------------------------------ open

    def create(self, *, order: str = ORDER_NEWEST, page_size: int = 5) -> tuple[Report, dict[str, Any]]:
        if order not in ORDER_LABELS:
            raise ReportError("未知的报表排序方式")
        if not 1 <= page_size <= self.max_page_size:
            raise ReportError(f"每页行数需在 1 到 {self.max_page_size} 之间")
        with self._lock:
            self.reap_expired()
            # Existing report-count cap is kept unchanged; the two-connection
            # reader pool is a separate, smaller resource limit.
            if len(self._reports) >= self.max_open:
                raise ReportError(
                    f"同时最多打开 {self.max_open} 份报表，请先解除或关闭旧报表", 409
                )

            # Peek at the latest committed version without taking the write
            # lock: report readers never wait for the writer and vice versa.
            data_version = self.store.data_version()
            slot, shared = self.pool.acquire(data_version)
            token = secrets.token_urlsafe(9)
            try:
                direction = "DESC" if order == ORDER_NEWEST else "ASC"
                total = int(
                    slot.query_one("SELECT COUNT(*) FROM scans")[0]
                )
                if total > MAX_SNAPSHOT_ROWS:
                    raise ReportError(
                        f"报表结果 {total} 行，超过单次快照上限 {MAX_SNAPSHOT_ROWS} 行", 413
                    )
                raw = slot.query_all(
                    f"SELECT {SCAN_COLUMNS} FROM scans "
                    f"ORDER BY scanned_at {direction}, id {direction}"
                )
                rows = [dict(r) for r in raw]
                report = Report(
                    token, slot, rows,
                    order=order, page_size=page_size, total=total,
                    ttl_seconds=self.ttl_seconds,
                    connection_shared=shared,
                    on_release=self._report_left_slot,
                )
                self._reports[token] = report
                self.pool.bind(slot, report)
            except Exception:
                # Opening failed: give the claim back so a failed open never
                # occupies a reader connection.
                self.pool.release_claim(slot)
                raise
        report.read_page(1)
        return report, report.current_page()

    def _report_left_slot(self, report: Report) -> None:
        # Called by Report.close / release; only this report leaves the shared
        # transaction, and the pool closes the connection when it is the last.
        self.pool.detach(report)

    def get(self, token: str) -> Report:
        with self._lock:
            report = self._reports.get(token)
        if report is None:
            raise ReportNotFound()
        if report.is_expired:
            with self._lock:
                self._reports.pop(token, None)
            report.expire()
            raise ReportError("报表空闲超时已自动关闭，WAL 占用已释放，请重新打开报表", 410)
        report.touch()
        return report

    def list_reports(self) -> list[dict[str, Any]]:
        self.reap_expired()
        with self._lock:
            reports = list(self._reports.values())
        return [r.summary() for r in sorted(reports, key=lambda r: r.created_at)]

    def reader_usage(self) -> dict[str, Any]:
        return self.pool.usage()

    def pinned_tokens(self) -> list[str]:
        with self._lock:
            reports = list(self._reports.values())
        return [r.token for r in reports if r.wal_pinned]

    # --------------------------------------------------------------- release

    def release(self, token: str, *, simulate_failure: bool = False,
                delay_ms: int = 0) -> dict[str, Any]:
        report = self.get(token)
        delay_seconds = max(0, min(int(delay_ms), 5000)) / 1000.0
        report.begin_release(simulate_failure=simulate_failure,
                             delay_seconds=delay_seconds)
        if delay_seconds:
            time.sleep(delay_seconds)
        if simulate_failure:
            if report.status == "closed":
                raise ReportClosed("报表在解除过程中被关闭，快照已释放")
            reason = "模拟故障：退出共享读事务时连接中断，回滚未完成"
            report.finish_release_failure(reason)
            result = {
                "ok": False,
                "released": False,
                "kind": "release",
                "token": token,
                "reason": reason,
                "checkpoint": None,
                "report": report.summary(),
            }
        else:
            released = report.finish_release_success()
            checkpoint = self.store.try_checkpoint(trigger=f"release:{token}")
            result = {
                "ok": released,
                "released": released,
                "kind": "release",
                "token": token,
                "reason": None if released else "报表在解除过程中已被关闭",
                "checkpoint": checkpoint,
                "report": report.summary(),
            }
        report.last_release = result
        with self._lock:
            # Released reports stay listed so paging and the audit trail survive;
            # closed reports stay listed so their checkpoint result is visible.
            self._reports.setdefault(token, report)
        return result

    def close_report(self, token: str) -> dict[str, Any]:
        report = self.get(token)
        report.close()
        checkpoint = self.store.try_checkpoint(trigger=f"close:{token}")
        self.prune_closed()
        result = {
            "ok": True,
            "released": True,
            "kind": "close",
            "token": token,
            "reason": None,
            "checkpoint": checkpoint,
            "report": report.summary(),
        }
        report.last_release = result
        with self._lock:
            self._reports[token] = report
        return result

    def remove(self, token: str) -> None:
        with self._lock:
            self._reports.pop(token, None)
