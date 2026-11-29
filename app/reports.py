"""Paged report snapshots held open by long-running read transactions.

A report opens one SQLite connection, starts a deferred read transaction and
takes a snapshot of the ordered result set.  While the report is open, pages
are read through that transaction, so the rows come from SQLite's WAL snapshot;
the transaction is deliberately kept open and blocks
``wal_checkpoint(TRUNCATE)``.  That pin is what the operator releases from the
maintenance page.

Because the snapshot is also materialised at open time:

* after a successful release the reader connection is closed (WAL truncation
  succeeds) but paging continues from the in-memory copy, with the same row
  order and content captured when the report was opened;
* a simulated release failure leaves the reader connection, the report and the
  current page untouched;
* closing the report discards the snapshot, so a newly opened report sees all
  commits made in the meantime.

``wal_autocheckpoint`` is off (see ``db.py``), so a report opened right after a
truncate does not block: there is nothing in the WAL to truncate yet.  Once the
operator adds or corrects a scan, the pages read by the report pin the new WAL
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


class Report:
    """One open report: an in-memory snapshot plus its WAL-pinning reader."""

    def __init__(
        self,
        token: str,
        reader: sqlite3.Connection,
        rows: list[dict[str, Any]],
        *,
        order: str,
        page_size: int,
        total: int,
        ttl_seconds: int,
    ) -> None:
        self.token = token
        self._reader: sqlite3.Connection | None = reader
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
        self.add_event(
            "open",
            f"打开报表：已读取 {total} 行快照，读事务保持打开，将阻止 WAL 截断",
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
    def wal_pinned(self) -> bool:
        return self.status == "open" and self._reader is not None

    @property
    def page_count(self) -> int:
        return max(1, math.ceil(self.total / self.page_size))

    # ---------------------------------------------------------------- reading

    def _page_rows(self, page: int) -> list[dict[str, Any]]:
        # While the read transaction is alive, pages are read through it so the
        # SQLite snapshot itself (not the Python copy) proves the isolation.
        # Once released, the same rows are served from the materialised copy,
        # preserving the row order and content captured at open time.
        if self.wal_pinned:
            try:
                direction = "DESC" if self.order == ORDER_NEWEST else "ASC"
                rows = [
                    dict(r)
                    for r in self._reader.execute(
                        f"SELECT {SCAN_COLUMNS} FROM scans "
                        f"ORDER BY scanned_at {direction}, id {direction} "
                        "LIMIT ? OFFSET ?",
                        (self.page_size, (page - 1) * self.page_size),
                    ).fetchall()
                ]
                self._page_cache[page] = rows
                return rows
            except sqlite3.Error as exc:
                # A failed snapshot read must not take the whole report down;
                # the materialised copy below is identical, but record it.
                self.add_event(
                    "fallback",
                    f"读事务查询失败（{type(exc).__name__}: {exc}），本页改用打开时的快照副本",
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

    def _close_reader(self) -> None:
        reader, self._reader = self._reader, None
        if reader is None:
            return
        try:
            reader.rollback()
        except Exception:
            pass
        try:
            reader.close()
        except Exception:
            pass

    def finish_release_success(self) -> bool:
        with self._lock:
            if self.status == "closed":
                # The idle sweeper closed the report while the release was
                # sleeping; the reader is already shut, keep "closed".
                self.release_in_flight = False
                return False
            self._close_reader()
            self.status = "released"
            self.release_in_flight = False
            self.add_event(
                "release-ok",
                "读事务已回滚并关闭连接，WAL 占用解除；快照保留，可继续翻页",
            )
            return True

    def finish_release_failure(self, reason: str) -> None:
        with self._lock:
            self.release_in_flight = False
            self.add_event(
                "release-fail",
                f"解除途中失败：{reason}；报表、快照和当前页保持不变，WAL 仍被占用",
            )
        # Reader, rows and current page are deliberately left untouched.

    def close(self, reason: str = "值班员关闭报表") -> bool:
        with self._lock:
            if self.status == "closed":
                return False
            self._close_reader()
            self.status = "closed"
            # A closed report can no longer page, so its rows are dropped to
            # keep memory bounded; the audit trail and last checkpoint stay.
            self.rows = []
            self._page_cache.clear()
            self.add_event("close", f"{reason}，读事务释放，快照丢弃")
        return True

    def expire(self) -> bool:
        return self.close(reason="报表空闲超时，自动关闭")

    # --------------------------------------------------------------- summary

    def summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                "token": self.token,
                "status": self.status,
                "wal_pinned": self.wal_pinned,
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
    """Process-wide report bookkeeping, release flow and expiry sweeper."""

    def __init__(self, store, *, ttl_seconds: int = 1800, max_open: int = 8,
                 max_page_size: int = 50, keep_closed: int = 20) -> None:
        self.store = store
        self.ttl_seconds = ttl_seconds
        self.max_open = max_open
        self.max_page_size = max_page_size
        self.keep_closed = keep_closed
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
            if len(self._reports) >= self.max_open:
                raise ReportError(
                    f"同时最多打开 {self.max_open} 份报表，请先解除或关闭旧报表", 409
                )

        token = secrets.token_urlsafe(9)
        reader = connect(self.store.db_path)
        try:
            reader.execute("BEGIN")
            direction = "DESC" if order == ORDER_NEWEST else "ASC"
            total = int(reader.execute("SELECT COUNT(*) FROM scans").fetchone()[0])
            if total > MAX_SNAPSHOT_ROWS:
                raise ReportError(
                    f"报表结果 {total} 行，超过单次快照上限 {MAX_SNAPSHOT_ROWS} 行", 413
                )
            raw = reader.execute(
                f"SELECT {SCAN_COLUMNS} FROM scans "
                f"ORDER BY scanned_at {direction}, id {direction}"
            ).fetchall()
            rows = [dict(r) for r in raw]
        except Exception:
            reader.rollback()
            reader.close()
            raise
        # ``reader`` is intentionally left inside its read transaction: it pins
        # the WAL snapshot until the operator releases or closes the report.
        report = Report(
            token, reader, rows,
            order=order, page_size=page_size, total=total,
            ttl_seconds=self.ttl_seconds,
        )
        with self._lock:
            self._reports[token] = report
        report.read_page(1)
        return report, report.current_page()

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
            reason = "模拟故障：关闭读事务时连接中断，回滚未完成"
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
