"""HTTP routes: maintenance dashboard, report page and JSON API."""

from __future__ import annotations

import re
import sqlite3
from datetime import datetime

from flask import (
    Blueprint,
    current_app,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

from .db import SCAN_TYPES, utc_now_str
from .reports import ORDER_LABELS, ReportError, ReportNotFound


class ScanWriteError(Exception):
    """A scan write/update could not be committed (e.g. the DB is locked)."""

    def __init__(self, message: str, status_code: int = 503) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code


bp = Blueprint("waybill", __name__)

WAYBILL_RE = re.compile(r"^[A-Za-z0-9\-]{4,32}$")
SCANNED_AT_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M")


def _store():
    return current_app.extensions["waybill_store"]


def _registry():
    return current_app.extensions["waybill_reports"]


def _parse_int(value, name: str, *, default: int | None = None,
               minimum: int | None = None, maximum: int | None = None) -> int:
    if value is None or value == "":
        if default is None:
            raise ReportError(f"缺少参数 {name}")
        return default
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise ReportError(f"参数 {name} 必须是整数")
    if minimum is not None and number < minimum:
        raise ReportError(f"参数 {name} 不能小于 {minimum}")
    if maximum is not None and number > maximum:
        raise ReportError(f"参数 {name} 不能大于 {maximum}")
    return number


def _parse_bool(value) -> bool:
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _payload() -> dict:
    data = request.get_json(silent=True)
    if isinstance(data, dict):
        return data
    return request.form.to_dict()


def _normalise_scan_fields(payload: dict, *, require_all: bool) -> dict[str, str]:
    fields: dict[str, str] = {}
    waybill = str(payload.get("waybill_no", "")).strip()
    if require_all or "waybill_no" in payload:
        if not WAYBILL_RE.match(waybill):
            raise ReportError("运单号需为 4-32 位字母、数字或连字符")
        fields["waybill_no"] = waybill
    scan_type = str(payload.get("scan_type", "")).strip()
    if require_all or "scan_type" in payload:
        if scan_type not in SCAN_TYPES:
            raise ReportError(f"扫描类型需为：{'、'.join(SCAN_TYPES)}")
        fields["scan_type"] = scan_type
    location = str(payload.get("location", "")).strip()
    if require_all or "location" in payload:
        if not location:
            raise ReportError("扫描地点不能为空")
        if len(location) > 80:
            raise ReportError("扫描地点不能超过 80 个字符")
        fields["location"] = location
    note = str(payload.get("note", "")).strip()
    if require_all or "note" in payload:
        if len(note) > 200:
            raise ReportError("备注不能超过 200 个字符")
        fields["note"] = note
    scanned_at = str(payload.get("scanned_at", "")).strip()
    if require_all or "scanned_at" in payload:
        parsed = None
        for fmt in SCANNED_AT_FORMATS:
            try:
                parsed = datetime.strptime(scanned_at, fmt)
                break
            except ValueError:
                continue
        if parsed is None:
            raise ReportError("扫描时间格式需为 YYYY-MM-DD HH:MM:SS")
        fields["scanned_at"] = parsed.strftime("%Y-%m-%d %H:%M:%S")
    return fields


def _checkpoint_payload(checkpoint: dict) -> dict:
    if checkpoint is None:
        return None
    return {
        "trigger": checkpoint.get("trigger"),
        "at": checkpoint.get("at"),
        "busy": checkpoint.get("busy"),
        "log": checkpoint.get("log"),
        "checkpointed": checkpoint.get("checkpointed"),
        "before_bytes": checkpoint.get("before_bytes"),
        "after_bytes": checkpoint.get("after_bytes"),
        "journal_mode": checkpoint.get("journal_mode"),
        "error": checkpoint.get("error"),
        "duration_ms": checkpoint.get("duration_ms"),
        "blocked": bool(checkpoint.get("busy")) or checkpoint.get("error") is not None,
    }


def _state_payload() -> dict:
    store = _store()
    registry = _registry()
    stats = store.stats()
    reports = registry.list_reports()
    reader_pool = registry.reader_usage()
    return {
        "journal_mode": store.journal_mode(),
        "wal_bytes": store.current_wal_size(),
        "db_bytes": store.database_size(),
        "scan_count": stats["scans"],
        "stats": stats,
        "pinned_reports": [r["token"] for r in reports if r["wal_pinned"]],
        "reader_pool": reader_pool,
        "reader_connections_used": reader_pool["used_connections"],
        "reader_connections_max": reader_pool["max_connections"],
        "reports": reports,
        "last_checkpoint": _checkpoint_payload(store.last_checkpoint),
        "server_time": utc_now_str(),
    }


# --------------------------------------------------------------------- pages


@bp.get("/")
def dashboard():
    store = _store()
    return render_template(
        "dashboard.html",
        scan_types=SCAN_TYPES,
        stats=store.stats(),
        recent_scans=store.recent_scans(12),
        waybills=store.all_waybills(),
        audit=store.recent_audit(8),
        default_page_size=current_app.config["DEFAULT_PAGE_SIZE"],
        order_labels=ORDER_LABELS,
    )


@bp.get("/reports/<token>")
def report_page(token: str):
    try:
        report = _registry().get(token)
    except ReportNotFound:
        return redirect(url_for("waybill.dashboard"))
    page = report.current_page()
    return render_template(
        "report.html",
        report=report.summary(),
        page=page,
    )


# ----------------------------------------------------------------------- API


@bp.get("/api/health")
def health():
    return jsonify({"ok": True, "journal_mode": _store().journal_mode()})


@bp.get("/api/state")
def api_state():
    return jsonify({"ok": True, **_state_payload()})


@bp.post("/api/checkpoint")
def api_checkpoint():
    checkpoint = _store().try_checkpoint(trigger="manual")
    return jsonify(
        {
            "ok": True,
            "checkpoint": _checkpoint_payload(checkpoint),
            "wal_bytes": _store().current_wal_size(),
            "db_bytes": _store().database_size(),
            "pinned_reports": _registry().pinned_tokens(),
        }
    )


@bp.post("/api/scans")
def api_add_scan():
    fields = _normalise_scan_fields(_payload(), require_all=True)
    try:
        row = _store().add_scan(**fields)
    except sqlite3.OperationalError as exc:
        raise ScanWriteError(f"写连接未能提交（{exc}）；请稍后重试，已打开的报表快照不受影响")
    return (
        jsonify(
            {
                "ok": True,
                "scan": row,
                "via": "补录（独立写连接，不影响已打开报表的快照）",
                "wal_bytes": _store().current_wal_size(),
            }
        ),
        201,
    )


@bp.post("/api/scans/<int:scan_id>")
def api_correct_scan(scan_id: int):
    fields = _normalise_scan_fields(_payload(), require_all=False)
    if not fields:
        raise ReportError("没有提交任何需要更正的字段")
    try:
        row, changed = _store().correct_scan(scan_id, fields)
    except KeyError as exc:
        raise ReportError(str(exc).strip("'"), 404)
    except sqlite3.OperationalError as exc:
        raise ScanWriteError(f"写连接未能提交（{exc}）；请稍后重试，已打开的报表快照不受影响")
    return jsonify(
        {
            "ok": True,
            "changed": changed,
            "scan": row,
            "via": "更正（独立写连接，不影响已打开报表的快照）",
            "wal_bytes": _store().current_wal_size(),
        }
    )


@bp.post("/api/reports")
def api_create_report():
    payload = _payload()
    order = payload.get("order") or request.values.get("order") or "newest"
    page_size = _parse_int(
        payload.get("page_size", request.values.get("page_size")),
        "page_size",
        default=current_app.config["DEFAULT_PAGE_SIZE"],
        minimum=1,
        maximum=current_app.config["MAX_PAGE_SIZE"],
    )
    report, page = _registry().create(order=order, page_size=page_size)
    return (
        jsonify(
            {
                "ok": True,
                "token": report.token,
                "report": report.summary(),
                "page": page,
                "reader_pool": _registry().reader_usage(),
                "url": url_for("waybill.report_page", token=report.token),
                "wal_bytes": _store().current_wal_size(),
            }
        ),
        201,
    )


@bp.get("/api/reports")
def api_list_reports():
    return jsonify({"ok": True, "reports": _registry().list_reports(),
                    "wal_bytes": _store().current_wal_size()})


@bp.get("/api/reports/<token>")
def api_report(token: str):
    report = _registry().get(token)
    return jsonify(
        {
            "ok": True,
            "report": report.summary(),
            "page": report.current_page(),
            "wal_bytes": _store().current_wal_size(),
        }
    )


@bp.get("/api/reports/<token>/pages/<int:page_no>")
def api_report_page(token: str, page_no: int):
    report = _registry().get(token)
    page = report.read_page(page_no)
    return jsonify(
        {
            "ok": True,
            "report": report.summary(),
            "page": page,
            "wal_bytes": _store().current_wal_size(),
        }
    )


@bp.post("/api/reports/<token>/next")
def api_report_next(token: str):
    report = _registry().get(token)
    page = report.next_page()
    return jsonify({"ok": True, "report": report.summary(), "page": page,
                    "wal_bytes": _store().current_wal_size()})


@bp.post("/api/reports/<token>/prev")
def api_report_prev(token: str):
    report = _registry().get(token)
    page = report.prev_page()
    return jsonify({"ok": True, "report": report.summary(), "page": page,
                    "wal_bytes": _store().current_wal_size()})


@bp.post("/api/reports/<token>/release")
def api_report_release(token: str):
    payload = _payload()
    simulate_failure = _parse_bool(payload.get("simulate_failure"))
    delay_ms = _parse_int(payload.get("delay_ms"), "delay_ms", default=0,
                          minimum=0, maximum=5000)
    registry = _registry()
    result = registry.release(token, simulate_failure=simulate_failure,
                              delay_ms=delay_ms)
    result["wal_bytes"] = _store().current_wal_size()
    result["db_bytes"] = _store().database_size()
    result["pinned_reports"] = registry.pinned_tokens()
    result["checkpoint"] = _checkpoint_payload(result.get("checkpoint"))
    return jsonify(result)


@bp.post("/api/reports/<token>/close")
def api_report_close(token: str):
    result = _registry().close_report(token)
    result["wal_bytes"] = _store().current_wal_size()
    result["db_bytes"] = _store().database_size()
    result["pinned_reports"] = _registry().pinned_tokens()
    result["checkpoint"] = _checkpoint_payload(result.get("checkpoint"))
    return jsonify(result)
