"""Flask application for the waybill scan maintenance tool."""

from __future__ import annotations

import os
from pathlib import Path

from flask import Flask, jsonify, render_template, request

from .db import Store
from .reports import ReportError, ReportRegistry
from .views import ScanWriteError

DEFAULT_DB_PATH = os.environ.get(
    "WAYBILL_DB_PATH", str(Path(__file__).resolve().parent.parent / "data" / "waybills.db")
)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def create_app(config: dict | None = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        DB_PATH=os.environ.get("WAYBILL_DB_PATH", DEFAULT_DB_PATH),
        REPORT_TTL_SECONDS=_env_int("REPORT_TTL_SECONDS", 1800),
        MAX_OPEN_REPORTS=_env_int("MAX_OPEN_REPORTS", 8),
        MAX_READER_CONNECTIONS=_env_int("MAX_READER_CONNECTIONS", 2),
        DEFAULT_PAGE_SIZE=_env_int("DEFAULT_PAGE_SIZE", 5),
        MAX_PAGE_SIZE=50,
        SEED_DEMO_DATA=_env_flag("SEED_DEMO_DATA", True),
        SWEEP_INTERVAL_SECONDS=_env_int("SWEEP_INTERVAL_SECONDS", 5),
        JSON_SORT_KEYS=False,
    )
    if config:
        app.config.update(config)

    store = Store(app.config["DB_PATH"], seed=app.config["SEED_DEMO_DATA"])
    registry = ReportRegistry(
        store,
        ttl_seconds=app.config["REPORT_TTL_SECONDS"],
        max_open=app.config["MAX_OPEN_REPORTS"],
        max_page_size=app.config["MAX_PAGE_SIZE"],
        max_reader_connections=app.config["MAX_READER_CONNECTIONS"],
    )
    registry.start_sweeper(app.config["SWEEP_INTERVAL_SECONDS"])
    app.extensions["waybill_store"] = store
    app.extensions["waybill_reports"] = registry

    from .views import bp

    app.register_blueprint(bp)

    @app.errorhandler(ReportError)
    def handle_report_error(exc: ReportError):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": exc.message}), exc.status_code
        return render_template("error.html", error=exc.message, status=exc.status_code), exc.status_code

    @app.errorhandler(ScanWriteError)
    def handle_scan_write_error(exc: ScanWriteError):
        return jsonify({"ok": False, "error": exc.message}), exc.status_code

    @app.errorhandler(500)
    def handle_unexpected(exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": "服务内部错误，详见容器日志"}), 500
        return render_template("error.html", error="服务内部错误，详见容器日志", status=500), 500

    return app
