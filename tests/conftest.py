"""Shared fixtures for the waybill maintenance tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import create_app  # noqa: E402


@pytest.fixture()
def app(tmp_path: Path):
    db_path = tmp_path / "waybills.db"
    app = create_app(
        {
            "DB_PATH": str(db_path),
            "REPORT_TTL_SECONDS": 0,  # never expire during tests
            "SWEEP_INTERVAL_SECONDS": 0,  # no background thread in tests
            "DEFAULT_PAGE_SIZE": 5,
            "SEED_DEMO_DATA": True,
            "TESTING": True,
        }
    )
    app.config["TEST_DB_PATH"] = str(db_path)
    yield app
    app.extensions["waybill_reports"].shutdown()
    app.extensions["waybill_store"].close()


@pytest.fixture()
def client(app):
    return app.test_client()
