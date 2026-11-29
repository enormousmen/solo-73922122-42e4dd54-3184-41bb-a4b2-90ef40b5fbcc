"""End-to-end behaviour of the long-read-transaction / WAL truncation flow."""

from __future__ import annotations

import sqlite3

from app.db import connect


def _open_report(client, *, order="newest", page_size=5):
    response = client.post("/api/reports", json={"order": order, "page_size": page_size})
    assert response.status_code == 201, response.get_json()
    return response.get_json()


def _add_scan(client, waybill="YD20261129007", scanned_at="2026-11-29 18:00:00"):
    response = client.post(
        "/api/scans",
        json={
            "waybill_no": waybill,
            "scan_type": "揽收",
            "location": "测试网点",
            "scanned_at": scanned_at,
            "note": "自动化测试补录",
        },
    )
    assert response.status_code == 201, response.get_json()
    return response.get_json()["scan"]


def _page(client, token, number):
    return client.get(f"/api/reports/{token}/pages/{number}")


def _ids(payload):
    return [row["id"] for row in payload["page"]["rows"]]


def test_dashboard_and_health_render(client):
    page = client.get("/")
    assert page.status_code == 200
    body = page.get_data(as_text=True)
    assert "运单扫描维护" in body
    assert "wal_checkpoint" in body

    health = client.get("/api/health").get_json()
    assert health["ok"] is True
    assert health["journal_mode"] == "wal"


def test_open_report_pins_wal_and_blocks_truncate(client, app):
    state = client.get("/api/state").get_json()
    assert state["wal_bytes"] == 0

    report = _open_report(client)
    _add_scan(client)

    checkpoint = client.post("/api/checkpoint").get_json()["checkpoint"]
    assert checkpoint["busy"] == 1, checkpoint
    assert checkpoint["before_bytes"] > 0
    assert checkpoint["after_bytes"] == checkpoint["before_bytes"]

    # The report page itself renders and is booted with the pin state.
    page = client.get(f"/reports/{report['token']}")
    assert page.status_code == 200
    body = page.get_data(as_text=True)
    assert '"wal_pinned": true' in body
    assert "解除报表对 WAL 的占用" in body


def test_release_truncates_wal_and_paging_keeps_snapshot(client):
    report = _open_report(client)
    token = report["token"]
    total = report["page"]["total"]
    first_page_ids = _ids(report)

    added = _add_scan(client)
    blocked = client.post("/api/checkpoint").get_json()["checkpoint"]
    assert blocked["busy"] == 1

    # Page 2 still comes from the read transaction and excludes the new row.
    page2 = _page(client, token, 2).get_json()
    assert page2["page"]["served_from"] == "wal-read-transaction"
    assert added["id"] not in _ids(page2)
    snapshot_ids = first_page_ids + _ids(page2)

    released = client.post(f"/api/reports/{token}/release", json={}).get_json()
    assert released["ok"] is True
    assert released["checkpoint"]["busy"] == 0, released
    assert released["checkpoint"]["after_bytes"] == 0, released
    assert released["report"]["wal_pinned"] is False
    assert released["report"]["status"] == "released"

    # After release another write is safe, and paging continues on the snapshot.
    _add_scan(client, waybill="YD20261129008", scanned_at="2026-11-29 18:10:00")
    page3 = _page(client, token, 3).get_json()
    assert page3["page"]["served_from"] == "memory-snapshot"
    assert added["id"] not in _ids(page3)
    combined = snapshot_ids + _ids(page3)
    assert len(combined) == min(total, 15)
    assert len(set(combined)) == len(combined)

    # Row order and content stay identical to the report opened before the writes.
    assert combined == [row["id"] for row in report["page"]["rows"]] + [
        row["id"] for row in page2["page"]["rows"]
    ] + _ids(page3)


def test_multiple_pages_after_release_match_open_snapshot(client):
    report = _open_report(client, page_size=4)
    token = report["token"]
    expected = [row["id"] for row in report["page"]["rows"]]
    total = report["page"]["total"]

    _add_scan(client)
    client.post(f"/api/reports/{token}/release", json={})

    page_no = 1
    while True:
        payload = client.get(f"/api/reports/{token}/pages/{page_no}").get_json()
        if page_no > 1:
            expected.extend(_ids(payload))
        if not payload["page"]["has_more"]:
            break
        page_no += 1
    assert len(expected) == total
    assert len(set(expected)) == total

    # A fresh report sees the committed insert.
    reopened = _open_report(client, page_size=4)
    fresh_ids = _ids(reopened)
    assert len(fresh_ids) == 4
    assert reopened["page"]["total"] == total + 1


def test_simulated_release_failure_keeps_report_and_page(client):
    report = _open_report(client)
    token = report["token"]
    page2 = _page(client, token, 2).get_json()
    assert page2["page"]["page"] == 2

    failure = client.post(
        f"/api/reports/{token}/release",
        json={"simulate_failure": True, "delay_ms": 50},
    ).get_json()
    assert failure["ok"] is False
    assert failure["released"] is False
    assert failure["checkpoint"] is None
    assert failure["report"]["wal_pinned"] is True
    assert failure["report"]["status"] == "open"
    assert failure["report"]["page"] == 2

    _add_scan(client)
    checkpoint = client.post("/api/checkpoint").get_json()["checkpoint"]
    assert checkpoint["busy"] == 1, "simulated failure must not release the WAL"

    # Same page, same rows, and paging still works.
    again = _page(client, token, 2).get_json()
    assert _ids(again) == _ids(page2)
    assert again["page"]["served_from"] == "wal-read-transaction"
    page3 = _page(client, token, 3).get_json()
    assert page3["page"]["page"] == 3

    events = again["report"]["events"]
    assert any(ev["kind"] == "release-fail" for ev in events)
    assert any(ev["kind"] == "page" for ev in events)


def test_retry_after_simulated_failure_succeeds(client):
    report = _open_report(client)
    token = report["token"]
    _add_scan(client)

    failed = client.post(
        f"/api/reports/{token}/release", json={"simulate_failure": True}
    ).get_json()
    assert failed["ok"] is False

    retried = client.post(f"/api/reports/{token}/release", json={}).get_json()
    assert retried["ok"] is True
    assert retried["checkpoint"]["busy"] == 0
    assert retried["checkpoint"]["after_bytes"] == 0


def test_close_discards_snapshot_and_new_report_sees_latest(client, app):
    report = _open_report(client)
    token = report["token"]
    total = report["page"]["total"]
    added = _add_scan(client)

    closed = client.post(f"/api/reports/{token}/close").get_json()
    assert closed["ok"] is True
    assert closed["report"]["status"] == "closed"
    assert closed["checkpoint"]["busy"] == 0
    assert closed["checkpoint"]["after_bytes"] == 0

    assert _page(client, token, 1).status_code == 410

    reopened = _open_report(client)
    assert reopened["page"]["total"] == total + 1
    assert added["id"] in _ids(reopened)
    assert reopened["page"]["served_from"] == "wal-read-transaction"


def test_correction_is_visible_only_after_reopen(client):
    report = _open_report(client)
    token = report["token"]
    target = report["page"]["rows"][0]

    corrected = client.post(
        f"/api/scans/{target['id']}",
        json={"location": "整改后的地点", "note": "对账更正"},
    ).get_json()
    assert corrected["ok"] is True
    assert corrected["changed"] is True
    assert corrected["scan"]["revision"] == target["revision"] + 1
    assert corrected["scan"]["location"] == "整改后的地点"

    # Snapshot rows still show the original values.
    same_page = _page(client, token, 1).get_json()
    old_row = next(r for r in same_page["page"]["rows"] if r["id"] == target["id"])
    assert old_row["location"] == target["location"]
    assert old_row["revision"] == target["revision"]

    client.post(f"/api/reports/{token}/close", json={})
    reopened = _open_report(client)
    new_row = next(r for r in reopened["page"]["rows"] if r["id"] == target["id"])
    assert new_row["location"] == "整改后的地点"
    assert new_row["revision"] == target["revision"] + 1


def test_oldest_first_order_and_pagination(client):
    report = _open_report(client, order="oldest", page_size=6)
    token = report["token"]
    first = _ids(report)
    second = _ids(_page(client, token, 2).get_json())
    first_rows = [(r["scanned_at"], r["id"]) for r in report["page"]["rows"]]
    second_rows = [(r["scanned_at"], r["id"]) for r in _page(client, token, 2).get_json()["page"]["rows"]]
    assert first_rows + second_rows == sorted(first_rows + second_rows)
    assert len(set(first + second)) == len(first) + len(second)
    assert report["page"]["row_order"] == "最早在前"

    last_page = client.get(
        f"/api/reports/{token}/pages/{report['page']['page_count']}"
    ).get_json()
    assert last_page["page"]["has_more"] is False
    over = client.get(f"/api/reports/{token}/pages/{report['page']['page_count'] + 1}")
    assert over.status_code == 400


def test_release_reports_raw_sqlite_result(client):
    report = _open_report(client)
    token = report["token"]
    _add_scan(client)
    released = client.post(f"/api/reports/{token}/release", json={}).get_json()
    checkpoint = released["checkpoint"]
    assert checkpoint["busy"] == 0
    assert checkpoint["log"] >= 0
    assert checkpoint["checkpointed"] >= 0
    assert checkpoint["before_bytes"] > 0
    assert checkpoint["after_bytes"] == 0
    assert checkpoint["journal_mode"] == "wal"
    # The maintenance API surfaces the same numbers the page prints.
    state = client.get("/api/state").get_json()
    assert state["last_checkpoint"]["busy"] == 0
    assert state["pinned_reports"] == []


def test_validation_errors(client):
    bad = client.post(
        "/api/scans",
        json={
            "waybill_no": "x",
            "scan_type": "揽收",
            "location": "网点",
            "scanned_at": "2026-11-29 18:00:00",
        },
    )
    assert bad.status_code == 400
    assert bad.get_json()["ok"] is False

    bad_type = client.post(
        "/api/scans",
        json={
            "waybill_no": "YD20261129009",
            "scan_type": "未知类型",
            "location": "网点",
            "scanned_at": "2026-11-29 18:00:00",
        },
    )
    assert bad_type.status_code == 400

    assert client.post("/api/reports", json={"page_size": 0}).status_code == 400
    assert client.post("/api/reports", json={"order": "sideways"}).status_code == 400
    assert client.get("/api/reports/nope/pages/1").status_code == 404


def test_external_connection_cannot_truncate_while_pinned(app, client):
    report = _open_report(client)
    token = report["token"]
    _add_scan(client)
    external = connect(app.config["TEST_DB_PATH"])
    try:
        row = external.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        assert row[0] == 1, "an external writer also sees the report's read lock"
    finally:
        external.close()

    client.post(f"/api/reports/{token}/release", json={})
    external = sqlite3.connect(app.config["TEST_DB_PATH"])
    try:
        assert external.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        rows = external.execute("SELECT COUNT(*) FROM scans").fetchone()[0]
        assert rows >= 24
    finally:
        external.close()
