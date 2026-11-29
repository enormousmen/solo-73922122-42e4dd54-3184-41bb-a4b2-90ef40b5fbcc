"""Behaviour of the two-connection reader pool and shared read transactions.

Covers:

* reports of the same data version share one reader connection/transaction;
* a new version needs another connection and the third version is rejected
  while both connections are busy;
* same-version reports keep attaching even when both connections are busy;
* failed opens never occupy a connection slot;
* releasing/closing one report only removes that report and the connection is
  closed only when the last report leaves;
* released reports keep paging their original snapshot;
* the writer never waits for a report's full-table read;
* concurrent opens under threads never exceed the connection limit.
"""

from __future__ import annotations

import threading
import time

import pytest

from app.db import connect
from app.reports import DEFAULT_MAX_READER_CONNECTIONS, ReaderSlot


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
    return client.get(f"/api/reports/{token}/pages/{number}").get_json()


def _ids(payload):
    return [row["id"] for row in payload["page"]["rows"]]


def _registry(app):
    return app.extensions["waybill_reports"]


# --------------------------------------------------------------- sharing


def test_same_version_reports_share_one_reader_connection(client, app):
    registry = _registry(app)
    first = _open_report(client)
    second = _open_report(client, order="oldest", page_size=3)
    third = _open_report(client)

    usage = registry.reader_usage()
    assert usage["max_connections"] == DEFAULT_MAX_READER_CONNECTIONS
    assert usage["used_connections"] == 1
    assert usage["slots"][0]["reports"] == 3

    tokens = [first["token"], second["token"], third["token"]]
    reports = [registry.get(t) for t in tokens]
    assert {r.slot_id for r in reports} == {1}
    assert {r.data_version for r in reports} == {0}
    # The first report opened the connection; the others reused it.
    assert reports[0].connection_shared_at_open is False
    assert reports[1].connection_shared_at_open is True
    assert reports[2].connection_shared_at_open is True
    # Each report still sorts and pages independently.
    assert first["page"]["order"] == "newest"
    assert second["page"]["order"] == "oldest"
    assert first["page"]["page_size"] == 5
    assert second["page"]["page_size"] == 3
    for payload in (first, second, third):
        assert payload["page"]["served_from"] == "wal-read-transaction"

    state = client.get("/api/state").get_json()
    assert state["reader_connections_used"] == 1
    assert state["reader_connections_max"] == 2
    assert state["reader_pool"]["slots"][0]["reports"] == 3


def test_new_version_uses_second_connection_and_third_is_rejected(client, app):
    registry = _registry(app)
    v0_a = _open_report(client)
    _open_report(client)
    assert registry.reader_usage()["used_connections"] == 1

    _add_scan(client, waybill="YD20261129007")
    v1 = _open_report(client)
    usage = registry.reader_usage()
    assert usage["used_connections"] == 2
    assert {s["data_version"] for s in usage["slots"]} == {0, 1}
    assert v1["report"]["data_version"] == 1

    # Both connections are busy, but the current version (v1) already owns a
    # connection: another same-version report attaches to it, no third slot.
    v1_again = _open_report(client, page_size=4)
    assert v1_again["report"]["data_version"] == 1
    assert registry.reader_usage()["used_connections"] == 2
    slot_v1 = next(s for s in registry.reader_usage()["slots"] if s["data_version"] == 1)
    assert slot_v1["reports"] == 2

    # Another commit creates version 2, which has no slot yet -> the third
    # connection request is refused while both connections are busy.
    _add_scan(client, waybill="YD20261129008", scanned_at="2026-11-29 18:10:00")
    refused = client.post("/api/reports", json={})
    assert refused.status_code == 409
    body = refused.get_json()
    assert body["ok"] is False
    assert "读连接" in body["error"]
    # Refusal changes nothing: still exactly two connections occupied.
    assert registry.reader_usage()["used_connections"] == 2

    # Existing reports keep paging their own snapshots independently.
    assert _page(client, v0_a["token"], 1)["page"]["served_from"] == "wal-read-transaction"
    assert _page(client, v1["token"], 1)["report"]["data_version"] == 1


def test_reopen_after_freeing_connection_succeeds(client, app):
    registry = _registry(app)
    r0 = _open_report(client)
    _add_scan(client, waybill="YD20261129007")
    r1 = _open_report(client)
    _add_scan(client, waybill="YD20261129008", scanned_at="2026-11-29 18:10:00")
    assert client.post("/api/reports", json={}).status_code == 409

    # Releasing the version-1 report frees one connection (it is the last
    # report on that slot), so the new version can open now.
    released = client.post(f"/api/reports/{r1['token']}/release", json={}).get_json()
    assert released["ok"] is True
    assert registry.reader_usage()["used_connections"] == 1

    r2 = _open_report(client)
    assert r2["report"]["data_version"] == 2
    assert registry.reader_usage()["used_connections"] == 2

    # The old version-0 report still pages through its own snapshot.
    assert _page(client, r0["token"], 1)["page"]["served_from"] == "wal-read-transaction"


# ----------------------------------------------------- release / close rules


def test_releasing_one_report_keeps_shared_transaction_alive(client, app):
    registry = _registry(app)
    first = _open_report(client)
    second = _open_report(client)
    third = _open_report(client)
    assert registry.reader_usage()["slots"][0]["reports"] == 3

    _add_scan(client)
    assert client.post("/api/checkpoint").get_json()["checkpoint"]["busy"] == 1

    # Releasing one report removes only that report; the connection stays open.
    res = client.post(f"/api/reports/{second['token']}/release", json={}).get_json()
    assert res["ok"] is True
    usage = registry.reader_usage()
    assert usage["used_connections"] == 1
    assert usage["slots"][0]["reports"] == 2
    # WAL is still pinned by the other two reports.
    assert client.post("/api/checkpoint").get_json()["checkpoint"]["busy"] == 1

    # The released report keeps paging its original in-memory snapshot.
    released_page = _page(client, second["token"], 1)
    assert released_page["page"]["served_from"] == "memory-snapshot"
    assert released_page["report"]["status"] == "released"

    # The remaining reports still use the live shared transaction.
    assert _page(client, first["token"], 1)["page"]["served_from"] == "wal-read-transaction"

    # Close the second remaining report; the last one still holds the slot.
    client.post(f"/api/reports/{third['token']}/close", json={})
    assert registry.reader_usage()["used_connections"] == 1
    assert registry.reader_usage()["slots"][0]["reports"] == 1

    # When the last report leaves, the transaction ends and truncate succeeds.
    final = client.post(f"/api/reports/{first['token']}/release", json={}).get_json()
    assert final["checkpoint"]["busy"] == 0
    assert final["checkpoint"]["after_bytes"] == 0
    assert registry.reader_usage()["used_connections"] == 0


def test_released_report_keeps_snapshot_after_slot_closed(client):
    first = _open_report(client)
    second = _open_report(client)
    total = first["page"]["total"]
    added = _add_scan(client)

    # Close both: the shared connection goes away with the last report.
    client.post(f"/api/reports/{first['token']}/close", json={})
    client.post(f"/api/reports/{second['token']}/release", json={})

    # The released report still pages its old snapshot and cannot see the row
    # added after it was opened.
    page = _page(client, second["token"], 1)
    assert page["page"]["served_from"] == "memory-snapshot"
    assert added["id"] not in _ids(page)
    all_ids: list[int] = []
    page_no = 1
    while True:
        payload = client.get(f"/api/reports/{second['token']}/pages/{page_no}").get_json()
        all_ids.extend(_ids(payload))
        if not payload["page"]["has_more"]:
            break
        page_no += 1
    assert len(all_ids) == total
    assert added["id"] not in all_ids


def test_expired_report_leaves_shared_transaction(client, app):
    registry = _registry(app)
    keep = _open_report(client)
    short = _open_report(client, page_size=4)
    # Force expiry on one report only.
    expiring = registry.get(short["token"])
    expiring.ttl_seconds = 1
    expiring.last_access_mono -= 10
    assert expiring.is_expired

    reaped = registry.reap_expired()
    assert reaped == 1
    usage = registry.reader_usage()
    assert usage["used_connections"] == 1
    assert usage["slots"][0]["reports"] == 1
    # The surviving report is unaffected and still live.
    assert _page(client, keep["token"], 1)["page"]["served_from"] == "wal-read-transaction"


# ----------------------------------------------------------- failure paths


def test_failed_open_does_not_consume_connection(client, app, monkeypatch):
    registry = _registry(app)
    assert registry.reader_usage()["used_connections"] == 0

    # Fail the heavy read *after* the connection/transaction already started,
    # proving the claim is returned even when materialisation fails.
    def boom(self, sql, params=()):
        raise RuntimeError("snapshot materialisation exploded")

    monkeypatch.setattr(ReaderSlot, "query_all", boom)
    with pytest.raises(RuntimeError):
        registry.create()
    monkeypatch.undo()

    # The claim must have been returned: no slot, no connection occupied.
    assert registry.reader_usage()["used_connections"] == 0
    assert registry.reader_usage()["slots"] == []

    # And a subsequent open works normally.
    ok = _open_report(client)
    assert ok["page"]["served_from"] == "wal-read-transaction"
    assert registry.reader_usage()["used_connections"] == 1


def test_open_table_failure_leaves_no_slot(client, app, monkeypatch):
    registry = _registry(app)

    class BrokenReaderSlot:
        def __init__(self, db_path, expected_version, slot_id):
            raise OSError("cannot open database file")

        def close(self):
            pass

    monkeypatch.setattr("app.reports.ReaderSlot", BrokenReaderSlot)
    with pytest.raises(OSError):
        registry.create()
    assert registry.reader_usage()["used_connections"] == 0
    assert registry.reader_usage()["slots"] == []


def test_connect_failure_does_not_leak_slot(client, app, monkeypatch):
    import app.reports as reports_module

    def broken_connect(db_path, *args, **kwargs):
        raise sqlite3_open_error("unable to open database file")

    class sqlite3_open_error(Exception):
        pass

    monkeypatch.setattr(reports_module, "connect", broken_connect)
    registry = _registry(app)
    with pytest.raises(sqlite3_open_error):
        registry.create()
    # No half-initialised slot, no occupied connection.
    assert registry.reader_usage()["used_connections"] == 0
    assert registry.reader_usage()["slots"] == []


# -------------------------------------------------- writer / reader isolation


def test_writer_does_not_wait_for_full_table_read(app):
    registry = _registry(app)
    client = app.test_client()
    report = _open_report(client)
    token = report["token"]

    # Hold the pooled reader inside a page query while a write commits on the
    # independent writer connection.  The write must not queue behind the read.
    entered = threading.Event()
    release = threading.Event()
    original_query_all = ReaderSlot.query_all

    def slow_query_all(self, sql, params=()):
        if "ORDER BY" in sql:
            entered.set()
            release.wait(timeout=3)
        return original_query_all(self, sql, params)

    ReaderSlot.query_all = slow_query_all
    try:
        def reader():
            client.get(f"/api/reports/{token}/pages/2")

        t = threading.Thread(target=reader)
        t.start()
        assert entered.wait(1), "reader never entered the pooled query"
        begin = time.monotonic()
        added = _add_scan(
            client, waybill="YD20261129009", scanned_at="2026-11-29 19:00:00"
        )
        elapsed = time.monotonic() - begin
        release.set()
        t.join(timeout=3)
    finally:
        ReaderSlot.query_all = original_query_all

    assert added["id"] > 0
    assert elapsed < 1.0
    # The open report's snapshot still excludes the row committed mid-read.
    assert added["id"] not in _ids(_page(client, token, 1))


# ------------------------------------------------------------- concurrency


def test_concurrent_same_version_open_shares_single_connection(app):
    registry = _registry(app)
    client = app.test_client()
    results: list[str] = []
    lock = threading.Lock()

    def worker():
        local = app.test_client()
        resp = local.post("/api/reports", json={"page_size": 5})
        assert resp.status_code == 201, resp.get_json()
        with lock:
            results.append(resp.get_json()["token"])
        local.get(f"/api/reports/{resp.get_json()['token']}/pages/1")

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert len(results) == 6
    usage = registry.reader_usage()
    # All opens race against the same committed version: one shared connection.
    assert usage["used_connections"] == 1
    assert usage["slots"][0]["reports"] == 6
    assert all(slot["pending"] == 0 for slot in usage["slots"])
    assert {registry.get(t).slot_id for t in results} == {1}
    open_reports = [r for r in registry.list_reports() if r["status"] == "open"]
    assert len(open_reports) == 6

    # With a committed write in the WAL, the shared read transaction really
    # pins it for an external checkpoint attempt.
    _add_scan(client)
    external = connect(app.config["DB_PATH"])
    try:
        row = external.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        assert row[0] == 1
    finally:
        external.close()


def test_mixed_concurrent_open_and_release_stays_consistent(app):
    registry = _registry(app)
    client = app.test_client()
    seed_tokens: list[str] = []
    seed_tokens.append(_open_report(client)["token"])
    _add_scan(client)
    seed_tokens.append(_open_report(client)["token"])
    assert registry.reader_usage()["used_connections"] == 2

    def releaser():
        client.post(f"/api/reports/{seed_tokens[1]}/release", json={})

    def opener():
        local = app.test_client()
        resp = local.post("/api/reports", json={})
        # Either rejected (409, raced the release) or accepted on the freed slot.
        assert resp.status_code in (201, 409)

    threads = [threading.Thread(target=releaser)]
    threads += [threading.Thread(target=opener) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    usage = registry.reader_usage()
    assert usage["used_connections"] <= 2
    for slot in usage["slots"]:
        assert slot["reports"] >= 1
        assert slot["pending"] == 0


# ------------------------------------------------------------- edge cases


def test_concurrent_release_and_close_detaches_once(client, app):
    registry = _registry(app)
    first = _open_report(client)
    target = _open_report(client)
    token = target["token"]
    assert registry.reader_usage()["slots"][0]["reports"] == 2

    errors: list[Exception] = []

    def do_release():
        try:
            client.post(f"/api/reports/{token}/release", json={})
        except Exception as exc:  # pragma: no cover - recorded for diagnosis
            errors.append(exc)

    def do_close():
        try:
            client.post(f"/api/reports/{token}/close", json={})
        except Exception as exc:  # pragma: no cover - recorded for diagnosis
            errors.append(exc)

    threads = [threading.Thread(target=do_release), threading.Thread(target=do_close)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert errors == []
    # The target detached exactly once; the other report still holds the slot.
    usage = registry.reader_usage()
    assert usage["used_connections"] == 1
    assert usage["slots"][0]["reports"] == 1
    target_report = registry.get(token)
    assert target_report.status in ("released", "closed")
    assert target_report.slot is None
    # The untouched report keeps paging through the live transaction.
    assert _page(client, first["token"], 1)["page"]["served_from"] == "wal-read-transaction"


def test_released_report_still_pages_after_peer_closes_slot(client, app):
    registry = _registry(app)
    keeper = _open_report(client)
    released = _open_report(client, page_size=4)
    token = released["token"]
    total = released["page"]["total"]
    added = _add_scan(client)

    # Release one report (slot stays open via the keeper), then close the
    # keeper so the shared connection ends.  The released report's snapshot
    # paging must survive the connection closing underneath it.
    client.post(f"/api/reports/{token}/release", json={})
    client.post(f"/api/reports/{keeper['token']}/close", json={})
    assert registry.reader_usage()["used_connections"] == 0

    payload = _page(client, token, 1)
    assert payload["page"]["served_from"] == "memory-snapshot"
    assert added["id"] not in _ids(payload)
    assert payload["page"]["total"] == total
    # All pages remain readable from the in-memory snapshot.
    page_no, all_ids = 1, []
    while True:
        payload = client.get(f"/api/reports/{token}/pages/{page_no}").get_json()
        all_ids.extend(_ids(payload))
        if not payload["page"]["has_more"]:
            break
        page_no += 1
    assert len(all_ids) == total


def test_version_bumped_inside_write_transaction(client, app):
    store = app.extensions["waybill_store"]
    before = store.data_version()
    _add_scan(client)
    assert store.data_version() == before + 1

    target = _open_report(client)["page"]["rows"][0]
    corrected = client.post(
        f"/api/scans/{target['id']}", json={"location": "整改地点", "note": "更正"}
    ).get_json()
    assert corrected["ok"] is True
    assert store.data_version() == before + 2

    # A no-op correction does not bump the version (no new commit content).
    same = client.post(f"/api/scans/{target['id']}", json={"location": "整改地点"}).get_json()
    assert same["changed"] is False
    assert store.data_version() == before + 2


def test_independent_sorting_and_paging_per_shared_report(client, app):
    newest = _open_report(client, order="newest", page_size=5)
    oldest = _open_report(client, order="oldest", page_size=7)
    # Same connection, but each report keeps its own ordering and page size.
    assert newest["report"]["slot_id"] == oldest["report"]["slot_id"]

    def keys(payload):
        return [(r["scanned_at"], r["id"]) for r in payload["page"]["rows"]]

    n_keys = keys(newest)
    o_keys = keys(oldest)
    assert n_keys == sorted(n_keys, reverse=True)
    assert o_keys == sorted(o_keys)
    assert len(o_keys) == 7

    n2 = _page(client, newest["token"], 2)
    o2 = _page(client, oldest["token"], 2)
    assert n2["page"]["page"] == 2 and n2["page"]["page_size"] == 5
    assert o2["page"]["page"] == 2 and o2["page"]["page_size"] == 7
    # Each report tracks its own page position independently.
    n_again = client.get(f"/api/reports/{newest['token']}").get_json()
    o_again = client.get(f"/api/reports/{oldest['token']}").get_json()
    assert n_again["report"]["page"] == 2
    assert o_again["report"]["page"] == 2
    # Moving only the oldest report leaves the newest one on page 2.
    client.get(f"/api/reports/{oldest['token']}/pages/1")
    n_final = client.get(f"/api/reports/{newest['token']}").get_json()
    o_final = client.get(f"/api/reports/{oldest['token']}").get_json()
    assert n_final["report"]["page"] == 2
    assert o_final["report"]["page"] == 1
