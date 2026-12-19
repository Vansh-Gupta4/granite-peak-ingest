import io
import json
import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

from app import db, ingest
from conftest import SNAP, base_pages, basic, load, login, member, page

TODAY = datetime.now(timezone.utc).date().isoformat()


def golden_table():
    with db.engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(
            "SELECT * FROM golden_members ORDER BY golden_id")).mappings()]


def lookup(client, h, ident):
    return client.post("/v1/members/lookup", json={"id": ident}, headers=h)


def call_list(client, h, cm="Alpha A.", as_of=TODAY):
    return client.get("/v1/call-list", params={"care_manager": cm, "as_of": as_of}, headers=h)


def test_replay_changes_nothing(client):
    h = login(client)
    first = load(client, h, base_pages())
    before = (golden_table(), client.get("/v1/status", headers=h).json()["counts"])
    again = load(client, h, base_pages())
    assert [r["inserted"] for r in first] == [5, 5] and [r["rejected"] for r in first] == [1, 0]
    assert all(r["inserted"] == 0 and r["updated"] == 0 for r in again)
    after = (golden_table(), client.get("/v1/status", headers=h).json()["counts"])
    assert after[0] == before[0]
    assert {k: v for k, v in after[1].items()} == before[1]  # rejects, review, golden: all unchanged


def test_reverse_arrival_order_gives_same_golden_table(client):
    h = login(client)
    load(client, h, base_pages())
    forward = golden_table()
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
    load(client, h, list(reversed(base_pages())))
    assert golden_table() == forward


def test_older_snapshot_cannot_overwrite_newer(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Timely", cm="Alpha A.")], snapshot="2026-12-09")])
    load(client, h, [page([member("SYN-M-000001", "Ann", "Timely", cm="Stale S.")], snapshot="2026-12-01")])
    assert lookup(client, h, "SYN-M-000001").json()["care_manager"] == "Alpha A."
    load(client, h, [page([member("SYN-M-000001", "Ann", "Timely", cm="Newer N.")], snapshot="2026-12-15")])
    assert lookup(client, h, "SYN-M-000001").json()["care_manager"] == "Newer N."


def test_same_time_opt_out_and_death_win_in_any_order(client):
    h = login(client)
    callable_ = page([member("SYN-M-000001", "Ann", "Timely")])
    opted = page([member("SYN-M-000001", "Ann", "Timely", dnc=True)])
    dead = page([member("SYN-M-000001", "Ann", "Timely", deceased="11/07/2026")])
    for order in ([callable_, opted], [opted, callable_], [callable_, dead, callable_]):
        with db.engine.begin() as conn:
            conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
        load(client, h, order)
        view = lookup(client, h, "SYN-M-000001").json()
        assert view["callable"] is False and (view["do_not_contact"] or view["deceased"])


def test_rejected_row_still_applies_explicit_safety_signal(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Timely")])])
    blank = {"member_id": "SYN-M-000001", "first_name": ""}  # no signal: must not opt anyone out
    load(client, h, [page([blank], n=2)])
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is False
    bad = {"member_id": "SYN-M-000001", "first_name": "", "contact_prefs": {"do_not_contact": "Y"}}
    load(client, h, [page([bad], n=3)])
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True


def test_merge_rules(client):
    h = login(client)
    load(client, h, base_pages())
    bill = lookup(client, h, "SYN-M-000001").json()
    assert bill["member_ids"] == ["SYN-M-000001", "SYN-M-000002"]  # nickname + '+1' phone format merge
    assert bill["open_gaps"] == ["EED", "GSD"] and bill["merge"]["rule"] == "lowest_member_id"
    assert bill["care_manager"] == "Alpha A."  # deterministic survivor, not a coin flip
    other_william = lookup(client, h, "SYN-M-000003").json()
    jane, john = lookup(client, h, "SYN-M-000004").json(), lookup(client, h, "SYN-M-000005").json()
    assert other_william["golden_id"] != bill["golden_id"] and jane["golden_id"] != john["golden_id"]
    status = client.get("/v1/status", headers=h).json()
    assert status["counts"]["golden_records"] == 9 and status["counts"]["merged_clusters"] == 1
    pairs = {tuple(p) for p in status["review_pairs"]}
    assert tuple(sorted([bill["golden_id"], other_william["golden_id"]])) in pairs
    assert tuple(sorted([jane["golden_id"], john["golden_id"]])) in pairs


def test_opted_out_deceased_and_unknown_consent_never_listed(client):
    h = login(client)
    load(client, h, base_pages())
    for mid in ("SYN-M-000006", "SYN-M-000007", "SYN-M-000008"):
        assert lookup(client, h, mid).json()["callable"] is False
    listed = {m["golden_id"] for cm in ("Alpha A.", "Beta B.") for m in call_list(client, h, cm).json().get("members", [])}
    for mid in ("SYN-M-000006", "SYN-M-000007", "SYN-M-000008"):
        assert lookup(client, h, mid).json()["golden_id"] not in listed
    lou = next(m for m in call_list(client, h).json()["members"] if m["last_name"] == "Lowscore")
    assert "shared_phone_with_suppressed" in lou["flags"]  # shares a phone with a deceased member


def test_call_list_ranking_and_care_manager_matching(client):
    h = login(client)
    load(client, h, base_pages())
    listed = call_list(client, h).json()["members"]
    scores = [m["score"] for m in listed]
    assert listed[0]["last_name"] == "Recent" and scores[0] == 3 + 1 + 1 + 2 + 2  # GSD+EED+BCS-E, 2 extra, High
    assert scores == sorted(scores, reverse=True)
    assert call_list(client, h, cm="  alpha a. ").status_code == 200
    assert call_list(client, h, cm="Nobody N.").status_code == 404


def test_claims_close_gaps_after_snapshot_only(client):
    h = login(client)
    load(client, h, base_pages())
    claims = {"data": [
        {"member_id": "SYN-M-000002", "code": "GSD", "service_date": "2026-12-10", "received_date": "2026-12-12"},
        {"member_id": "SYN-M-000009", "code": "EED", "service_date": SNAP, "received_date": "2026-12-12"},
        {"member_id": "SYN-M-000009", "code": "A1C-LAB", "service_date": "2026-12-11", "note": "informational"},
        {"member_id": "SYN-M-000077", "code": "BCS-E", "service_date": "2026-12-11"},  # orphan for now
        {"member_id": "SYN-M-000009", "code": "GSD", "service_date": "not a date"},
    ]}
    r = client.post("/v1/ingest/claims", json=claims, headers=h).json()
    assert (r["inserted"], r["rejected"]) == (4, 1)
    bill = lookup(client, h, "SYN-M-000001").json()  # claim on the merged twin closes the golden gap
    assert bill["open_gaps"] == ["EED"] and bill["closed_gaps"] == ["GSD"]
    assert lookup(client, h, "SYN-M-000009").json()["open_gaps"] == ["BCS-E", "EED", "GSD"]
    assert client.post("/v1/ingest/claims", json=claims, headers=h).json()["inserted"] == 0
    assert client.get("/v1/status", headers=h).json()["counts"]["orphan_claims"] == 1
    load(client, h, [page([member("SYN-M-000077", "Orla", "Orphan", phone="(555) 201-0077", gaps=("BCS-E",))], n=3)])
    assert lookup(client, h, "SYN-M-000077").json()["open_gaps"] == []
    assert client.get("/v1/status", headers=h).json()["counts"]["orphan_claims"] == 0


def test_tenants_cannot_see_each_other(client):
    a, b = login(client, "tenant-a"), login(client, "tenant-b")
    load(client, a, base_pages())
    gid = lookup(client, a, "SYN-M-000001").json()["golden_id"]
    assert lookup(client, b, "SYN-M-000001").status_code == 404
    assert lookup(client, b, gid).status_code == 404
    assert client.post("/v1/members/search", json={"last_name": "Testperson"}, headers=b).json()["count"] == 0
    assert call_list(client, b).status_code == 404
    assert client.post("/v1/outcomes", json={"id": gid, "outcome": "reached"}, headers=b).status_code == 404
    assert client.get("/v1/status", headers=b).json()["counts"]["golden_records"] == 0
    assert "Testperson" not in client.get("/admin", headers=basic("tenant-b", "key-b")).text


def test_auth_and_session_expiry(client):
    assert lookup(client, {}, "SYN-M-000001").status_code == 401
    assert client.post("/v1/session", headers=basic("tenant-a", "wrong")).status_code == 401
    token = login(client)["Authorization"].split(" ")[1]
    payload, sig = token.split(".")
    forged = {"Authorization": "Bearer " + payload + "." + "0" * len(sig)}
    assert lookup(client, forged, "SYN-M-000001").status_code == 401
    import base64, hashlib, hmac
    expired_payload = "tenant-a|1000"
    expired = base64.urlsafe_b64encode(expired_payload.encode()).decode() + "." + hmac.new(
        b"test-secret", expired_payload.encode(), hashlib.sha256).hexdigest()
    assert lookup(client, {"Authorization": "Bearer " + expired}, "SYN-M-000001").status_code == 401


def test_outcomes_suppress_and_opt_out(client):
    h = login(client)
    load(client, h, base_pages())
    gid = lookup(client, h, "SYN-M-000009").json()["golden_id"]
    assert gid in [m["golden_id"] for m in call_list(client, h).json()["members"]]
    assert client.post("/v1/outcomes", json={"id": gid, "outcome": "no_answer"}, headers=h).status_code == 201
    assert gid not in [m["golden_id"] for m in call_list(client, h).json()["members"]]
    future = (datetime.now(timezone.utc) + timedelta(days=2)).isoformat()
    assert client.post("/v1/outcomes", json={"id": gid, "outcome": "reached", "at": future}, headers=h).status_code == 422
    client.post("/v1/outcomes", json={"id": "SYN-M-000004", "outcome": "opted_out"}, headers=h)
    assert lookup(client, h, "SYN-M-000004").json()["do_not_contact"] is True


def test_logs_and_errors_carry_no_phi(client, monkeypatch):
    from app.api import JsonFormatter, log
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(JsonFormatter())
    log.addHandler(handler)
    h = login(client)
    load(client, h, base_pages())
    lookup(client, h, "SYN-M-000001")
    client.post("/v1/members/search", json={"last_name": "Testperson"}, headers=h)
    bad = client.post("/v1/members/lookup", json={"id": {"name": "Testperson"}}, headers=h)
    assert bad.status_code == 422 and "Testperson" not in bad.text

    def explode(*_):
        with db.engine.connect() as conn:  # Postgres quotes the bad value in its message
            conn.execute(text("SELECT CAST(:v AS int)"), {"v": "Testperson 555-201-0001"})
    monkeypatch.setattr(ingest, "ingest_members", explode)
    boom = client.post("/v1/ingest/members", json=base_pages()[0], headers=h)
    assert boom.status_code == 500 and "Testperson" not in boom.text
    log.removeHandler(handler)
    out = buf.getvalue()
    assert out and all(json.loads(line) for line in out.splitlines())
    for secret in ("Testperson", "SYN-M-", "201-0001", "5552010001", "Bill"):
        assert secret not in out, secret


def test_health_and_admin(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code == 200
    assert client.get("/admin").status_code == 401
    h = login(client)
    load(client, h, base_pages())
    page_html = client.get("/admin", headers=basic("tenant-a", "key-a")).text
    assert "golden_records" in page_html and "Testperson" not in page_html
    assert "granite_golden_records 9" in client.get("/metrics", headers=basic("tenant-a", "key-a")).text
