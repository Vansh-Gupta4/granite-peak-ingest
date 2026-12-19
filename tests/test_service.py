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
    assert [r["inserted"] for r in first] == [4, 6] and [r["rejected"] for r in first] == [1, 0]
    assert all(r["inserted"] == 0 and r["updated"] == 0 for r in again)
    after = (golden_table(), client.get("/v1/status", headers=h).json()["counts"])
    assert after[0] == before[0]
    assert {k: v for k, v in after[1].items()} == before[1]  # rejects, review, golden: all unchanged


def test_reverse_arrival_order_gives_same_golden_table(client):
    h = login(client)
    load(client, h, base_pages())  # the merged pair spans both pages
    forward = golden_table()
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
    reversed_pages = [dict(p, data=list(reversed(p["data"]))) for p in reversed(base_pages())]
    load(client, h, reversed_pages)  # pages and the rows inside them both reversed
    assert golden_table() == forward


def test_concurrent_replays_are_safe():
    import threading
    threads = [threading.Thread(target=ingest.ingest_members, args=("tenant-a", p))
               for _ in range(4) for p in base_pages()]
    [t.start() for t in threads]
    [t.join() for t in threads]
    parallel = golden_table()
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
    for p in base_pages():
        ingest.ingest_members("tenant-a", p)
    assert parallel == golden_table() and len(parallel) == 9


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


def test_rejected_opt_out_applies_to_new_members_in_any_order(client):
    h = login(client)
    good = member("SYN-M-000001", "Ann", "Timely")
    bad = {"member_id": "SYN-M-000001", "first_name": "", "contact_prefs": {"do_not_contact": True}}
    first = load(client, h, [page([good, bad])])[0]  # same page, member not seen before
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True
    again = load(client, h, [page([good, bad])])[0]
    assert (first["inserted"], again["inserted"], again["updated"], again["unchanged"]) == (1, 0, 0, 1)
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
    load(client, h, [page([bad], n=1), page([good], n=2)])  # bad row arrives first
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
    tabbed = dict(bad, member_id="SYN-M-000001\t")  # same member, messy whitespace, earlier page
    load(client, h, [page([tabbed], n=1), page([good], n=2)])
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True
    blank = {"member_id": "SYN-M-000001", "first_name": "", "last_name": "x"}
    load(client, h, [page([member("SYN-M-000009", "Kim", "Known", phone="(555) 201-0009")], n=3),
                     page([bad | {"member_id": "SYN-M-000009"}, blank | {"member_id": "SYN-M-000009"}], n=4)])
    assert lookup(client, h, "SYN-M-000009").json()["do_not_contact"] is True  # second bad row can't undo the first


def test_bad_optional_field_is_quarantined_not_a_page_failure(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Timely")])])
    odd = member("SYN-M-000002", "Bo", "Oddtype")
    odd["care_manager"] = 123
    r = client.post("/v1/ingest/members", headers=h, json=page(
        [member("SYN-M-000001", "Ann", "Timely", dnc=True), odd], snapshot="2026-12-15"))
    assert r.status_code == 200 and r.json()["rejected"] == 1
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True
    reasons = client.get("/v1/status", headers=h).json()["rejects_by_reason"]
    assert reasons == {"members:bad_care_manager": 1}
    nul = member("SYN-M-000003", "Nu", "Llbyte", phone="(555) 201-0003", cm="Alpha\u0000A.")
    weird_year = member("SYN-M-000004", "Su", "Perscript", phone="(555) 201-0004", by="\u00b9\u2079\u2075\u2070")
    r = client.post("/v1/ingest/members", headers=h, json=page([nul, weird_year], snapshot="2026-12-16", n=2))
    assert r.status_code == 200 and (r.json()["inserted"], r.json()["rejected"]) == (1, 1)
    assert lookup(client, h, "SYN-M-000003").json()["care_manager"] == "AlphaA."
    assert lookup(client, h, "bad\u0000id").status_code == 422
    assert call_list(client, h, cm="Alpha\u0000").status_code == 422


def test_phone_consent_fails_closed(client):
    h = login(client)
    shapes = ["false", "N", 0, None, False]
    rows = [member(f"SYN-M-00010{i}", "Pat", f"Phone{chr(65 + i)}", phone=f"(555) 201-01{i:02d}",
                   prefs={"phone": v, "sms": False, "do_not_contact": False}) for i, v in enumerate(shapes)]
    rows.append(member("SYN-M-000109", "Pat", "Phonemissing", phone="(555) 201-0109", prefs={"do_not_contact": False}))
    load(client, h, [page(rows)])
    assert [lookup(client, h, r["member_id"]).json()["callable"] for r in rows] == [False] * 6
    for order in ((True, False), (False, True)):  # same snapshot disagrees: stricter wins either way
        with db.engine.begin() as conn:
            conn.execute(text("TRUNCATE " + ", ".join(db.TABLES)))
        load(client, h, [page([member("SYN-M-000001", "Ann", "Timely", cm=f"Alpha A.{i}" if i else "Alpha A.",
                                      prefs={"phone": ok, "do_not_contact": False})], n=i + 1)
                         for i, ok in enumerate(order)])
        assert lookup(client, h, "SYN-M-000001").json()["callable"] is False


def test_us_format_contact_time_still_suppresses(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Recentcall", last_contact="12/14/2026 10:00")])])
    assert call_list(client, h, as_of="2026-12-15").json()["count"] == 0
    assert call_list(client, h, as_of="2026-12-30").json()["count"] == 1


def test_retention_purge_only_touches_own_tenant(client):
    with db.engine.begin() as conn:
        conn.execute(text("INSERT INTO raw_pages (tenant, body_hash, kind, received_at, body) "
                          "VALUES ('tenant-b', 'old', 'members', now() - interval '100 days', '{}')"))
    load(client, login(client), base_pages())  # tenant-a ingests; its purge must leave tenant-b alone
    with db.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM raw_pages WHERE tenant='tenant-b'")).scalar() == 1


def test_oversized_body_is_refused_before_parsing(client):
    big = b'{"data": [' + b'"x",' * 600_000 + b'"x"]}'
    assert client.post("/v1/ingest/members", content=big, headers={"Content-Type": "application/json"}).status_code == 413


def test_member_without_usable_phone_is_not_callable(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Nophone", phone="n/a")])])
    assert lookup(client, h, "SYN-M-000001").json()["callable"] is False
    assert call_list(client, h).json()["count"] == 0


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
    assert status["counts"]["review_candidates"] == 2 and status["counts"]["split_candidates"] == 0
    pairs = {tuple(p) for p in status["review_pairs"]}
    assert tuple(sorted([bill["golden_id"], other_william["golden_id"]])) in pairs
    assert tuple(sorted([jane["golden_id"], john["golden_id"]])) in pairs


def test_changed_identity_inside_a_merge_goes_to_review(client):
    h = login(client)
    load(client, h, base_pages())
    moved = member("SYN-M-000001", "Bill", "Otherperson", by=1981, phone="(555) 201-0555")
    load(client, h, [page([moved], snapshot="2026-12-15", n=3)])
    status = client.get("/v1/status", headers=h).json()
    assert status["counts"]["split_candidates"] == 1  # never silently re-merged or left unflagged
    assert status["split_candidates"] == [lookup(client, h, "SYN-M-000002").json()["golden_id"]]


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
    load(client, h, [page([member("SYN-M-000020", "Eva", "Umlaut", phone="(555) 201-0020", cm="Engström K.")], n=3)])
    assert call_list(client, h, cm="ENGSTROM  k.").json()["count"] == 1
    from app import rules
    assert rules.cm_key("\u30ac\u30c8\u30a6") != rules.cm_key("\u30ab\u30c8\u30a6")  # only Latin accents fold
    assert client.get("/v1/status", headers=h).json()["care_managers"]["Engström K."] == 1


def test_claims_close_gaps_after_snapshot_only(client):
    h = login(client)
    load(client, h, base_pages())
    claims = {"data": [
        {"member_id": "SYN-M-000002", "code": "GSD", "service_date": "2026-12-10", "received_date": "Dec 12 2026"},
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
    assert client.post("/v1/session", json={"tenant": "tenant-a", "key": "wrong"}).status_code == 401
    # admin (Basic) credentials a browser may have cached cannot mint an API session
    assert client.post("/v1/session", headers=basic("tenant-a", "key-a")).status_code == 422
    odd_sig = {"Authorization": "Bearer dGVuYW50LWF8OTk5OTk5OTk5OQ==.\u00e9".encode("latin-1")}
    assert lookup(client, odd_sig, "x-1").status_code == 401  # non-ASCII signature: 401, not 500
    token = login(client)["Authorization"].split(" ")[1]
    payload, sig = token.split(".")
    forged = {"Authorization": "Bearer " + payload + "." + "0" * len(sig)}
    assert lookup(client, forged, "SYN-M-000001").status_code == 401
    import base64, hashlib, hmac
    from app import config
    expired_payload = "tenant-a|1000"
    expired = base64.urlsafe_b64encode(expired_payload.encode()).decode() + "." + hmac.new(
        config.APP_SECRET, expired_payload.encode(), hashlib.sha256).hexdigest()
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
    assert client.get("/v1/members/SYN-M-000001", headers=h).status_code == 404  # REST-style guess: not logged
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


def test_failed_ingest_is_visible_in_status(client, monkeypatch):
    h = login(client)

    def broken(*_):
        raise RuntimeError("simulated failure")
    monkeypatch.setattr(ingest, "recompute", broken)
    assert client.post("/v1/ingest/members", json=base_pages()[0], headers=h).status_code == 500
    monkeypatch.undo()
    status = client.get("/v1/status", headers=h).json()
    assert status["recent_runs"][0]["status"] == "failed" and status["counts"]["golden_records"] == 0


def test_health_and_admin(client):
    assert client.get("/", follow_redirects=False).headers["location"] == "/docs"
    schemes = client.get("/openapi.json").json()["components"]["securitySchemes"]
    assert {"HTTPBearer", "HTTPBasic"} <= set(schemes)
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code == 200
    assert client.get("/admin").status_code == 401
    h = login(client)
    load(client, h, base_pages())
    page_html = client.get("/admin", headers=basic("tenant-a", "key-a")).text
    assert "golden_records" in page_html and "Testperson" not in page_html
    assert "granite_golden_records 9" in client.get("/metrics", headers=basic("tenant-a", "key-a")).text


def v2(mid, given, family, phone="555-0101", status="granted", updated="2026-12-14T10:00:00Z", gaps=(("GSD", "open"),),
       tier=3, contact_at=None, outcome=None, cm="Alpha A.", by=1950):
    return {"member_key": mid, "name": {"given": given, "family": family}, "birth_year": by,
            "contact": {"phone": phone, "language": "en"}, "assigned_cm": cm, "risk_tier": tier,
            "care_gaps": [{"measure": m, "status": s} for m, s in gaps],
            "last_contact": {"at": contact_at, "outcome": outcome}, "consent": {"outreach": {"status": status}},
            "date_of_death": None, "record_updated_at": updated, "schema_version": 2}


def v2_page(records):
    return {"schema_version": 2, "page": 1, "next_page": None, "records": records}


def test_v2_lands_on_the_same_golden_records(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000001", "Ann", "Lee", phone="(804) 555-0101", last_contact="2026-11-01T10:00:00Z"),
                           member("SYN-M-000002", "Bob", "Ray", phone="(804) 555-0102")])])
    before = {m: lookup(client, h, m).json()["golden_id"] for m in ("SYN-M-000001", "SYN-M-000002")}
    # v2: same people, 7-digit phones, consent moved; Ann revoked, Bob's consent status missing
    r = client.post("/v1/ingest/members", headers=h, json=v2_page([
        v2("SYN-M-000001", "Ann", "Lee", status="revoked", contact_at="2026-10-01T10:00:00Z", outcome="left_voicemail"),
        v2("SYN-M-000002", "Bob", "Ray", phone="555-0102", status=None, gaps=(("GSD", "open"), ("EED", "closed")))]))
    assert r.status_code == 200 and r.json()["updated"] == 2
    ann, bob = lookup(client, h, "SYN-M-000001").json(), lookup(client, h, "SYN-M-000002").json()
    assert {"SYN-M-000001": ann["golden_id"], "SYN-M-000002": bob["golden_id"]} == before  # no re-keying, no split
    assert ann["do_not_contact"] is True and ann["callable"] is False
    assert bob["callable"] is False  # unknown v2 consent fails closed
    assert ann["last_contact_at"].startswith("2026-11-01")  # an older v2 contact doesn't rewind history
    status = client.get("/v1/status", headers=h).json()
    assert status["counts"]["split_candidates"] == 0 and status["counts"]["v2_source_records"] == 2
    assert status["v1_v2_mismatches_by_field"]["dnc"] == 2  # Ann revoked, Bob unknown (fails closed)
    # replaying v2 is a no-op; a late v1 resend of an older snapshot changes nothing
    again = client.post("/v1/ingest/members", headers=h, json=v2_page([
        v2("SYN-M-000001", "Ann", "Lee", status="revoked", contact_at="2026-10-01T10:00:00Z", outcome="left_voicemail")]))
    assert again.json()["updated"] == 0 and again.json()["inserted"] == 0
    load(client, h, [page([member("SYN-M-000001", "Ann", "Lee", phone="(804) 555-0101")])])
    assert lookup(client, h, "SYN-M-000001").json()["do_not_contact"] is True


def test_v2_switch_and_bad_v2_rows(client, monkeypatch):
    h = login(client)
    r = client.post("/v1/ingest/members", headers=h, json=v2_page([
        v2("SYN-M-000003", "Cy", "Moe", updated=None), v2("SYN-M-000004", "Di", "Fox", tier="high")]))
    assert r.json()["inserted"] == 1 and r.json()["rejected"] == 1  # no event time -> dead letter
    monkeypatch.setattr(ingest.config, "ACCEPTED_SCHEMAS", {1})  # rollback: refuse v2, keep v1
    assert client.post("/v1/ingest/members", headers=h, json=v2_page([v2("SYN-M-000005", "Ed", "Po")])).status_code == 400
    assert client.post("/v1/ingest/members", headers=h, json=page([member("SYN-M-000006", "Fay", "Wu")])).status_code == 200


def test_v2_key_reused_for_another_person_is_held(client):
    h = login(client)
    load(client, h, [page([member("SYN-M-000007", "Gus", "Lin", by=1972, phone="(804) 555-0107")])])
    golden = lookup(client, h, "SYN-M-000007").json()
    r = client.post("/v1/ingest/members", headers=h, json=v2_page([
        v2("SYN-M-000007", "Rosa", "Delgado", by=1951, phone="555-0141", status="revoked")]))
    assert r.json()["rejected"] == 1 and r.json()["updated"] == 0
    after = lookup(client, h, "SYN-M-000007").json()
    assert after["golden_id"] == golden["golden_id"] and after["last_name"] == golden["last_name"] == "Lin"  # identity untouched
    assert after["do_not_contact"] is True  # either version saying do-not-contact wins
    assert [(x["reason"], x["do_not_contact_applied"]) for x in after["holds"]] == [
        ("identity_conflict_across_versions", True)]  # visible, so the member doesn't just vanish
    s = client.get("/v1/status", headers=h).json()
    assert s["rejects_by_reason"] == {"members:identity_conflict_across_versions": 1}
    assert s["v1_v2_mismatches_by_field"]["last_norm"] == 1
    assert s["counts"]["identity_holds_open"] == 1 and s["counts"]["oldest_identity_hold_days"] == 0
