"""Ingest pages and claims; recompute only the golden records a write touched."""
import hashlib
import json
from datetime import date

from sqlalchemy import text

from . import config, rules
from .db import engine, lock_tenant

MEMBER_COLS = ("event_time", "content_hash", "first_name", "last_name", "first_canon", "last_norm",
               "birth_year", "phone10", "language", "care_manager", "risk_level", "open_gaps",
               "last_contact_at", "last_contact_outcome", "phone_ok", "dnc", "consent_unknown",
               "deceased_date", "match_key")
GOLDEN_COLS = ("member_ids", "survivor_member_id", "survivor_rule", "first_name", "last_name",
               "birth_year", "phone10", "language", "care_manager", "cm_key", "risk_level",
               "open_gaps", "closed_gaps", "gap_snapshot", "last_contact_at", "last_contact_outcome",
               "dnc", "deceased", "phone_ok", "consent_unknown", "score")


class BadPage(ValueError):
    """The page envelope itself is unusable (nothing is written)."""


def _hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()


def _start_run(conn, tenant, kind, source, body, snapshot, page, rows_in):
    body_hash = _hash(body)
    stored = conn.execute(text(
        "INSERT INTO raw_pages (tenant, body_hash, kind, body) VALUES (:t, :h, :k, CAST(:b AS jsonb)) "
        "ON CONFLICT DO NOTHING"), {"t": tenant, "h": body_hash, "k": kind, "b": json.dumps(body)}).rowcount
    run_id = conn.execute(text(
        "INSERT INTO ingest_runs (tenant, kind, source, snapshot_date, page, body_hash, replay, status, rows_in) "
        "VALUES (:t, :k, :s, :d, :p, :h, :r, 'running', :n) RETURNING run_id"),
        {"t": tenant, "k": kind, "s": source, "d": snapshot, "p": page, "h": body_hash,
         "r": stored == 0, "n": rows_in}).scalar_one()
    return run_id


def _reject(conn, tenant, kind, run_id, row, reason):
    conn.execute(text(
        "INSERT INTO rejects (tenant, row_hash, kind, reason, first_run, last_run, row_data) "
        "VALUES (:t, :h, :k, :r, :run, :run, CAST(:d AS jsonb)) "
        "ON CONFLICT (tenant, row_hash) DO UPDATE SET last_run = EXCLUDED.last_run"),
        {"t": tenant, "h": _hash(row), "k": kind, "r": reason, "run": run_id, "d": json.dumps(row, default=str)})


def _finish_run(conn, run_id, counts):
    conn.execute(text(
        "UPDATE ingest_runs SET status='done', inserted=:inserted, updated=:updated, "
        "unchanged=:unchanged, rejected=:rejected WHERE run_id=:id"), dict(counts, id=run_id))
    conn.execute(text("DELETE FROM raw_pages WHERE received_at < now() - make_interval(days => :d)"),
                 {"d": config.RAW_RETENTION_DAYS})


def ingest_members(tenant, body, source="veridian"):
    if not isinstance(body, dict) or not isinstance(body.get("data"), list):
        raise BadPage("body must be an export page with a data list")
    try:
        snapshot = rules.parse_date(body.get("snapshot_date"))
    except ValueError:
        snapshot = None
    if snapshot is None:
        raise BadPage("snapshot_date missing or unparseable")
    page = body.get("page") if isinstance(body.get("page"), int) else None
    counts = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
    with engine.begin() as conn:
        lock_tenant(conn, tenant)
        run_id = _start_run(conn, tenant, "members", source, body, snapshot, page, len(body["data"]))
        incoming, holds = {}, {}
        for row in body["data"]:
            try:
                rec = rules.clean_member(row)
            except rules.Reject as why:
                counts["rejected"] += 1
                _reject(conn, tenant, "members", run_id, row, str(why))
                mid = row.get("member_id") if isinstance(row, dict) else None
                if isinstance(mid, str) and rules.MEMBER_ID.fullmatch(mid.strip()):
                    holds[mid.strip()] = rules.held_signals(row)  # fail closed even for bad rows
                continue
            rec["event_time"] = snapshot
            prev = incoming.get(rec["member_id"])
            incoming[rec["member_id"]] = rules.merge_versions(prev, rec) if prev else rec
        touched = set()
        existing = _load_sources(conn, tenant, source, list(incoming) + list(holds))
        for mid, new in incoming.items():
            old = existing.get(mid)
            if old is None:
                new["golden_id"] = _golden_for_key(conn, tenant, new["match_key"], source, mid)
                _write_source(conn, tenant, source, new, insert=True)
                counts["inserted"] += 1
                touched.add(new["golden_id"])
                continue
            merged = rules.merge_versions(old, new)
            if any(merged[c] != old[c] for c in MEMBER_COLS):
                merged["golden_id"] = old["golden_id"]  # golden IDs are sticky
                _write_source(conn, tenant, source, merged, insert=False)
                counts["updated"] += 1
                touched.add(old["golden_id"])
            else:
                counts["unchanged"] += 1
        for mid, (dnc, deceased) in holds.items():
            old = existing.get(mid)
            if old and (dnc and not old["dnc"] or deceased and not old["deceased_date"]):
                conn.execute(text(
                    "UPDATE source_members SET dnc = dnc OR :dnc, "
                    "deceased_date = COALESCE(deceased_date, :dec), updated_at = now() "
                    "WHERE tenant=:t AND source=:s AND member_id=:m"),
                    {"dnc": dnc, "dec": deceased, "t": tenant, "s": source, "m": mid})
                touched.add(old["golden_id"])
        recompute(conn, tenant, touched)
        _finish_run(conn, run_id, counts)
        return dict(counts, run_id=run_id, **totals(conn, tenant))


def _load_sources(conn, tenant, source, member_ids):
    if not member_ids:
        return {}
    rows = conn.execute(text(
        "SELECT * FROM source_members WHERE tenant=:t AND source=:s AND member_id = ANY(:ids)"),
        {"t": tenant, "s": source, "ids": member_ids}).mappings()
    return {r["member_id"]: dict(r) for r in rows}


def _golden_for_key(conn, tenant, key, source, member_id):
    """Adopt the golden ID of any record with the same match key, else mint one from the key."""
    if key is None:
        return rules.mint_golden_id(tenant, f"{source}|{member_id}")
    found = conn.execute(text(
        "SELECT min(golden_id) FROM source_members WHERE tenant=:t AND match_key=:k"),
        {"t": tenant, "k": key}).scalar()
    return found or rules.mint_golden_id(tenant, key)


def _write_source(conn, tenant, source, rec, insert):
    cols = MEMBER_COLS + ("golden_id",)
    params = {c: rec[c] for c in cols}
    params.update(t=tenant, s=source, m=rec["member_id"])
    if insert:
        conn.execute(text(
            f"INSERT INTO source_members (tenant, source, member_id, {', '.join(cols)}) "
            f"VALUES (:t, :s, :m, {', '.join(':' + c for c in cols)})"), params)
    else:
        conn.execute(text(
            f"UPDATE source_members SET {', '.join(f'{c} = :{c}' for c in cols)}, updated_at = now() "
            "WHERE tenant=:t AND source=:s AND member_id=:m"), params)


def ingest_claims(tenant, body):
    if not isinstance(body, dict) or not isinstance(body.get("data"), list):
        raise BadPage("body must be a claims export with a data list")
    counts = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
    with engine.begin() as conn:
        lock_tenant(conn, tenant)
        run_id = _start_run(conn, tenant, "claims", "veridian", body, None, None, len(body["data"]))
        new_members = set()
        for row in body["data"]:
            try:
                if not isinstance(row, dict):
                    raise rules.Reject("not_an_object")
                mid, code = row.get("member_id"), row.get("code")
                if not (isinstance(mid, str) and rules.MEMBER_ID.fullmatch(mid.strip())):
                    raise rules.Reject("bad_member_id")
                if not (isinstance(code, str) and code.strip()):
                    raise rules.Reject("missing_code")
                service = rules.parse_date(row.get("service_date"))
                if service is None:
                    raise rules.Reject("missing_service_date")
                received = rules.parse_date(row.get("received_date"))
            except (rules.Reject, ValueError) as why:
                counts["rejected"] += 1
                reason = str(why) if isinstance(why, rules.Reject) else "bad_date"
                _reject(conn, tenant, "claims", run_id, row, reason)
                continue
            added = conn.execute(text(
                "INSERT INTO claims (tenant, member_id, code, service_date, received_date, note) "
                "VALUES (:t, :m, :c, :sd, :rd, :n) ON CONFLICT DO NOTHING"),
                {"t": tenant, "m": mid.strip(), "c": code.strip().upper(), "sd": service, "rd": received,
                 "n": row.get("note")}).rowcount
            counts["inserted" if added else "unchanged"] += 1
            if added:
                new_members.add(mid.strip())
        touched = {r[0] for r in conn.execute(text(
            "SELECT DISTINCT golden_id FROM source_members WHERE tenant=:t AND member_id = ANY(:ids)"),
            {"t": tenant, "ids": list(new_members)})}
        recompute(conn, tenant, touched)
        _finish_run(conn, run_id, counts)
        return dict(counts, run_id=run_id, **totals(conn, tenant))


def recompute(conn, tenant, golden_ids):
    """Rebuild golden rows for these IDs from their source records, claims and outcomes."""
    ids = sorted(golden_ids)
    if not ids:
        return
    p = {"t": tenant, "ids": ids}
    members, claims, outcomes, current = {}, {}, {}, {}
    for r in conn.execute(text(
            "SELECT * FROM source_members WHERE tenant=:t AND golden_id = ANY(:ids)"), p).mappings():
        members.setdefault(r["golden_id"], []).append(dict(r))
    for r in conn.execute(text(
            "SELECT s.golden_id, c.code, c.service_date FROM claims c JOIN source_members s "
            "ON s.tenant = c.tenant AND s.member_id = c.member_id "
            "WHERE c.tenant=:t AND s.golden_id = ANY(:ids)"), p).mappings():
        claims.setdefault(r["golden_id"], []).append(r)
    for r in conn.execute(text(
            "SELECT golden_id, at, outcome FROM outcomes WHERE tenant=:t AND golden_id = ANY(:ids)"), p).mappings():
        outcomes.setdefault(r["golden_id"], []).append(r)
    for r in conn.execute(text(
            "SELECT * FROM golden_members WHERE tenant=:t AND golden_id = ANY(:ids)"), p).mappings():
        current[r["golden_id"]] = dict(r)
    for gid in ids:
        if gid not in members:
            continue
        row = build_golden(members[gid], claims.get(gid, []), outcomes.get(gid, []))
        old = current.get(gid)
        if old and all(old[c] == row[c] for c in GOLDEN_COLS):
            continue  # unchanged: no write, so replays cost no golden writes
        params = dict(row, t=tenant, g=gid)
        if old:
            conn.execute(text(
                f"UPDATE golden_members SET {', '.join(f'{c} = :{c}' for c in GOLDEN_COLS)} "
                "WHERE tenant=:t AND golden_id=:g"), params)
        else:
            conn.execute(text(
                f"INSERT INTO golden_members (tenant, golden_id, {', '.join(GOLDEN_COLS)}) "
                f"VALUES (:t, :g, {', '.join(':' + c for c in GOLDEN_COLS)})"), params)


def build_golden(members, claims, outcomes):
    survivor, rule = rules.pick_survivor(members)
    latest = max(m["event_time"] for m in members)
    gaps = set().union(*(m["open_gaps"] for m in members if m["event_time"] == latest))
    closed = {config.CLAIM_CODE_TO_MEASURE[c["code"]] for c in claims
              if config.CLAIM_CODE_TO_MEASURE.get(c["code"]) in gaps
              and c["service_date"] > latest and c["service_date"].year == config.MEASURE_YEAR}
    open_gaps = sorted(gaps - closed)
    last_at, last_outcome = survivor["last_contact_at"], survivor["last_contact_outcome"]
    for o in outcomes:
        if last_at is None or o["at"] > last_at:
            last_at, last_outcome = o["at"], o["outcome"]
    kinds = {o["outcome"] for o in outcomes}
    return {
        "member_ids": sorted(m["member_id"] for m in members),
        "survivor_member_id": survivor["member_id"], "survivor_rule": rule,
        "first_name": survivor["first_name"], "last_name": survivor["last_name"],
        "birth_year": survivor["birth_year"], "phone10": survivor["phone10"],
        "language": survivor["language"], "care_manager": survivor["care_manager"],
        "cm_key": rules.cm_key(survivor["care_manager"]), "risk_level": survivor["risk_level"],
        "open_gaps": open_gaps, "closed_gaps": sorted(closed), "gap_snapshot": latest,
        "last_contact_at": last_at, "last_contact_outcome": last_outcome,
        "dnc": any(m["dnc"] for m in members) or "opted_out" in kinds,
        "deceased": any(m["deceased_date"] for m in members) or "deceased" in kinds,
        "phone_ok": all(m["phone_ok"] for m in members),
        "consent_unknown": any(m["consent_unknown"] for m in members),
        "score": rules.score(open_gaps, survivor["risk_level"]),
    }


def totals(conn, tenant):
    raw, golden = conn.execute(text(
        "SELECT (SELECT count(*) FROM source_members WHERE tenant=:t), "
        "(SELECT count(*) FROM golden_members WHERE tenant=:t)"), {"t": tenant}).one()
    return {"source_records": raw, "golden_records": golden}


def add_outcome(tenant, golden_id, outcome, at):
    with engine.begin() as conn:
        lock_tenant(conn, tenant)
        added = conn.execute(text(
            "INSERT INTO outcomes (tenant, golden_id, at, outcome) VALUES (:t, :g, :a, :o) "
            "ON CONFLICT DO NOTHING"), {"t": tenant, "g": golden_id, "a": at, "o": outcome}).rowcount
        recompute(conn, tenant, {golden_id})
        return bool(added)


def as_date(value):
    return value if isinstance(value, date) else rules.parse_date(value)
