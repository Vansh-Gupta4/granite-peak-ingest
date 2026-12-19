"""Ingest pages and claims; recompute only the golden records a write touched."""
import hashlib
import json
from datetime import datetime, timezone

from sqlalchemy import text

from . import config, rules
from .db import engine, lock_tenant

MEMBER_COLS = ("event_time", "content_hash", "first_name", "last_name", "first_canon", "last_norm",
               "birth_year", "phone10", "language", "care_manager", "risk_level", "open_gaps",
               "last_contact_at", "last_contact_outcome", "phone_ok", "dnc", "consent_unknown",
               "deceased_date", "match_key", "schema_version", "phone_area_assumed")
# Fields compared when a v2 record meets the v1 record it replaces (mismatch report).
COMPARED = ("first_canon", "last_norm", "birth_year", "phone10", "care_manager", "risk_level", "open_gaps",
            "dnc", "deceased_date", "last_contact_at")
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


def _no_nul(v):
    """Postgres text and jsonb cannot hold NUL; one stray byte must not fail a whole page."""
    if isinstance(v, str):
        return v.replace("\x00", "")
    if isinstance(v, list):
        return [_no_nul(x) for x in v]
    if isinstance(v, dict):
        return {_no_nul(k): _no_nul(x) for k, x in v.items()}
    return v


def _reject(conn, tenant, kind, run_id, row, reason, member_id=None, held=(False, None)):
    """Dead-letter a row. Its explicit opt-out or death date is kept in columns, so it outlives payload expiry."""
    conn.execute(text(
        "INSERT INTO rejects (tenant, row_hash, kind, reason, first_run, last_run, row_data, member_id, held_dnc, held_deceased) "
        "VALUES (:t, :h, :k, :r, :run, :run, CAST(:d AS jsonb), :m, :dnc, :dec) "
        "ON CONFLICT (tenant, row_hash) DO UPDATE SET last_run = EXCLUDED.last_run"),
        {"t": tenant, "h": _hash(row), "k": kind, "r": reason, "run": run_id, "d": json.dumps(row, default=str),
         "m": member_id, "dnc": held[0], "dec": held[1]})


def _finish_run(conn, tenant, run_id, counts):
    conn.execute(text(
        "UPDATE ingest_runs SET status='done', inserted=:inserted, updated=:updated, "
        "unchanged=:unchanged, rejected=:rejected WHERE run_id=:id"), dict(counts, id=run_id))
    p = {"t": tenant, "d": config.RAW_RETENTION_DAYS}
    conn.execute(text("DELETE FROM raw_pages WHERE tenant=:t AND received_at < now() - make_interval(days => :d)"), p)
    conn.execute(text(
        "UPDATE rejects SET row_data = '{}'::jsonb WHERE tenant=:t AND row_data <> '{}'::jsonb AND last_run IN "
        "(SELECT run_id FROM ingest_runs WHERE tenant=:t AND started_at < now() - make_interval(days => :d))"), p)


def _run(tenant, kind, source, body, work):
    """One transaction per page under the tenant lock. A failure still leaves a 'failed' run for the admin view."""
    try:
        with engine.begin() as conn:
            lock_tenant(conn, tenant)
            return work(conn)
    except Exception:
        try:
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO ingest_runs (tenant, kind, source, body_hash, replay, status, rows_in) "
                    "VALUES (:t, :k, :s, :h, false, 'failed', :n)"),
                    {"t": tenant, "k": kind, "s": source, "h": _hash(body),
                     "n": len(body.get("data") or body.get("records") or [])})
        except Exception:  # noqa: BLE001 - the original error matters more
            pass
        raise


def ingest_members(tenant, body, source="veridian"):
    """v1 pages: {snapshot_date, data}; event time = snapshot date. v2 pages: {schema_version: 2, records};
    event time = each record's record_updated_at. Both land in the same source rows, so golden IDs don't move."""
    body = _no_nul(body)
    if not isinstance(body, dict):
        raise BadPage("body must be an export page")
    version = body.get("schema_version", 1)
    if version not in config.ACCEPTED_SCHEMAS:
        raise BadPage(f"schema_version {version!r} is not accepted (ACCEPTED_SCHEMA_VERSIONS)")
    if version == 2:
        if not isinstance(body.get("records"), list):
            raise BadPage("a v2 page needs a records list")
        rows, snapshot = [rules.from_v2(r) for r in body["records"]], None
    else:
        if not isinstance(body.get("data"), list):
            raise BadPage("body must be an export page with a data list")
        try:
            day = rules.parse_date(body.get("snapshot_date"))
        except ValueError:
            day = None
        if day is None:
            raise BadPage("snapshot_date missing or unparseable")
        rows, snapshot = body["data"], datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    page = body.get("page") if isinstance(body.get("page"), int) else None
    return _run(tenant, "members", source, body,
                lambda conn: _ingest_members(conn, tenant, body, rows, version, source, snapshot, page))


def _ingest_members(conn, tenant, body, rows, version, source, snapshot, page):
    counts = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
    run_id = _start_run(conn, tenant, "members", source, body, snapshot and snapshot.date(), page, len(rows))
    incoming, holds, raw = {}, {}, {}
    for row in rows:
        try:
            rec = rules.clean_member(row)
            rec["event_time"] = snapshot or rules.parse_ts(row.get("record_updated_at"))
            if rec["event_time"] is None:
                raise rules.Reject("missing_record_updated_at")
        except rules.Reject as why:
            counts["rejected"] += 1
            mid = row.get("member_id") if isinstance(row, dict) else None
            mid = mid.strip() if isinstance(mid, str) and rules.MEMBER_ID.fullmatch(mid.strip()) else None
            held = rules.held_signals(row) if mid else (False, None)
            _reject(conn, tenant, "members", run_id, row, str(why), mid, held)
            if mid:  # fail closed even for bad rows; several bad rows for one member combine
                old_dnc, old_dec = holds.get(mid, (False, None))
                holds[mid] = (old_dnc or held[0], old_dec or held[1])
            continue
        rec["schema_version"] = version  # set after the content hash, so v1 hashes are unchanged
        rec["phone_area_assumed"] = bool(row.get("phone_area_assumed"))  # Simone: flag the assumed 804
        raw[rec["member_id"]] = row
        prev = incoming.get(rec["member_id"])
        incoming[rec["member_id"]] = rules.merge_versions(prev, rec) if prev else rec
    touched = set()
    existing = _load_sources(conn, tenant, source, list(incoming))
    # Updates first, then inserts by member_id: row order inside a page can't change who merges.
    for mid, new in sorted(incoming.items(), key=lambda kv: (kv[0] not in existing, kv[0])):
        old = existing.get(mid)
        if old is None:
            _fold_earlier_rejects(conn, tenant, new)
            new["golden_id"] = _golden_for_key(conn, tenant, new["match_key"], source, mid)
            _write_source(conn, tenant, source, new, insert=True)
            counts["inserted"] += 1
            touched.add(new["golden_id"])
            continue
        if old["schema_version"] != new["schema_version"]:  # v1/v2 overlap: report what disagrees
            fields = [c for c in COMPARED if old[c] != new[c]]
            if fields:
                conn.execute(text("INSERT INTO version_mismatches (tenant, member_id, fields) VALUES (:t, :m, :f) "
                                  "ON CONFLICT DO NOTHING"), {"t": tenant, "m": mid, "f": fields})
            if (old["last_norm"], old["birth_year"]) != (new["last_norm"], new["birth_year"]):
                # Same key, different person across versions: hold it, never move it onto this golden record.
                # Its opt-out or death still applies (most restrictive consent).
                held = rules.held_signals(raw[mid])
                _reject(conn, tenant, "members", run_id, raw[mid], "identity_conflict_across_versions", mid, held)
                counts["rejected"] += 1
                old_dnc, old_dec = holds.get(mid, (False, None))
                holds[mid] = (old_dnc or held[0], old_dec or held[1])
                continue
        merged = rules.merge_versions(old, new)
        if any(merged[c] != old[c] for c in MEMBER_COLS):
            merged["golden_id"] = old["golden_id"]  # golden IDs are sticky
            _write_source(conn, tenant, source, merged, insert=False)
            counts["updated"] += 1
            touched.add(old["golden_id"])
        else:
            counts["unchanged"] += 1
    for mid, (dnc, deceased) in holds.items():  # applied to the state after this page's writes
        touched.update(r[0] for r in conn.execute(text(
            "UPDATE source_members SET dnc = dnc OR :dnc, deceased_date = COALESCE(deceased_date, :dec), "
            "updated_at = now() WHERE tenant=:t AND source=:s AND member_id=:m "
            "AND ((:dnc AND NOT dnc) OR (deceased_date IS NULL AND CAST(:dec AS text) IS NOT NULL)) "
            "RETURNING golden_id"), {"dnc": dnc, "dec": deceased, "t": tenant, "s": source, "m": mid}))
    recompute(conn, tenant, touched)
    _finish_run(conn, tenant, run_id, counts)
    return dict(counts, run_id=run_id, **totals(conn, tenant))


def _fold_earlier_rejects(conn, tenant, rec):
    """A rejected row that arrived before the member's first good row still opts them out (fail closed)."""
    for dnc, deceased in conn.execute(text(
            "SELECT held_dnc, held_deceased FROM rejects WHERE tenant=:t AND kind='members' AND member_id = :m "
            "AND (held_dnc OR held_deceased IS NOT NULL)"), {"t": tenant, "m": rec["member_id"]}):
        rec["dnc"] = rec["dnc"] or dnc
        rec["deceased_date"] = rec["deceased_date"] or deceased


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
    body = _no_nul(body)
    if not isinstance(body, dict) or not isinstance(body.get("data"), list):
        raise BadPage("body must be a claims export with a data list")
    return _run(tenant, "claims", "veridian", body, lambda conn: _ingest_claims(conn, tenant, body))


def _ingest_claims(conn, tenant, body):
    counts = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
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
        except (rules.Reject, ValueError) as why:
            counts["rejected"] += 1
            reason = str(why) if isinstance(why, rules.Reject) else "bad_date"
            _reject(conn, tenant, "claims", run_id, row, reason)
            continue
        try:
            received = rules.parse_date(row.get("received_date"))
        except ValueError:
            received = None  # informational only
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
    _finish_run(conn, tenant, run_id, counts)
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
    gaps = set().union(*(m["open_gaps"] for m in members))  # each row is already that source's newest version
    baseline = rules.parse_date(config.GAP_BASELINE)
    closed = {config.CLAIM_CODE_TO_MEASURE[c["code"]] for c in claims
              if config.CLAIM_CODE_TO_MEASURE.get(c["code"]) in gaps
              and c["service_date"] > baseline and c["service_date"].year == config.MEASURE_YEAR}
    open_gaps = sorted(gaps - closed)
    contact = max(members, key=lambda m: (m["last_contact_at"] or rules.EPOCH, m["member_id"]))
    last_at, last_outcome = contact["last_contact_at"], contact["last_contact_outcome"]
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
        "open_gaps": open_gaps, "closed_gaps": sorted(closed), "gap_snapshot": latest.date(),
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

