"""HTTP API. Tenant comes only from credentials; member identifiers never appear in URLs or logs."""
import base64
import hashlib
import hmac
import html
import json
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBearer
from pydantic import BaseModel, Field
from sqlalchemy import text

from . import config, ingest, rules
from .db import engine, init_schema

log = logging.getLogger("granite")


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {"ts": datetime.now(timezone.utc).isoformat(), "level": record.levelname}
        entry.update(record.msg if isinstance(record.msg, dict) else {"event": "log"})
        return json.dumps(entry, default=str)


def setup_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    log.handlers, log.propagate = [handler], False
    log.setLevel(logging.INFO)
    for name in ("uvicorn.access",):
        logging.getLogger(name).disabled = True


@asynccontextmanager
async def lifespan(_):
    setup_logging()
    init_schema()
    log.info({"event": "startup", "tenants": len(config.TENANT_KEYS)})
    yield


app = FastAPI(title="Granite Peak ingest-and-merge", lifespan=lifespan)


# ---------- logging, errors, caching ----------
@app.middleware("http")
async def request_log(request: Request, call_next):
    rid = uuid.uuid4().hex[:12]
    request.state.rid = rid
    start = time.perf_counter()
    if int(request.headers.get("content-length") or 0) > config.MAX_BODY_BYTES:
        return JSONResponse(status_code=413, content={"detail": "request body too large"},
                            headers={"X-Request-ID": rid, "Cache-Control": "no-store"})
    route = lambda: getattr(request.scope.get("route"), "path", "unmatched")  # noqa: E731
    try:
        response = await call_next(request)
    except Exception as exc:  # noqa: BLE001 - log the class only: DB errors can quote member values
        log.error({"event": "error", "rid": rid, "path": route(), "error": type(exc).__name__})
        response = JSONResponse(status_code=500, content={"detail": "internal error", "request_id": rid})
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Request-ID"] = rid
    log.info({"event": "request", "rid": rid, "method": request.method, "path": route(),
              "status": response.status_code, "ms": round((time.perf_counter() - start) * 1000, 1)})
    return response


@app.exception_handler(RequestValidationError)
async def invalid_request(_, exc):
    # Field paths and error types only: the default handler echoes the submitted values (PHI).
    return JSONResponse(status_code=422, content={"detail": [
        {"loc": list(e.get("loc", [])), "type": e.get("type")} for e in exc.errors()]})


@app.exception_handler(ingest.BadPage)
async def bad_page(_, exc):
    return JSONResponse(status_code=400, content={"detail": str(exc)})


# ---------- auth: tenant key -> 15-minute signed session token ----------
def _sign(payload):
    return hmac.new(config.APP_SECRET, payload.encode(), hashlib.sha256).hexdigest()


def check_key(tenant, key):
    expected = config.TENANT_KEYS.get(tenant)
    return bool(expected) and hmac.compare_digest(expected.encode(), str(key).encode())


def basic_tenant(request: Request, _=Depends(HTTPBasic(auto_error=False))):
    """Admin page and metrics only (counts, no PHI). This credential cannot mint API sessions."""
    header = request.headers.get("authorization", "")
    if header.lower().startswith("basic "):
        try:
            tenant, _, key = base64.b64decode(header[6:]).decode().partition(":")
        except ValueError:
            tenant, key = "", ""
        if check_key(tenant, key):
            return tenant
    raise HTTPException(401, "invalid credentials", headers={"WWW-Authenticate": 'Basic realm="granite-admin"'})


def session_tenant(request: Request, _=Depends(HTTPBearer(auto_error=False))):
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        token = header[7:].strip()
        payload_b64, _, sig = token.partition(".")
        try:
            payload = base64.urlsafe_b64decode(payload_b64.encode()).decode()
            tenant, exp = payload.rsplit("|", 1)
            if (hmac.compare_digest(_sign(payload).encode(), sig.encode())
                    and int(exp) > time.time() and tenant in config.TENANT_KEYS):
                return tenant
        except (ValueError, TypeError):
            pass
    raise HTTPException(401, "missing, invalid or expired session token")


class Login(BaseModel):
    tenant: str = Field(min_length=1, max_length=64)
    key: str = Field(min_length=1, max_length=256)


@app.post("/v1/session")
def create_session(req: Login):
    """Key in the body, not Basic auth: a browser that cached admin credentials can't mint a session."""
    if not check_key(req.tenant, req.key):
        raise HTTPException(401, "invalid credentials")
    tenant = req.tenant
    exp = int(time.time()) + config.SESSION_MINUTES * 60
    payload = f"{tenant}|{exp}"
    token = base64.urlsafe_b64encode(payload.encode()).decode() + "." + _sign(payload)
    return {"token": token, "token_type": "bearer", "expires_in": config.SESSION_MINUTES * 60}


# ---------- health ----------
@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")



@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/readyz")
def readyz():
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1 FROM golden_members LIMIT 1"))
        return {"status": "ready"}
    except Exception:  # noqa: BLE001 - readiness must never raise details
        return JSONResponse(status_code=503, content={"status": "not ready"})


# ---------- ingest ----------
@app.post("/v1/ingest/members")
def ingest_members(body: dict = Body(...), source: str = Query("veridian", pattern=r"^[a-z0-9_-]{1,32}$"),
                   tenant: str = Depends(session_tenant)):
    result = ingest.ingest_members(tenant, body, source)
    log.info({"event": "ingest", "kind": "members", "tenant": tenant, **result})
    return result


@app.post("/v1/ingest/claims")
def ingest_claims(body: dict = Body(...), tenant: str = Depends(session_tenant)):
    result = ingest.ingest_claims(tenant, body)
    log.info({"event": "ingest", "kind": "claims", "tenant": tenant, **result})
    return result


# ---------- reads ----------
# Callable = not opted out, not deceased, phone consent, a usable phone, and something to close.
CALLABLE_SQL = "NOT dnc AND NOT deceased AND phone_ok AND phone10 IS NOT NULL AND cardinality(open_gaps) > 0"


def golden_view(row):
    callable_ = (not (row["dnc"] or row["deceased"]) and row["phone_ok"] and row["phone10"] is not None
                 and bool(row["open_gaps"]))
    return {
        "golden_id": row["golden_id"], "member_ids": row["member_ids"],
        "first_name": row["first_name"], "last_name": row["last_name"], "birth_year": row["birth_year"],
        "phone": row["phone10"], "language": row["language"], "care_manager": row["care_manager"],
        "risk_level": row["risk_level"], "open_gaps": row["open_gaps"], "closed_gaps": row["closed_gaps"],
        "last_contact_at": row["last_contact_at"], "last_contact_outcome": row["last_contact_outcome"],
        "do_not_contact": row["dnc"], "deceased": row["deceased"], "consent_unknown": row["consent_unknown"],
        "callable": callable_, "score": row["score"],
        "merge": {"survivor_member_id": row["survivor_member_id"], "rule": row["survivor_rule"]},
    }


def resolve_golden(conn, tenant, ident):
    """Accept a golden ID or a vendor member_id; another tenant's IDs simply don't exist (404)."""
    if ident.startswith("G-"):
        found = conn.execute(text("SELECT golden_id FROM golden_members WHERE tenant=:t AND golden_id=:i"),
                             {"t": tenant, "i": ident}).scalar()
    else:
        found = conn.execute(text("SELECT min(golden_id) FROM source_members WHERE tenant=:t AND member_id=:i"),
                             {"t": tenant, "i": ident.strip()}).scalar()
    if not found:
        raise HTTPException(404, "not found")
    return found


NO_NUL = r"^[^\x00]*$"


class Lookup(BaseModel):
    id: str = Field(min_length=3, max_length=64, pattern=NO_NUL)


@app.post("/v1/members/lookup")
def lookup(req: Lookup, tenant: str = Depends(session_tenant)):
    with engine.connect() as conn:
        gid = resolve_golden(conn, tenant, req.id)
        row = conn.execute(text("SELECT * FROM golden_members WHERE tenant=:t AND golden_id=:g"),
                           {"t": tenant, "g": gid}).mappings().one()
        holds = [dict(r) for r in conn.execute(text(  # visible to the care manager: why a member is held
            "SELECT member_id, reason, first_seen AS since, held_dnc AS do_not_contact_applied FROM rejects "
            "WHERE tenant=:t AND member_id = ANY(:m) ORDER BY first_seen"),
            {"t": tenant, "m": row["member_ids"]}).mappings()]
    return dict(golden_view(row), holds=holds)


class Search(BaseModel):
    last_name: str = Field(min_length=1, max_length=80)
    first_name: str | None = Field(default=None, max_length=80)
    birth_year: int | None = None
    limit: int = Field(default=20, ge=1, le=50)


@app.post("/v1/members/search")
def search(req: Search, tenant: str = Depends(session_tenant)):
    sql = ("SELECT * FROM golden_members WHERE tenant=:t AND golden_id IN ("
           "SELECT golden_id FROM source_members WHERE tenant=:t AND last_norm=:l"
           + (" AND first_canon=:f" if req.first_name else "")
           + (" AND birth_year=:y" if req.birth_year else "")
           + ") ORDER BY last_name, first_name, golden_id LIMIT :n")
    params = {"t": tenant, "l": rules.norm_name(req.last_name), "n": req.limit,
              "f": rules.canon_first(req.first_name or ""), "y": req.birth_year}
    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()
    return {"results": [golden_view(r) for r in rows], "count": len(rows)}


@app.get("/v1/call-list")
def call_list(care_manager: str = Query(min_length=1, max_length=80, pattern=NO_NUL), as_of: str | None = None,
              limit: int = Query(18, ge=1, le=200), tenant: str = Depends(session_tenant)):
    try:
        day = rules.parse_date(as_of) or datetime.now(timezone.utc).date()
    except ValueError:
        raise HTTPException(422, "as_of must be YYYY-MM-DD")
    cutoff = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) - timedelta(days=config.SUPPRESS_DAYS)
    cm = rules.cm_key(care_manager)
    with engine.connect() as conn:
        if not conn.execute(text("SELECT 1 FROM golden_members WHERE tenant=:t AND cm_key=:c LIMIT 1"),
                            {"t": tenant, "c": cm}).first():
            raise HTTPException(404, "unknown care manager")
        rows = conn.execute(text(
            "SELECT g.*, EXISTS (SELECT 1 FROM golden_members s WHERE s.tenant = g.tenant "
            "  AND s.phone10 = g.phone10 AND s.golden_id <> g.golden_id AND (s.dnc OR s.deceased)) AS shared "
            f"FROM golden_members g WHERE g.tenant=:t AND g.cm_key=:c AND {CALLABLE_SQL} "
            "AND (g.last_contact_at IS NULL OR g.last_contact_at < :cutoff) "
            "ORDER BY g.score DESC, g.last_contact_at ASC NULLS FIRST, g.golden_id LIMIT :n"),
            {"t": tenant, "c": cm, "cutoff": cutoff, "n": limit}).mappings().all()
    return {"care_manager": care_manager, "as_of": day.isoformat(), "count": len(rows), "members": [{
        "rank": i + 1, "golden_id": r["golden_id"], "first_name": r["first_name"], "last_name": r["last_name"],
        "phone": r["phone10"], "language": r["language"], "open_gaps": r["open_gaps"], "score": r["score"],
        "risk_level": r["risk_level"], "last_contact_at": r["last_contact_at"],
        "flags": [f for f, on in (("verify_phone", r["last_contact_outcome"] == "wrong_number"),
                                  ("shared_phone_with_suppressed", r["shared"])) if on],
    } for i, r in enumerate(rows)]}


class Outcome(BaseModel):
    id: str = Field(min_length=3, max_length=64, pattern=NO_NUL)
    outcome: str
    at: str | None = None


@app.post("/v1/outcomes", status_code=201)
def post_outcome(req: Outcome, tenant: str = Depends(session_tenant)):
    if req.outcome not in config.OUTCOMES:
        raise HTTPException(422, f"outcome must be one of {sorted(config.OUTCOMES)}")
    now = datetime.now(timezone.utc)
    at = rules.parse_ts(req.at) if req.at else now
    if at is None or at > now + timedelta(minutes=5):
        raise HTTPException(422, "at must be an ISO-8601 time, not in the future")
    with engine.connect() as conn:
        gid = resolve_golden(conn, tenant, req.id)
    added = ingest.add_outcome(tenant, gid, req.outcome, at)
    return {"golden_id": gid, "recorded": added}


# ---------- status / admin / metrics (counts and reason codes only, no PHI) ----------
def status_for(tenant):
    p = {"t": tenant, "orphan_cutoff": datetime.now(timezone.utc) - timedelta(days=config.ORPHAN_DAYS)}
    q = lambda sql: conn.execute(text(sql), p).scalar()  # noqa: E731
    with engine.connect() as conn:
        counts = {
            "source_records": q("SELECT count(*) FROM source_members WHERE tenant=:t"),
            "golden_records": q("SELECT count(*) FROM golden_members WHERE tenant=:t"),
            "merged_clusters": q("SELECT count(*) FROM golden_members WHERE tenant=:t AND cardinality(member_ids) > 1"),
            "callable": q(f"SELECT count(*) FROM golden_members WHERE tenant=:t AND {CALLABLE_SQL}"),
            "do_not_contact": q("SELECT count(*) FROM golden_members WHERE tenant=:t AND dnc"),
            "consent_unknown": q("SELECT count(*) FROM golden_members WHERE tenant=:t AND consent_unknown"),
            "deceased": q("SELECT count(*) FROM golden_members WHERE tenant=:t AND deceased"),
            "gaps_closed_by_claims": q("SELECT coalesce(sum(cardinality(closed_gaps)), 0) FROM golden_members WHERE tenant=:t"),
            "claims": q("SELECT count(*) FROM claims WHERE tenant=:t"),
            "orphan_claims": q("SELECT count(*) FROM claims c WHERE tenant=:t AND NOT EXISTS (SELECT 1 FROM "
                               "source_members s WHERE s.tenant=c.tenant AND s.member_id=c.member_id)"),
            "orphan_claims_overdue": q("SELECT count(*) FROM claims c WHERE tenant=:t AND first_seen < :orphan_cutoff "
                                       "AND NOT EXISTS (SELECT 1 FROM source_members s WHERE s.tenant=c.tenant "
                                       "AND s.member_id=c.member_id)"),
            "rejects": q("SELECT count(*) FROM rejects WHERE tenant=:t"),
            "raw_pages": q("SELECT count(*) FROM raw_pages WHERE tenant=:t"),
            "v2_source_records": q("SELECT count(*) FROM source_members WHERE tenant=:t AND schema_version = 2"),
            "v2_phone_area_code_assumed": q("SELECT count(*) FROM source_members WHERE tenant=:t AND phone_area_assumed"),
            "identity_holds_open": q("SELECT count(*) FROM rejects WHERE tenant=:t "
                                     "AND reason = 'identity_conflict_across_versions'"),
            "oldest_identity_hold_days": q("SELECT coalesce(extract(day FROM now() - min(first_seen))::int, 0) "
                                           "FROM rejects WHERE tenant=:t AND reason = 'identity_conflict_across_versions'"),
            "v1_v2_mismatched_members": q("SELECT count(DISTINCT member_id) FROM version_mismatches WHERE tenant=:t"),
        }
        mismatches = dict(conn.execute(text(  # v1/v2 mismatch report: which fields disagree, counts only
            "SELECT f, count(DISTINCT member_id) FROM version_mismatches, unnest(fields) f WHERE tenant=:t "
            "GROUP BY f ORDER BY f"), p).all())
        reasons = dict(conn.execute(text(
            "SELECT kind || ':' || reason, count(*) FROM rejects WHERE tenant=:t GROUP BY 1 ORDER BY 1"), p).all())
        pairs = ("SELECT DISTINCT a.golden_id AS g1, b.golden_id AS g2 FROM source_members a JOIN source_members b "
                 "ON a.tenant=b.tenant AND a.last_norm=b.last_norm AND a.birth_year=b.birth_year "
                 "AND a.golden_id < b.golden_id AND (a.first_canon=b.first_canon OR a.phone10=b.phone10) "
                 "WHERE a.tenant=:t")
        review = [list(r) for r in conn.execute(text(pairs + " ORDER BY 1, 2 LIMIT 50"), p).all()]
        counts["review_candidates"] = q(f"SELECT count(*) FROM ({pairs}) x")
        splits = [r[0] for r in conn.execute(text(
            "SELECT golden_id FROM source_members WHERE tenant=:t GROUP BY golden_id "
            "HAVING count(DISTINCT coalesce(match_key, '')) > 1 ORDER BY 1 LIMIT 50"), p)]
        counts["split_candidates"] = q("SELECT count(*) FROM (SELECT golden_id FROM source_members WHERE tenant=:t "
                                       "GROUP BY golden_id HAVING count(DISTINCT coalesce(match_key, '')) > 1) x")
        managers = dict(conn.execute(text(  # grouped the way the call list matches names
            "SELECT min(care_manager), count(*) FROM golden_members WHERE tenant=:t AND care_manager IS NOT NULL "
            "GROUP BY cm_key ORDER BY 1"), p).all())
        runs = [dict(r) for r in conn.execute(text(
            "SELECT run_id, kind, source, snapshot_date, page, replay, status, rows_in, inserted, updated, "
            "unchanged, rejected, started_at FROM ingest_runs WHERE tenant=:t ORDER BY run_id DESC LIMIT 20"),
            p).mappings()]
    return {"tenant": tenant, "counts": counts, "rejects_by_reason": reasons, "care_managers": managers,
            "v1_v2_mismatches_by_field": mismatches,
            "review_pairs": review, "split_candidates": splits, "recent_runs": runs}


@app.get("/v1/status")
def status(tenant: str = Depends(session_tenant)):
    return status_for(tenant)


@app.get("/admin", response_class=HTMLResponse)
def admin(tenant: str = Depends(basic_tenant)):
    s = status_for(tenant)
    esc = lambda v: html.escape(str(v))  # noqa: E731 - vendor strings are untrusted
    counts = "".join(f"<tr><td>{esc(k)}</td><td>{esc(v)}</td></tr>" for k, v in s["counts"].items())
    reasons = "".join(f"<tr><td>{esc(k)}</td><td>{esc(v)}</td></tr>" for k, v in s["rejects_by_reason"].items())
    managers = "".join(f"<tr><td>{esc(k)}</td><td>{esc(v)}</td></tr>" for k, v in s["care_managers"].items())
    diffs = "".join(f"<tr><td>{esc(k)}</td><td>{esc(v)}</td></tr>"
                    for k, v in s["v1_v2_mismatches_by_field"].items())
    cols = ["run_id", "kind", "snapshot_date", "page", "replay", "status", "rows_in", "inserted", "updated",
            "unchanged", "rejected", "started_at"]
    runs = "".join("<tr>" + "".join(f"<td>{esc(r[c])}</td>" for c in cols) + "</tr>" for r in s["recent_runs"])
    return f"""<!doctype html><meta charset="utf-8"><title>Granite Peak ingest status</title>
<style>body{{font:14px system-ui;margin:2rem;color:#222}}table{{border-collapse:collapse;margin:0 0 1.5rem}}
td,th{{border:1px solid #ccc;padding:4px 8px;text-align:left}}th{{background:#f3f3f3}}</style>
<h1>Ingest status: {esc(tenant)}</h1><p>Counts and reason codes only. No member data is shown here.</p>
<h2>Counts</h2><table>{counts}</table>
<h2>Care managers (members)</h2><table>{managers}</table>
<h2>v1/v2 mismatches (members per field)</h2><table>{diffs or '<tr><td>none</td></tr>'}</table>
<h2>Rejects by reason</h2><table>{reasons or '<tr><td>none</td></tr>'}</table>
<h2>Recent ingest runs</h2><table><tr>{''.join(f'<th>{c}</th>' for c in cols)}</tr>{runs}</table>"""


@app.get("/metrics", response_class=PlainTextResponse)
def metrics(tenant: str = Depends(basic_tenant)):
    counts = status_for(tenant)["counts"]
    return "".join(f"# TYPE granite_{k} gauge\ngranite_{k} {v}\n" for k, v in counts.items())
