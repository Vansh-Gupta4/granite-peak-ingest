# Granite Peak ingest-and-merge service

Ingests Veridian member exports and recent claims into **golden member records** (one per real person), per tenant,
and serves member lookup, search and a **prioritised call list per care manager**.

- **Live:** https://granite-peak-ingest.onrender.com (opens the interactive API docs at `/docs`)
- **Health:** `/healthz` (process up) · `/readyz` (database reachable) · **Admin view:** `/admin` · **Metrics:** `/metrics`
- The demo tenant is `granite-peak`; its key is in the submission, never in this repo.
- Free hosting: the first request after about 15 idle minutes can take up to a minute while the service wakes.

## Try it in five minutes

Run from a folder that has the vendor files in `data/` (they are not in this repo).

```bash
BASE=https://granite-peak-ingest.onrender.com
TOKEN=$(curl -s -X POST $BASE/v1/session -H 'Content-Type: application/json' \
  -d '{"tenant":"granite-peak","key":"<key from the submission>"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
H="Authorization: Bearer $TOKEN"

curl -s $BASE/v1/status -H "$H"                      # raw vs golden counts (115 -> 112), merges, rejects, runs
curl -s -X POST $BASE/v1/members/lookup -H "$H" -H 'Content-Type: application/json' -d '{"id":"<an opted-out member_id>"}'
#   -> "do_not_contact": true, "callable": false
curl -s -G $BASE/v1/call-list --data-urlencode "care_manager=<their care manager>" -d as_of=2026-12-15 -H "$H"   # not on it
curl -s -X POST $BASE/v1/ingest/members -H "$H" -H 'Content-Type: application/json' --data @data/members_page_1.json
#   replay -> inserted 0, updated 0, unchanged 50; /v1/status counts unchanged
```

In `/docs`, call `POST /v1/session`, then click **Authorize** and paste the token to try every endpoint.
`/admin` and `/metrics` use HTTP Basic (tenant name and key) and show counts and reason codes only, never member data.

## Endpoints

| Method and path | What it does |
|---|---|
| `POST /v1/session` | `{"tenant","key"}` → bearer token valid 15 minutes (Nadia: sessions time out on shared workstations) |
| `POST /v1/ingest/members?source=veridian` | One export page, exactly as the vendor API returns it. Safe to resend. |
| `POST /v1/ingest/claims` | The recent-claims file. Safe to resend. |
| `POST /v1/members/lookup` | `{"id": "SYN-M-…" or "G-…"}` → the golden record, its source IDs, merge rule, gaps, consent, `callable` |
| `POST /v1/members/search` | `{"last_name", "first_name"?, "birth_year"?, "limit"?}` with nickname-aware first names |
| `GET /v1/call-list?care_manager=…&as_of=YYYY-MM-DD&limit=18` | Ranked list for one care manager (accent- and case-insensitive name) |
| `POST /v1/outcomes` | `{"id", "outcome", "at"?}` records a call result; `opted_out` and `deceased` suppress for good |
| `GET /v1/status` | Raw vs golden counts, merges, review and split candidates, rejects by reason, orphan claims, care managers, recent runs |
| `GET /healthz`, `GET /readyz`, `GET /admin`, `GET /metrics` | Liveness, readiness, admin page, Prometheus gauges |

Member identifiers travel only in request bodies, never in URLs, and logs record the route template, not the raw path.

## How it works

**Storage: Postgres** (one database, every table keyed by tenant first). Why: transactions make "one page = one atomic
write" easy, unique keys make replays no-ops, advisory locks serialise writers per tenant, and indexed lookups meet the
p95 < 200 ms target at 5M rows. It is also free on Render and in CI.

**Auth: tenant key → short session token.** Each tenant has a key held in a secret (`TENANT_KEYS`). `POST /v1/session`
exchanges it for an HMAC-signed bearer token that expires after 15 minutes. The tenant comes only from the token, never
from a parameter, and every query filters by it, so another tenant's IDs simply return 404. Why: no extra service to
run, and it meets Nadia's session-timeout rule. In production this would be the plan's identity provider (OIDC).

**Ingest, per page, in one transaction:**
1. Lock the tenant (`pg_advisory_xact_lock`), store the raw page by body hash (replay detection; kept 90 days), open an `ingest_runs` row.
2. Validate each row. Bad rows go to `rejects` with a reason code (dead-letter, kept once per distinct row).
   A rejected row with a readable member ID still applies an explicit opt-out or death date (fail closed), kept in columns
   so it outlives the 90-day payload expiry.
3. Normalise: nickname-aware first name, accent-free surname, phone to 10 digits (`+1` and any punctuation), ISO or US dates, sorted gaps.
4. Upsert by `(tenant, source, member_id)`. The **event time is the page's `snapshot_date`**; a version replaces the stored one
   only if it is newer (then later `last_contact_at`, then higher content hash, so equal-time conflicts settle the same way in any order).
   **Opt-out, unknown consent and death only ever tighten.** Phone consent tightens on equal snapshots.
5. Recompute only the golden records the page touched, and write a golden row only if it changed.

**Matching.** Auto-merge only on surname + birth year + canonical first name + phone. No phone means no auto-merge.
Weaker matches (same surname and birth year plus the same first name *or* phone) are listed as **review candidates**, never merged.
Golden IDs are a keyed hash (`G-` + HMAC of the match key with the server secret), so they are stable but not derivable from PHI.
They are **sticky**: if a record's identity later changes, it is not silently moved; the cluster is listed as a **split candidate**.

**Survivorship (merge audit).** Non-safety fields come from the survivor: newest snapshot, then latest contact, then lowest
member ID. The rule that decided it is stored and returned (`merge.rule`). Gaps are the union across the cluster at the
latest snapshot; the latest contact comes from any record in the cluster.

**Claims.** A claim closes a gap when its code maps to the measure (`CLAIM_CODE_TO_MEASURE`), its service date is
**after the 12-09 gap snapshot**, and it is in measure year 2026. FLU and A1C-LAB are informational and close nothing.
Claims for unknown members are kept and apply when the member arrives; `/v1/status` counts them and flags any older than 14 days.

**Call list.** Excludes opted-out (any `do_not_contact` that is not exactly `false`), deceased, no phone consent, no usable phone,
no open gaps, and anyone contacted within 7 days of `as_of`. Score = gap weights (GSD 3, EED 1, BCS-E 1) + 1 per extra gap
+ risk (Very High 3, High 2, Moderate 1). Order: score, never-contacted first, oldest contact, golden ID. Flags:
`verify_phone` (last outcome wrong number) and `shared_phone_with_suppressed`.

## Schema v2 cutover (Veridian v2, v1 off 2026-12-16 06:00 ET)

`POST /v1/ingest/members` takes both versions. A page with `schema_version: 2` and a `records` list is mapped field by field
onto the v1 shape (`rules.from_v2`), so one validator, one merge rule and the same source rows serve both versions, and
golden IDs never move.

- **Event time:** v1 rows take the page snapshot (2026-12-09, midnight UTC); v2 rows take their own `record_updated_at`.
  Newest event wins across versions, whatever arrives last.
- **Consent:** `consent.outreach.status` granted = may call, revoked = do not contact, anything else = unknown (not called).
  If either version says do-not-contact, the member is do-not-contact. Contact history never goes backwards.
- **Phones:** v2 phones have no area code; 804 is assumed (Simone) and each such record is flagged
  (`v2_phone_area_code_assumed` in `/v1/status`). **Risk tier:** 1 Low, 2 Moderate, 3 High (no Very High in v2; quality lead to confirm).
- **Same key, different person:** in the sample, 3 of 4 v2 keys belong to a different name and birth year in v1. Such a row
  is held as a reject (`identity_conflict_across_versions`), never merged into that golden record; its opt-out still applies
  to the record already under that key (most restrictive). The hold is visible: lookup returns `holds` with the reason and
  since when, and `/v1/status` shows `identity_holds_open` and `oldest_identity_hold_days`, so someone chases Veridian.
  Held rows never block a page; the rest of it commits.
- **Mismatch report:** `/v1/status` and `/admin` count, per field, the members whose v1 and v2 values disagree.
- **Rollback:** set `ACCEPTED_SCHEMA_VERSIONS=1` and restart: v2 pages get 400, v1 keeps working, nothing else changes.
  To go back to the previous commit, first run `ALTER TABLE source_members ALTER COLUMN event_time TYPE date` (the
  previous code compares dates); the added columns are ignored by it. v2 rows already stored stay as they are.

## Assumptions (and who confirms)

| Assumption | Confirms |
|---|---|
| Opt-out and deceased are hard filters; unclear consent counts as opted out | Nadia |
| Gap weights, multi-gap bonus, risk points and the code-to-measure map live in `app/config.py` | Quality lead |
| Suppress members contacted in the last 7 days (`SUPPRESS_DAYS`) | Simone |
| Raw pages kept 90 days; rejected-row payloads blanked after the same window | Nadia |
| Orphan claims are kept and reported after 14 days | Simone |
| Missing from a delta does not mean disenrolled; only an end date would | Veridian |
| A page's `snapshot_date` is the event time of every row on it | Veridian |
| Default call-list length is 18 (23 care managers × 18 calls a day) | Simone |

## Defects found and how they are handled

In the data (all files profiled before building):
- **The same people under different IDs:** three nickname pairs (Mike/Michael twice, Cliff/Clifford), one spanning pages 1 and 2,
  two disagreeing on care manager → merged by the match key; survivor rule decides the care manager. 115 rows → 112 golden records.
- **Shared phone numbers:** 30 numbers used by more than one person (up to 4) → a phone never merges on its own; calls to a number
  shared with an opted-out or deceased member are flagged.
- **Formats:** phones as `(804) 555-01xx`, gap lists in no fixed order, 17 members never contacted. Simone warned of mixed date
  formats, blanks vs nulls and `+1` phones; these files use one format, but the parser accepts all of them, and everything is
  normalised before hashing, so a formatting-only resend is a no-op.
- **Consent and death:** 8 opted out, 3 deceased → never callable, whichever order versions arrive in.
- **Informational claim codes** (FLU, A1C-LAB) → stored, close nothing. A lab without its result does not prove glycemic control.
- **No outcome endpoint at the vendor** (per `metadata.json`) → outcomes are stored here.

In this service (found by two adversarial review rounds before submitting; each fixed with a regression test):
phone consent failing open on values like `"false"` or a missing key, a rejected row's opt-out lost for a new member or
overridden by a second bad row, one bad field type, NUL byte or odd digit failing a whole page, US-format contact times
read as "never contacted", the retention purge not scoped to the tenant, raw request paths in logs, no request size cap,
and an admin credential a browser could reuse to mint API sessions.

## What I cut (and the next step for each)

- **Steward workflow:** no merge/unmerge endpoints or redirects yet. Review and split candidates are listed; unmerge would move a
  source record to a new golden ID and keep an alias row so agents' old IDs still resolve.
- **Queue and workers:** ingest runs in the API process (see the architecture note).
- **A vendor pull client:** `scripts/load.py` posts the exported files with backoff on 429 and 5xx; a scheduled puller is next.
- **Fuzzy matching**, rate limiting on this API, and schema-version adapters (the next stage).

## Tests

27 tests in `tests/test_service.py`, against real Postgres (also in CI, `.github/workflows/ci.yml`), on a synthetic fixture:
replay changes nothing (counts, rejects, golden table) · reverse page and row order give the same golden table · concurrent
replays are safe · older snapshots never overwrite newer · opt-out and death win at equal time in any order · rejected rows still
opt members out, in any order · bad types, NUL bytes and odd digits are quarantined · phone consent fails closed ·
US-format contact times still suppress · retention stays inside the tenant · oversized bodies refused · nickname and `+1` phone merge, weaker matches go to
review · a changed identity is flagged for review · call-list exclusions, ranking and accent-free care manager names · claims close gaps
only after the snapshot, orphans apply later · tenant isolation on every endpoint · session expiry and forged tokens · no PHI in logs,
errors or 422s · failed ingests visible · health, admin, metrics.

## Run locally

```bash
docker run -d -p 5432:5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17
pip install -r requirements-dev.txt
TEST_DATABASE_URL=postgresql://postgres@localhost:5432/postgres pytest -q
KEY=$(openssl rand -hex 12); echo "$KEY"
export DATABASE_URL=postgresql://postgres@localhost:5432/postgres APP_SECRET=$(openssl rand -hex 32) TENANT_KEYS=demo:$KEY
uvicorn app.api:app --port 8000
# in a second terminal, with the vendor files copied into data/:
TENANT=demo TENANT_KEY=<the key printed above> python scripts/load.py http://localhost:8000 data/members_page_*.json data/recent_claims.json
```

The vendor files are not committed (`data/` is git-ignored). Code: `app/rules.py` (pure rules), `app/ingest.py`
(ingest and golden rebuild), `app/api.py` (HTTP), `app/db.py` (schema), `app/config.py` (every tunable).

## Architecture note: scaling to 5M records per tenant

Today the API ingests each page in one transaction under a per-tenant lock. At 5M records per tenant and about 120 feeds, I would split it in three:

1. **Thin ingest API:** validates the envelope, stores the raw page (object storage, with a row in `raw_pages`) and enqueues its ID.
2. **Queue and workers:** SQS or Kafka, partitioned by tenant. Workers run today's per-page transaction. One writer per tenant keeps merges deterministic; tenants run in parallel.
3. **Read API on replicas:** lookups and call lists are indexed reads. The 08:30 call lists can also be precomputed into a table.

**Backpressure.** When a tenant's queue depth or oldest message age passes a limit, the ingest API returns 429 with `Retry-After`. The loader already honours it. Pulls from Veridian go through a token bucket to stay under its 5 requests per second.

**Resumable backfill.** A `backfill_jobs` row (tenant, source, next page, status) holds a cursor. Each page commits atomically, and the cursor advances in the same transaction, so a crash resumes at the next page. Replaying a page is harmless because ingest is idempotent. Recomputes touch only the clusters a page changed, so a backfill never rescans the tenant. For a first full load I would `COPY` source rows in bulk and rebuild golden records in one set-based pass per tenant.

**What Postgres gives up.** Write throughput is bounded by one primary, so the largest tenants would need partitioning (by tenant, then by golden ID) or sharded Postgres (Citus). Matching is exact-key; fuzzy or probabilistic matching needs a search index or a matching service. Cross-tenant analytics belong in a warehouse fed by change data capture. In return we get transactions, unique keys and advisory locks, which make replays and concurrent pages safe.

## AI-usage note

I used Claude (Claude Code) as a pair programmer. Working from the kickoff answers, it profiled the five data files, drafted the design and wrote most of the code, tests, Dockerfile, Kubernetes manifest, CI and this README at my direction. I set the ground rules: fail closed on consent, merge by event time, least code that still scales. I also made the hosting, auth and storage calls and did the deploy steps that needed my accounts. Claude then ran three independent review agents that tried to break the service. They reproduced real bugs, such as phone consent failing open, each fixed with a regression test. The headline numbers were checked by loading the real files twice and again on the deployed service: 115 rows became 112 golden records, claims closed 4 gaps, and replays changed nothing.
