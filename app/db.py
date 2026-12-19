"""Postgres engine and schema. Every table is keyed by tenant first."""
from sqlalchemy import create_engine, text

from . import config

URL = config.DATABASE_URL.replace("postgres://", "postgresql://", 1).replace(
    "postgresql://", "postgresql+psycopg://", 1)
# hide_parameters: database errors must never echo member data into logs.
engine = create_engine(URL, hide_parameters=True, pool_pre_ping=True, pool_size=5)

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_pages (
  tenant text NOT NULL, body_hash text NOT NULL, kind text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(), body jsonb NOT NULL,
  PRIMARY KEY (tenant, body_hash));
CREATE TABLE IF NOT EXISTS ingest_runs (
  run_id bigserial PRIMARY KEY, tenant text NOT NULL, kind text NOT NULL, source text NOT NULL,
  snapshot_date date, page int, body_hash text NOT NULL, replay boolean NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now(), status text NOT NULL,
  rows_in int NOT NULL DEFAULT 0, inserted int NOT NULL DEFAULT 0, updated int NOT NULL DEFAULT 0,
  unchanged int NOT NULL DEFAULT 0, rejected int NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS ingest_runs_by_tenant ON ingest_runs (tenant, run_id DESC);
CREATE TABLE IF NOT EXISTS source_members (
  tenant text NOT NULL, source text NOT NULL, member_id text NOT NULL,
  event_time timestamptz NOT NULL, content_hash text NOT NULL,
  first_name text NOT NULL, last_name text NOT NULL, first_canon text NOT NULL,
  last_norm text NOT NULL, birth_year int NOT NULL, phone10 text, language text,
  care_manager text, risk_level text, open_gaps text[] NOT NULL,
  last_contact_at timestamptz, last_contact_outcome text, phone_ok boolean NOT NULL,
  dnc boolean NOT NULL, consent_unknown boolean NOT NULL, deceased_date text,
  match_key text, golden_id text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, source, member_id));
CREATE INDEX IF NOT EXISTS sm_member ON source_members (tenant, member_id);
CREATE INDEX IF NOT EXISTS sm_golden ON source_members (tenant, golden_id);
CREATE INDEX IF NOT EXISTS sm_key ON source_members (tenant, match_key);
CREATE INDEX IF NOT EXISTS sm_name ON source_members (tenant, last_norm, birth_year);
CREATE TABLE IF NOT EXISTS golden_members (
  tenant text NOT NULL, golden_id text NOT NULL, member_ids text[] NOT NULL,
  survivor_member_id text NOT NULL, survivor_rule text NOT NULL,
  first_name text NOT NULL, last_name text NOT NULL, birth_year int NOT NULL, phone10 text,
  language text, care_manager text, cm_key text, risk_level text,
  open_gaps text[] NOT NULL, closed_gaps text[] NOT NULL, gap_snapshot date NOT NULL,
  last_contact_at timestamptz, last_contact_outcome text,
  dnc boolean NOT NULL, deceased boolean NOT NULL, phone_ok boolean NOT NULL,
  consent_unknown boolean NOT NULL, score int NOT NULL,
  PRIMARY KEY (tenant, golden_id));
CREATE INDEX IF NOT EXISTS gm_call_list ON golden_members (tenant, cm_key, score DESC);
CREATE INDEX IF NOT EXISTS gm_phone ON golden_members (tenant, phone10);
CREATE TABLE IF NOT EXISTS claims (
  tenant text NOT NULL, member_id text NOT NULL, code text NOT NULL, service_date date NOT NULL,
  received_date date, note text, first_seen timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, member_id, code, service_date));
CREATE TABLE IF NOT EXISTS outcomes (
  tenant text NOT NULL, golden_id text NOT NULL, at timestamptz NOT NULL, outcome text NOT NULL,
  PRIMARY KEY (tenant, golden_id, at, outcome));
CREATE TABLE IF NOT EXISTS rejects (
  tenant text NOT NULL, row_hash text NOT NULL, kind text NOT NULL, reason text NOT NULL,
  first_run bigint NOT NULL, last_run bigint NOT NULL, row_data jsonb NOT NULL,
  PRIMARY KEY (tenant, row_hash));
DO $$ BEGIN
  IF (SELECT data_type FROM information_schema.columns
      WHERE table_name = 'source_members' AND column_name = 'event_time') = 'date' THEN
    ALTER TABLE source_members ALTER COLUMN event_time TYPE timestamptz USING (event_time::timestamp AT TIME ZONE 'UTC');
  END IF;
END $$;
ALTER TABLE source_members ADD COLUMN IF NOT EXISTS schema_version smallint NOT NULL DEFAULT 1;
ALTER TABLE source_members ADD COLUMN IF NOT EXISTS phone_area_assumed boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS version_mismatches (
  tenant text NOT NULL, member_id text NOT NULL, fields text[] NOT NULL, first_seen timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant, member_id, fields));
ALTER TABLE rejects ADD COLUMN IF NOT EXISTS member_id text;
ALTER TABLE rejects ADD COLUMN IF NOT EXISTS held_dnc boolean NOT NULL DEFAULT false;
ALTER TABLE rejects ADD COLUMN IF NOT EXISTS held_deceased text;
ALTER TABLE rejects ADD COLUMN IF NOT EXISTS first_seen timestamptz NOT NULL DEFAULT now();
DROP INDEX IF EXISTS rejects_member;
CREATE INDEX IF NOT EXISTS rejects_by_member ON rejects (tenant, member_id);
"""

TABLES = ("raw_pages", "ingest_runs", "source_members", "golden_members", "claims", "outcomes", "rejects",
          "version_mismatches")


def init_schema():
    with engine.begin() as conn:
        conn.execute(text("SELECT pg_advisory_xact_lock(424242)"))  # concurrent boots
        conn.exec_driver_sql(SCHEMA)


def lock_tenant(conn, tenant):
    """Serialise writes per tenant for this transaction (released on commit or rollback)."""
    conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:t))"), {"t": tenant})
