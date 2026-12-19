"""All tunables in one place. Business weights are assumptions for the quality lead to confirm."""
import os

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres@127.0.0.1:55432/granite_test")
# "tenant:key,tenant2:key2" — injected from a secret, never committed.
TENANT_KEYS = dict(p.split(":", 1) for p in os.environ.get("TENANT_KEYS", "").split(",") if ":" in p)
# Signs session tokens and keys golden IDs (HMAC). Required: no default, so it can never be a known value.
APP_SECRET = os.environ.get("APP_SECRET", "").encode()
if len(APP_SECRET) < 16:
    raise RuntimeError("APP_SECRET must be set to a random value of at least 16 characters")
SESSION_MINUTES = int(os.environ.get("SESSION_MINUTES", "15"))  # Nadia: sessions time out

SUPPRESS_DAYS = int(os.environ.get("SUPPRESS_DAYS", "7"))  # skip members contacted this recently
RAW_RETENTION_DAYS = int(os.environ.get("RAW_RETENTION_DAYS", "90"))  # raw payloads, Nadia to confirm
ORPHAN_DAYS = 14
# Schema versions accepted from Veridian. Rollback switch: set ACCEPTED_SCHEMA_VERSIONS=1 to refuse v2 pages.
ACCEPTED_SCHEMAS = {int(v) for v in os.environ.get("ACCEPTED_SCHEMA_VERSIONS", "1,2").split(",") if v.strip()}
DEFAULT_AREA_CODE = os.environ.get("DEFAULT_AREA_CODE", "804")  # v2 phones are 7 digits; every v1 phone is (804)
RISK_TIERS = {1: "Low", 2: "Moderate", 3: "High"}  # v2 has no "Very High": quality lead to confirm
OUTCOME_ALIASES = {"left_voicemail": "voicemail"}
GAP_BASELINE = os.environ.get("GAP_BASELINE", "2026-12-09")  # Simone: claims after the 12-09 list close gaps
MAX_BODY_BYTES = 2_000_000  # a vendor page is ~25 KB; refuse anything far larger before parsing it  # claims for unknown members are reported after this many days
MEASURE_YEAR = 2026

# Ranking (quality lead to confirm): GSD is an outcome measure, so it counts 3.
GAP_WEIGHTS = {"GSD": 3, "EED": 1, "BCS-E": 1}
EXTRA_GAP_BONUS = 1  # one call can close several gaps
RISK_POINTS = {"Very High": 3, "High": 2, "Moderate": 1, "Low": 0}

# Claims carry raw codes; only codes listed here close a measure. A1C-LAB stays unmapped:
# a lab without its result cannot show glycemic control.
CLAIM_CODE_TO_MEASURE = {"GSD": "GSD", "EED": "EED", "BCS-E": "BCS-E"}

OUTCOMES = {"reached", "no_answer", "voicemail", "wrong_number", "scheduled", "opted_out", "deceased"}

NICKNAMES = {
    "bill": "william", "billy": "william", "will": "william", "willy": "william",
    "mike": "michael", "mikey": "michael", "mick": "michael",
    "cliff": "clifford", "bob": "robert", "bobby": "robert", "rob": "robert",
    "kate": "katherine", "kathy": "katherine", "katie": "katherine",
    "liz": "elizabeth", "beth": "elizabeth", "betty": "elizabeth",
    "jon": "jonathan", "jim": "james", "jimmy": "james", "tom": "thomas",
    "dick": "richard", "rick": "richard", "stan": "stanley", "hal": "harold",
    "harry": "harold", "tony": "anthony", "alex": "alexander", "sam": "samuel",
}
