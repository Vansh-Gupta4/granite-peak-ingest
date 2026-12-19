"""Pure functions: validation, normalisation, matching, survivorship, scoring. No I/O."""
import hashlib
import hmac
import json
import re
import unicodedata
from datetime import date, datetime, timezone

from . import config

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MEMBER_ID = re.compile(r"SYN-M-\d{6}")


class Reject(Exception):
    """A row we cannot trust. The message is a fixed reason code, never data."""


def norm_name(value):
    text = unicodedata.normalize("NFKD", value)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return re.sub(r"[^a-z]", "", text.lower())


def canon_first(value):
    name = norm_name(value)
    return config.NICKNAMES.get(name, name)


def phone10(value):
    """US numbers in any format -> 10 digits; anything else -> None (never a match key)."""
    digits = re.sub(r"\D", "", value) if isinstance(value, str) else ""
    if len(digits) == 7 and config.DEFAULT_AREA_CODE:  # v2 drops the area code
        digits = config.DEFAULT_AREA_CODE + digits
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None


def parse_date(value):
    """ISO or US dates; blank means null; anything else raises."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(str(value).strip()[:10], fmt).date()
        except ValueError:
            pass
    raise ValueError("unparseable date")


def parse_ts(value):
    """ISO-8601 timestamps -> aware UTC; blank or unparseable -> None (non-critical field)."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        ts = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        for fmt in ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M", "%m/%d/%Y"):
            try:
                ts = datetime.strptime(value.strip(), fmt)
                break
            except ValueError:
                pass
        else:
            return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def safety_signals(row):
    """Consent and death fail closed: only an explicit False means 'may contact'."""
    prefs = row.get("contact_prefs") if isinstance(row, dict) else None
    raw = prefs.get("do_not_contact") if isinstance(prefs, dict) else None
    consent_unknown = not isinstance(raw, bool)
    dnc = raw is not False
    dec = row.get("deceased_date") if isinstance(row, dict) else None
    dec = dec.strip() if isinstance(dec, str) else dec
    deceased = None if dec in (None, "") else str(dec)
    return dnc, consent_unknown, deceased


def from_v2(rec):
    """Map a Veridian v2 record onto the v1 shape, so one validator and one set of rules serve both."""
    if not isinstance(rec, dict):
        return rec
    sub = lambda key: rec.get(key) if isinstance(rec.get(key), dict) else {}  # noqa: E731
    name, contact, last = sub("name"), sub("contact"), sub("last_contact")
    outreach = sub("consent").get("outreach")
    status = outreach.get("status") if isinstance(outreach, dict) else None
    gaps = rec.get("care_gaps")
    tier = rec.get("risk_tier")
    outcome = last.get("outcome")
    return {
        "member_id": rec.get("member_key"),
        "first_name": name.get("given"), "last_name": name.get("family"),
        "birth_year": rec.get("birth_year"), "phone": contact.get("phone"),
        "preferred_language": contact.get("language"), "care_manager": rec.get("assigned_cm"),
        "risk_level": config.RISK_TIERS.get(tier) if type(tier) is int else None,
        "open_gaps": [g.get("measure") for g in gaps if isinstance(g, dict) and g.get("status") == "open"]
        if isinstance(gaps, list) else gaps,
        "last_contact_at": last.get("at"),
        "last_contact_outcome": config.OUTCOME_ALIASES.get(outcome, outcome),
        # granted -> may contact; revoked -> opted out; anything else -> unknown, which fails closed
        "contact_prefs": {"phone": status == "granted", "do_not_contact": {"granted": False, "revoked": True}.get(status)},
        "deceased_date": rec.get("date_of_death"),
        "record_updated_at": rec.get("record_updated_at"),
        "phone_area_assumed": isinstance(contact.get("phone"), str)
        and len(re.sub(r"\D", "", contact["phone"])) == 7,
    }


def held_signals(row):
    """For rows we reject: only explicit signals tighten an existing record (a blank row can't opt anyone out)."""
    prefs = row.get("contact_prefs")
    raw = prefs.get("do_not_contact") if isinstance(prefs, dict) else None
    _, _, deceased = safety_signals(row)
    return raw is not None and raw is not False, deceased


def clean_member(row):
    """Validate one vendor row. Raises Reject(reason) for rows we cannot store."""
    if not isinstance(row, dict):
        raise Reject("not_an_object")
    mid = row.get("member_id")
    if not isinstance(mid, str) or not MEMBER_ID.fullmatch(mid.strip()):
        raise Reject("bad_member_id")
    first, last = row.get("first_name"), row.get("last_name")
    if not (isinstance(first, str) and first.strip() and isinstance(last, str) and last.strip()):
        raise Reject("missing_name")
    by = row.get("birth_year")
    if isinstance(by, bool) or not isinstance(by, (int, str)) or not str(by).strip().isdecimal():
        raise Reject("bad_birth_year")
    by = int(str(by).strip())
    if not 1900 <= by <= config.MEASURE_YEAR:
        raise Reject("bad_birth_year")
    gaps = row.get("open_gaps") or []
    if not isinstance(gaps, list):
        raise Reject("bad_open_gaps")
    for field in ("preferred_language", "care_manager", "risk_level", "last_contact_outcome"):
        if row.get(field) is not None and not isinstance(row.get(field), str):
            raise Reject("bad_" + field)  # quarantine the row instead of failing the whole page
    prefs = row.get("contact_prefs") if isinstance(row.get("contact_prefs"), dict) else {}
    dnc, consent_unknown, deceased = safety_signals(row)
    rec = {
        "member_id": mid.strip(),
        "first_name": first.strip(), "last_name": last.strip(),
        "first_canon": canon_first(first), "last_norm": norm_name(last),
        "birth_year": by, "phone10": phone10(row.get("phone")),
        "language": (row.get("preferred_language") or None),
        "care_manager": (row.get("care_manager") or "").strip() or None,
        "risk_level": row.get("risk_level") or None,
        "open_gaps": sorted({g.strip().upper() for g in gaps if isinstance(g, str) and g.strip()}),
        "last_contact_at": parse_ts(row.get("last_contact_at")),
        "last_contact_outcome": row.get("last_contact_outcome") or None,
        "phone_ok": prefs.get("phone") is True,  # missing, "false", "N", 0 or null never mean consent
        "dnc": dnc, "consent_unknown": consent_unknown, "deceased_date": deceased,
    }
    rec["match_key"] = match_key(rec)
    rec["content_hash"] = content_hash(rec)
    return rec


def content_hash(rec):
    """Hash of the normalised record, so formatting-only resends are no-ops."""
    body = {k: (v.isoformat() if isinstance(v, (date, datetime)) else v)
            for k, v in rec.items() if k not in ("content_hash", "event_time")}
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def match_key(rec):
    """Auto-merge only on name + birth year + phone. No phone, no auto-merge."""
    if not rec["phone10"]:
        return None
    return f'{rec["last_norm"]}|{rec["birth_year"]}|{rec["first_canon"]}|{rec["phone10"]}'


def mint_golden_id(tenant, key):
    """Keyed hash: stable for a key, not computable from PHI without the server secret."""
    digest = hmac.new(config.APP_SECRET, f"{tenant}|{key}".encode(), hashlib.sha256).hexdigest()
    return "G-" + digest[:16]


def version_rank(rec):
    """Newer event time wins; then later contact; exact ties go to the higher content hash."""
    return (rec["event_time"], rec["last_contact_at"] or EPOCH, rec["content_hash"])


SAFETY = ("dnc", "consent_unknown", "deceased_date")


def merge_versions(old, new):
    """Keep the newer version of a source record, but safety flags only ever tighten."""
    keep = dict(new if version_rank(new) > version_rank(old) else old)
    keep["dnc"] = old["dnc"] or new["dnc"]
    keep["consent_unknown"] = old["consent_unknown"] or new["consent_unknown"]
    keep["deceased_date"] = old["deceased_date"] or new["deceased_date"]
    contact = max((keep, old, new), key=lambda r: r["last_contact_at"] or EPOCH)  # contacts never un-happen
    keep["last_contact_at"], keep["last_contact_outcome"] = contact["last_contact_at"], contact["last_contact_outcome"]
    if old["event_time"] == new["event_time"]:  # same snapshot disagrees: the stricter consent wins
        keep["phone_ok"] = old["phone_ok"] and new["phone_ok"]
    return keep


def pick_survivor(members):
    """Survivor = newest snapshot, then latest contact, then lowest member_id. Returns (rec, rule)."""
    ranked = sorted(members, key=lambda m: m["member_id"])
    ranked.sort(key=lambda m: (m["event_time"], m["last_contact_at"] or EPOCH), reverse=True)
    if len(ranked) == 1:
        return ranked[0], "single_record"
    a, b = ranked[0], ranked[1]
    if a["event_time"] != b["event_time"]:
        return a, "newest_snapshot"
    if (a["last_contact_at"] or EPOCH) != (b["last_contact_at"] or EPOCH):
        return a, "latest_contact"
    return a, "lowest_member_id"


def score(open_gaps, risk_level):
    known = [g for g in open_gaps if g in config.GAP_WEIGHTS]
    return (sum(config.GAP_WEIGHTS[g] for g in known)
            + config.EXTRA_GAP_BONUS * max(0, len(known) - 1)
            + config.RISK_POINTS.get(risk_level or "", 0))


def cm_key(name):
    """'Engström K.', ' engstrom k. ' and 'ENGSTRÖM  K.' are the same care manager."""
    text = unicodedata.normalize("NFKD", name or "")
    text = "".join(ch for ch in text if not "\u0300" <= ch <= "\u036f")  # Latin accents only
    return " ".join(text.casefold().split())
