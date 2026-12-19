"""Tests run against real Postgres (TEST_DATABASE_URL) with a synthetic fixture: no vendor data."""
import base64
import os

os.environ["DATABASE_URL"] = os.environ.get("TEST_DATABASE_URL", "postgresql://postgres@127.0.0.1:55432/granite_test")
os.environ["TENANT_KEYS"] = "tenant-a:key-a,tenant-b:key-b"
os.environ["APP_SECRET"] = "test-secret-not-for-production-0123456789"

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import text  # noqa: E402

from app import db  # noqa: E402
from app.api import app  # noqa: E402

SNAP = "2026-12-09"


def member(mid, first, last, by=1950, phone="(555) 201-0001", cm="Alpha A.", gaps=("GSD",),
           dnc=False, deceased=None, last_contact=None, outcome=None, risk="High", prefs=None):
    return {"member_id": mid, "first_name": first, "last_name": last, "sex": "F", "birth_year": by,
            "preferred_language": "en", "phone": phone, "care_manager": cm, "risk_level": risk,
            "open_gaps": list(gaps), "last_contact_at": last_contact, "last_contact_outcome": outcome,
            "contact_prefs": prefs if prefs is not None else {"phone": True, "sms": False, "do_not_contact": dnc},
            "deceased_date": deceased}


def page(rows, snapshot=SNAP, n=1):
    return {"snapshot_date": snapshot, "page": n, "page_size": 50, "total_pages": 2, "next_page": None, "data": rows}


def base_pages():
    p1 = page([
        member("SYN-M-000001", "Bill", "Testperson", phone="(555) 201-0001", cm="Alpha A.", gaps=("GSD", "EED")),
        member("SYN-M-000003", "William", "Testperson", phone="(555) 201-0099", cm="Alpha A."),
        member("SYN-M-000004", "Jane", "Sharedphone", by=1970, phone="(555) 201-0004", gaps=("BCS-E",)),
        member("SYN-M-000005", "John", "Sharedphone", by=1970, phone="(555) 201-0004", gaps=("EED",), risk="Low"),
        {"member_id": "SYN-M-000666", "first_name": "", "last_name": "Broken"},  # rejected: no first name
    ], n=1)
    p2 = page([
        member("SYN-M-000002", "William", "Testperson", phone="+1 555-201-0001", cm="Beta B.", gaps=("EED",)),
        member("SYN-M-000006", "Olive", "Optedout", phone="(555) 201-0006", dnc=True),
        member("SYN-M-000007", "Dora", "Deceased", phone="(555) 201-0007", deceased="2026-11-07"),
        member("SYN-M-000008", "Nora", "Noconsent", phone="(555) 201-0008", prefs={}),
        member("SYN-M-000009", "Rita", "Recent", phone="(555) 201-0009", gaps=("GSD", "EED", "BCS-E")),
        member("SYN-M-000010", "Lou", "Lowscore", phone="(555) 201-0007", gaps=("BCS-E",), risk="Low"),
    ], n=2)
    return [p1, p2]


@pytest.fixture(autouse=True)
def clean_db():
    db.init_schema()
    with db.engine.begin() as conn:
        conn.execute(text("TRUNCATE " + ", ".join(db.TABLES) + " RESTART IDENTITY"))
    yield


@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c


def basic(tenant, key):
    return {"Authorization": "Basic " + base64.b64encode(f"{tenant}:{key}".encode()).decode()}


def login(client, tenant="tenant-a"):
    r = client.post("/v1/session", json={"tenant": tenant, "key": "key-" + tenant[-1]})
    assert r.status_code == 200
    return {"Authorization": "Bearer " + r.json()["token"]}


def load(client, headers, pages):
    return [client.post("/v1/ingest/members", json=p, headers=headers).json() for p in pages]
