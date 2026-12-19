"""Resumable loader: posts export files to the service, backing off on 429/5xx.

Re-running is always safe (ingest is idempotent), so "resume" = run it again.
Usage: TENANT=granite-peak TENANT_KEY=... python scripts/load.py https://host data/members_page_*.json data/recent_claims.json
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request


def call(url, body=None, headers=None, attempts=6):
    data = json.dumps(body).encode() if body is not None else None
    for attempt in range(attempts):
        req = urllib.request.Request(url, data=data, method="POST",
                                     headers={"Content-Type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as err:
            if err.code != 429 and err.code < 500:
                raise SystemExit(f"{url}: HTTP {err.code} {err.read()[:200]!r}")
            wait = float(err.headers.get("Retry-After") or 2 ** attempt)
        except urllib.error.URLError:
            wait = 2 ** attempt  # cold start or network blip
        print(f"  retry in {wait:.0f}s", file=sys.stderr)
        time.sleep(wait)
    raise SystemExit(f"{url}: gave up after {attempts} attempts")


def main(base, files):
    basic = base64.b64encode(f'{os.environ["TENANT"]}:{os.environ["TENANT_KEY"]}'.encode()).decode()
    token = call(f"{base}/v1/session", headers={"Authorization": "Basic " + basic})["token"]
    auth = {"Authorization": "Bearer " + token}
    for path in files:
        kind = "claims" if "claim" in os.path.basename(path) else "members"
        result = call(f"{base}/v1/ingest/{kind}", json.load(open(path)), auth)
        print(os.path.basename(path), {k: result[k] for k in
              ("inserted", "updated", "unchanged", "rejected", "source_records", "golden_records")})
        time.sleep(0.2)  # stay under the vendor-style 5 requests/second


if __name__ == "__main__":
    main(sys.argv[1].rstrip("/"), sys.argv[2:])
