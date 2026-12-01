"""Fetch public GB market data from Elexon's Insights API (no key needed).

Raw responses are cached as JSON per dataset and day, so a re-run never
downloads the same day twice.
"""
import json
import time
from datetime import date, timedelta
from pathlib import Path

import requests

BASE = "https://data.elexon.co.uk/bmrs/api/v1"
RAW = Path(__file__).resolve().parent.parent / "data" / "raw"


def _get(url, params, tries=4):
    for i in range(tries):
        r = requests.get(url, params=params, timeout=60)
        if r.status_code == 200:
            return r.json()
        time.sleep(2 ** i)
    r.raise_for_status()


def _cached(dataset, day, fetch):
    path = RAW / dataset / f"{day.isoformat()}.json"
    if path.exists():
        return json.loads(path.read_text())
    rows = fetch()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows))
    return rows


def published_on(dataset, day):
    """Every row of a dataset published on a given day (all versions kept)."""
    def fetch():
        return _get(f"{BASE}/datasets/{dataset}/stream", {
            "publishDateTimeFrom": f"{day}T00:00Z",
            "publishDateTimeTo": f"{day + timedelta(days=1)}T00:00Z",
        })
    return _cached(dataset, day, fetch)


def market_index(day):
    """Half-hourly market index price (APX) for one settlement date."""
    def fetch():
        d = _get(f"{BASE}/balancing/pricing/market-index", {
            "from": f"{day}T00:00Z", "to": f"{day + timedelta(days=1)}T00:00Z",
            "dataProviders": "APXMIDP",
        })
        return d["data"]
    return _cached("MID", day, fetch)


def days(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)
