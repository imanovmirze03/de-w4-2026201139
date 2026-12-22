import json
from urllib.parse import urlencode
from .common import BASE, CITY, validate, atomic, emit

URL = "http://127.0.0.1:8000/v1/readings"


def pages(day, fetch, size=20):
    validate(day)
    if size < 1:
        raise ValueError("per_page")
    for page in range(1, 101):
        url = URL + "?" + urlencode(dict(date=day, page=page, per_page=size))
        raw = fetch(url, day, page)
        doc = json.loads(raw)
        rows = doc["items"]
        if doc["city"] != CITY or doc["page"] != page or not isinstance(rows, list) or len(rows) > size:
            raise ValueError("Invalid page")
        if not rows:
            return
        yield page, raw, len(rows)
        if len(rows) < size:
            return
    raise ValueError("Unexpected pagination limit")


def extract(day, transport=None):
    from .retry import request
    validate(day)
    folder = BASE / "bronze" / day
    marker = folder / "manifest.json"
    marker.unlink(missing_ok=True)
    def fetch(url, day, page):
        return request(url, day, page, transport=transport)
    counts = []
    for page, raw, n in pages(day, fetch):
        atomic(folder / f"page_{page}.json", raw)
        counts.append(n)
    if sum(counts) != 144:
        raise ValueError("Incomplete batch")
    atomic(marker, json.dumps(counts).encode())
    emit("extract", day=day, pages=len(counts), rows=sum(counts), sizes=counts)
