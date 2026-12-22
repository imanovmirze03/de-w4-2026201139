import datetime as dt
import json
import math
from .common import BASE, CITY, SENSORS, validate, atomic, emit


def transform(day):
    import pyarrow as pa
    import pyarrow.parquet as pq
    validate(day)
    folder = BASE / "bronze" / day
    sizes = json.loads((folder / "manifest.json").read_text())
    data, seen = [], set()
    for i, n in enumerate(sizes, 1):
        rows = json.loads((folder / f"page_{i}.json").read_text())["items"]
        if len(rows) != n:
            raise ValueError("Page size changed")
        for r in rows:
            ts = dt.datetime.fromisoformat(r["ts"])
            key = (r["sensor"], ts.hour)
            if (ts.date().isoformat() != day or ts.minute or ts.second or ts.microsecond or ts.tzinfo
                    or r["city"] != CITY or r["sensor"] not in SENSORS or key in seen
                    or not math.isfinite(r["temp_c"]) or not math.isfinite(r["pm25"]) or r["pm25"] < 0):
                raise ValueError(f"Invalid reading {key}")
            seen.add(key)
            data.append(dict(r, ts=ts))
    if len(seen) != 144:
        raise ValueError("Incomplete hours")
    schema = pa.schema([("sensor", pa.string()), ("city", pa.string()), ("ts", pa.timestamp("s")),
                        ("temp_c", pa.float64()), ("pm25", pa.float64())])
    table = pa.Table.from_pylist(data, schema=schema)
    buf = pa.BufferOutputStream()
    pq.write_table(table, buf, compression="snappy")
    path = BASE / "silver" / day / "readings.parquet"
    atomic(path, buf.getvalue().to_pybytes())
    stored = pq.read_table(path).to_pylist()
    gold = []
    for s in SENSORS:
        group = [r for r in stored if r["sensor"] == s]
        gold.append([s, day, round(math.fsum(r["temp_c"] for r in group)/24, 6),
                     max(r["pm25"] for r in group), sum(r["pm25"] > 35 for r in group)])
    atomic(BASE / "gold" / day / "daily.json", json.dumps(gold).encode())
    emit("transform", day=day, rows=len(data), sensors=len(gold))


if __name__ == "__main__":
    import sys
    transform(sys.argv[1])
