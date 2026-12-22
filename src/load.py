import json
import sqlite3
from contextlib import closing
from .common import BASE, SENSORS, validate, emit

DB = BASE / "gold" / "readings.sqlite"
UPSERT = """INSERT INTO gold(sensor, day, avg_temp, max_pm25, hours_over35)
VALUES(?,?,?,?,?) ON CONFLICT(sensor,day) DO UPDATE SET
avg_temp=excluded.avg_temp, max_pm25=excluded.max_pm25, hours_over35=excluded.hours_over35"""


def load(day):
    validate(day)
    rows = json.loads((BASE / "gold" / day / "daily.json").read_text())
    if [(r[0], r[1]) for r in rows] != [(s, day) for s in SENSORS]:
        raise ValueError("Invalid Gold batch")
    with closing(sqlite3.connect(DB, timeout=20)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS gold(
            sensor TEXT NOT NULL, day TEXT NOT NULL, avg_temp REAL NOT NULL,
            max_pm25 REAL NOT NULL CHECK(max_pm25>=0),
            hours_over35 INTEGER NOT NULL CHECK(hours_over35 BETWEEN 0 AND 24),
            PRIMARY KEY(sensor,day))""")
        before = db.execute("SELECT COUNT(*) FROM gold").fetchone()[0]
        db.executemany(UPSERT, rows)
        after = db.execute("SELECT COUNT(*) FROM gold").fetchone()[0]
        daily = db.execute("SELECT COUNT(*) FROM gold WHERE day=?", (day,)).fetchone()[0]
        if daily != len(SENSORS):
            raise ValueError("Invalid daily count")
    emit("load", day=day, before=before, after=after, daily=daily, gold=rows)
    return after
