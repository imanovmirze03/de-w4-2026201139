import datetime as dt
import logging
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = Path(os.environ.get("W4_DATA", ROOT)).resolve()
SID = 2026201139
CITY = "Şəki"
SENSORS = [f"S52-{i}" for i in range(1, 7)]
DAYS = [f"2026-11-{d:02d}" for d in range(1, 8)]
LOG = BASE / "logs" / "pipeline.log"


def validate(day):
    if dt.date.fromisoformat(day).isoformat() != day:
        raise ValueError("Use YYYY-MM-DD")


def emit(event, **fields):
    logger = logging.getLogger("w4.pipeline")
    if not logger.handlers:
        LOG.parent.mkdir(exist_ok=True, parents=True)
        logger.addHandler(logging.FileHandler(LOG, encoding="utf-8"))
        logger.propagate = False
        logger.setLevel(logging.INFO)
    row = dict(time=dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds"),
               id=SID, mode=os.getenv("W4_MODE", "http"), event=event, **fields)
    logger.info(json.dumps(row, ensure_ascii=False))
    print(event, fields, flush=True)


def atomic(path, data):
    path.parent.mkdir(exist_ok=True, parents=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(data)
    tmp.replace(path)
