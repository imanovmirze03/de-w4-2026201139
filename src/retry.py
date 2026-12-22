import os
import random
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from http.client import IncompleteRead
from .common import emit


def http(url, timeout):
    try:
        with urlopen(url, timeout=timeout) as res:
            return res.status, res.headers, res.read()
    except HTTPError as exc:
        with exc:
            return exc.code, exc.headers, exc.read()


def request(url, day, page, transport=None, sleep=time.sleep, retries=None):
    retry_limit = int(os.getenv("W4_RETRIES", "6")) if retries is None else retries
    if not 0 <= retry_limit <= 15:
        raise ValueError("W4_RETRIES must be 0..15")
    for attempt in range(retry_limit + 1):
        try:
            status, headers, raw = (transport or http)(url, 5)
        except (URLError, TimeoutError, ConnectionError, IncompleteRead):
            status, headers, raw = 0, {}, b""
        again = status in (0, 429, 500, 502, 503, 504) and attempt < retry_limit
        value = headers.get("Retry-After", "")
        minimum = int(value) if value.isdecimal() else 0
        wait = round(max(minimum, min(8, .5 * 2**attempt)) + random.uniform(0, .25), 3) if again else 0
        emit("request", day=day, page=page, attempt=attempt+1, status=status,
             retry_after=value, wait_s=wait)
        if status == 200:
            return raw
        if not again:
            raise RuntimeError(f"day={day} page={page} status={status}")
        sleep(wait)
