import argparse
import os
import io
import http.client
from pathlib import Path


def in_process(url, timeout):
    """Execute the actual HTTP handler using byte streams, without opening a TCP port."""
    from urllib.parse import urlsplit
    from mock_api_w4 import H
    u = urlsplit(url)
    class Stream:
        def __init__(self):
            self.incoming = io.BytesIO(f"GET {u.path}?{u.query} HTTP/1.0\r\nHost: localhost\r\n\r\n".encode())
            self.outgoing = io.BytesIO()
        def makefile(self, *args, **kwargs):
            return self.incoming
        def sendall(self, data):
            self.outgoing.write(data)
    stream = Stream()
    H(stream, ("127.0.0.1", 8000), None)
    stream.incoming = io.BytesIO(stream.outgoing.getvalue())
    response = http.client.HTTPResponse(stream)
    response.begin()
    return response.status, response.headers, response.read()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--in-process", action="store_true")
    parser.add_argument("--demo", action="store_true", help="Only one day, twice")
    args = parser.parse_args()
    os.environ["W4_MODE"] = "in-process" if args.in_process else "http"
    from src.common import DAYS, SID, emit
    from src.extract import extract
    from src.transform import transform
    from src.load import load
    emit("start", scope="demo" if args.demo else "week")
    counts = []
    for day in [DAYS[0]] + (DAYS[:1] if args.demo else DAYS):
        extract(day, in_process if args.in_process else None)
        transform(day)
        counts.append(load(day))
        if len(counts) <= 2:
            print(f"ID {SID} | {day} | run {len(counts)} | COUNT(*) = {counts[-1]}")
    if counts[0] != counts[1]:
        raise ValueError("COUNT changed")
    emit("idempotent", first=counts[0], second=counts[1])
    print(f"ID {SID} | 2026-11-01 | COUNT(*) {counts[0]} -> {counts[1]} | OK")
