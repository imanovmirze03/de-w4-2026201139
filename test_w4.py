import tempfile
import os
import unittest
from unittest.mock import patch
import json

temp = tempfile.TemporaryDirectory()
os.environ["W4_DATA"] = temp.name
from src.retry import request
from src.extract import pages, extract
from src.transform import transform
from src.load import load
from src.common import DAYS, BASE
from run import in_process
from mock_api_w4 import readings


class Tests(unittest.TestCase):
    def test_retry_after_and_timeout(self):
        results = iter([(429, {"Retry-After":"2"}, b""), (503, {}, b""), (200, {}, b"ok")])
        waits = []
        def fake(url, timeout):
            self.assertEqual(timeout, 5)
            return next(results)
        self.assertEqual(request("", DAYS[0], 1, fake, waits.append, 2), b"ok")
        self.assertTrue(2 <= waits[0] <= 2.25 and 1 <= waits[1] <= 1.25)

    def test_404(self):
        with self.assertRaises(RuntimeError):
            request("", DAYS[0], 1, lambda *_:(404, {}, b""), self.fail)

    def test_limit(self):
        def fail(*args):
            raise TimeoutError()
        waits = []
        with self.assertRaises(RuntimeError):
            request("", DAYS[0], 1, fail, waits.append, 2)
        self.assertEqual(len(waits), 2)

    @patch("mock_api_w4.random.random", return_value=.9)
    def test_exact_pages(self, _):
        data = list(pages(DAYS[1], lambda url,*args:in_process(url, 5)[2], size=24))
        self.assertEqual(len(data), 6)

    @patch("mock_api_w4.random.random", return_value=.9)
    def test_reload_and_duplicate(self, _):
        d = DAYS[0]
        for i in range(2):
            extract(d, in_process)
            transform(d)
            self.assertEqual(load(d), 6)
        path = BASE / "bronze" / d / "page_1.json"
        page = json.loads(path.read_text())
        page["items"][1] = page["items"][0]
        path.write_text(json.dumps(page))
        with self.assertRaises(ValueError):
            transform(d)

if __name__ == "__main__":
    unittest.main()
