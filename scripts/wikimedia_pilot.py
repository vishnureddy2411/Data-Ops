"""Capture a small, redacted batch from Wikipedia's public recent-changes API."""

import argparse
import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ENDPOINT = "https://en.wikipedia.org/w/api.php"
SAMPLE_SIZE = 80


def capture(path):
    query = urlencode({
        "action": "query", "list": "recentchanges", "rctype": "edit",
        "rcprop": "ids|sizes", "rclimit": SAMPLE_SIZE, "format": "json",
    })
    request = Request(f"{ENDPOINT}?{query}", headers={
        "User-Agent": "DataOpsSentinel/0.4 (https://github.com/vishnureddy2411/Data-Ops)",
    })
    with urlopen(request, timeout=12) as response:
        body = response.read(128_001)
    if len(body) > 128_000:
        raise ValueError("Wikipedia response exceeded the expected size")
    changes = json.loads(body)["query"]["recentchanges"]
    if len(changes) != SAMPLE_SIZE or len({change["rcid"] for change in changes}) != SAMPLE_SIZE:
        raise ValueError("Expected 80 distinct public edits")
    records = [{"old_bytes": item["oldlen"], "new_bytes": item["newlen"]} for item in reversed(changes)]
    if any(type(size) is not int or not 0 <= size <= 1_000_000_000
           for record in records for size in record.values()):
        raise ValueError("Unexpected Wikipedia size metadata")
    path.write_text(json.dumps(records))
    print(f"Captured {len(records)} public Wikipedia edit-size observations.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    capture(parser.parse_args().path)
