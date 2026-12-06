import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from pulse.run import output_age


class PulseFreshness(TestCase):
    def test_missing_and_empty_snapshots_keep_aging(self):
        with TemporaryDirectory() as directory:
            snapshot = Path(directory) / "data.json"
            self.assertEqual(output_age(snapshot, 150, 100), (100, 50))
            snapshot.write_text('{"minutes":[]}')
            self.assertEqual(output_age(snapshot, 230, 100), (100, 130))

    def test_fresh_buckets_reset_age_without_moving_backwards(self):
        with TemporaryDirectory() as directory:
            snapshot = Path(directory) / "data.json"
            snapshot.write_text(json.dumps({"minutes": [{"minute_epoch": 180}]}))
            self.assertEqual(output_age(snapshot, 210, 100), (210, 0))
            snapshot.write_text(json.dumps({"minutes": [{"minute_epoch": 60}]}))
            self.assertEqual(output_age(snapshot, 270, 210), (210, 60))
