import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from scooter_pipeline.pipeline import extract, run, summarize, transform  # noqa: E402


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.csv = self.dir / "trips.csv"
        self.csv.write_text(
            "trip_id,scooter_id,start_time,duration_min,distance_km\n"
            "t1,S1,2026-12-18T08:00,10,5.0\n"
            "t2,S1,2026-12-18T09:00,20,6.0\n"
            "t3,S2,2026-12-18T10:00,15,3.0\n",
            encoding="utf-8",
        )

    def tearDown(self):
        self.tmp.cleanup()

    def test_transform_computes_avg_speed(self):
        trips = transform(extract(self.csv))
        self.assertEqual(trips[0]["avg_speed_kmh"], 30.0)

    def test_transform_zero_duration_is_safe(self):
        trips = transform([{"trip_id": "t", "scooter_id": "S", "start_time": "x", "duration_min": "0", "distance_km": "1"}])
        self.assertEqual(trips[0]["avg_speed_kmh"], 0.0)

    def test_extract_rejects_missing_columns(self):
        bad = self.dir / "bad.csv"
        bad.write_text("trip_id,scooter_id\n", encoding="utf-8")
        with self.assertRaises(ValueError):
            extract(bad)

    def test_summarize(self):
        summary = summarize(transform(extract(self.csv)))
        self.assertEqual(summary["total_trips"], 3)
        self.assertEqual(summary["per_scooter"]["S1"]["trips"], 2)
        self.assertEqual(summary["per_scooter"]["S1"]["distance_km"], 11.0)

    def test_run_writes_json(self):
        out = self.dir / "out" / "summary.json"
        summary = run(self.csv, out)
        self.assertEqual(json.loads(out.read_text(encoding="utf-8")), summary)


if __name__ == "__main__":
    unittest.main()
