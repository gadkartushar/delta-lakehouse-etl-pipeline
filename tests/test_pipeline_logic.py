"""Run from the project root:  PYTHONPATH=src python -m unittest discover -s tests -v"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lakehouse import config, quality  # noqa: E402
from lakehouse.xml_flatten import flatten_records  # noqa: E402

GOOD = {
    "row_count": 3_000_000,
    "min__trip_distance": 0.0, "max__trip_distance": 120.5, "min__fare_amount": 0.0,
    "bronze_rows": 3_100_000, "valid_rows": 3_000_000, "rejected_rows": 100_000,
    "duplicate_rows": 0,
}
GOOD.update({f"null__{column}": 0 for column in config.REQUIRED_NON_NULL_COLUMNS})


class MonthTests(unittest.TestCase):
    def test_bounds_normal_and_december(self):
        self.assertEqual(config.month_bounds("2025-01"), ("2025-01-01", "2025-02-01"))
        self.assertEqual(config.month_bounds("2025-12"), ("2025-12-01", "2026-01-01"))

    def test_bad_month_rejected(self):
        for bad in ("2025-13", "2025-1", "202501", "abc"):
            with self.assertRaises(ValueError):
                config.validate_month(bad)


class QualityTests(unittest.TestCase):
    def test_default_gate_has_fifteen_rules(self):
        self.assertEqual(len(quality.default_rules()), 15)

    def test_good_batch_passes(self):
        res = quality.evaluate(GOOD, quality.default_rules())
        self.assertTrue(all(r["passed"] for r in res), res)

    def _failed(self, **overrides):
        m = {**GOOD, **overrides}
        return {r["name"] for r in quality.evaluate(m, quality.default_rules()) if not r["passed"]}

    def test_duplicates_fail(self):
        self.assertIn("duplicate_ratio", self._failed(duplicate_rows=50_000))

    def test_small_duplicate_rate_is_reported_but_allowed(self):
        self.assertNotIn("duplicate_ratio", self._failed(duplicate_rows=10_000))

    def test_input_counts_must_reconcile(self):
        self.assertIn("input_row_reconciliation", self._failed(valid_rows=2_999_999))

    def test_nulls_fail(self):
        self.assertIn("no_null_tpep_pickup_datetime", self._failed(null__tpep_pickup_datetime=5))

    def test_too_few_rows_fail(self):
        self.assertIn("min_row_count", self._failed(row_count=10))

    def test_negative_fare_fails(self):
        self.assertIn("fare_non_negative", self._failed(min__fare_amount=-3.5))

    def test_absurd_distance_fails(self):
        self.assertIn("distance_plausible", self._failed(max__trip_distance=250000.0))

    def test_too_many_rejected_rows_fail(self):
        self.assertIn("rejected_ratio", self._failed(rejected_rows=1_000_000))

    def test_missing_metric_fails_safely(self):
        m = {k: v for k, v in GOOD.items() if k != "row_count"}
        failed = {r["name"] for r in quality.evaluate(m, quality.default_rules()) if not r["passed"]}
        self.assertIn("min_row_count", failed)

    def test_gate_raises_and_writes_report(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(quality.QualityGateError):
                quality.run_gate({**GOOD, "duplicate_rows": 50_000}, quality.default_rules(), "2025-01", d)
            report = json.loads(Path(d, "2025-01.json").read_text())
            self.assertFalse(report["passed"])

    def test_gate_passes_and_writes_report(self):
        with tempfile.TemporaryDirectory() as d:
            quality.run_gate(GOOD, quality.default_rules(), "2025-01", d)
            self.assertTrue(json.loads(Path(d, "2025-01.json").read_text())["passed"])


SOCRATA_LIKE = """<?xml version="1.0" encoding="UTF-8"?>
<response>
  <row>
    <row _id="1" _uuid="a">
      <month_year>2024-01</month_year>
      <license_class>Yellow</license_class>
      <trips_per_day>200000</trips_per_day>
    </row>
    <row _id="2" _uuid="b">
      <month_year>2024-02</month_year>
      <license_class>Yellow</license_class>
      <trips_per_day></trips_per_day>
    </row>
  </row>
</response>
"""


class XmlTests(unittest.TestCase):
    def test_flatten_socrata_style(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d, "x.xml")
            f.write_text(SOCRATA_LIKE)
            recs = flatten_records(str(f))
        self.assertEqual(len(recs), 2)               # wrapper row skipped
        self.assertEqual(recs[0]["license_class"], "Yellow")
        self.assertEqual(recs[0]["id"], "1")          # attributes kept, snake_cased
        self.assertIsNone(recs[1]["trips_per_day"])   # empty element -> None


if __name__ == "__main__":
    unittest.main()
