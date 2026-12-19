"""Data quality gate.

Spark only computes a small dict of metrics (see silver.profile_batch). The rules are evaluated in
plain Python, so they are easy to unit-test and to explain in an interview.
"""
import json
from pathlib import Path

from lakehouse import config


class QualityGateError(Exception):
    """Raised when one or more rules fail; the pipeline (and the Airflow task) stops."""


def default_rules() -> list:
    return [
        {"name": "min_row_count", "type": "min", "metric": "row_count", "value": config.MIN_ROWS},
        {"name": "input_row_reconciliation", "type": "sum_equals", "left": "valid_rows",
         "right": "rejected_rows", "expected_metric": "bronze_rows"},
        *[{"name": f"no_null_{column}", "type": "max", "metric": f"null__{column}", "value": 0}
          for column in config.REQUIRED_NON_NULL_COLUMNS],
        {"name": "duplicate_ratio", "type": "max_ratio", "num": "duplicate_rows", "den": "valid_rows",
         "value": config.MAX_DUPLICATE_RATIO},
        {"name": "distance_non_negative", "type": "min", "metric": "min__trip_distance", "value": 0},
        {"name": "distance_plausible", "type": "max", "metric": "max__trip_distance", "value": 1000},
        {"name": "fare_non_negative", "type": "min", "metric": "min__fare_amount", "value": 0},
        {"name": "rejected_ratio", "type": "max_ratio", "num": "rejected_rows", "den": "bronze_rows",
         "value": config.MAX_REJECTED_RATIO},
    ]


def evaluate(metrics: dict, rules: list) -> list:
    results = []
    for r in rules:
        t = r["type"]
        if t == "equals":
            actual, expected = metrics.get(r["metric"]), metrics.get(r["other"])
            ok = actual is not None and actual == expected
        elif t == "sum_equals":
            left, right = metrics.get(r["left"]), metrics.get(r["right"])
            expected = metrics.get(r["expected_metric"])
            actual = left + right if left is not None and right is not None else None
            ok = actual is not None and expected is not None and actual == expected
        elif t == "max_ratio":
            den = metrics.get(r["den"])
            actual = (metrics.get(r["num"], 0) / den) if den else None
            expected, ok = f"<= {r['value']}", actual is not None and actual <= r["value"]
        else:
            actual = metrics.get(r["metric"])
            if t == "min":
                expected, ok = f">= {r['value']}", actual is not None and actual >= r["value"]
            elif t == "max":
                expected, ok = f"<= {r['value']}", actual is not None and actual <= r["value"]
            else:
                raise ValueError(f"Unknown rule type: {t}")
        results.append({"name": r["name"], "passed": bool(ok), "actual": actual, "expected": expected})
    return results


def run_gate(metrics: dict, rules: list, month: str, report_dir=None) -> list:
    results = evaluate(metrics, rules)
    out_dir = Path(report_dir or config.REPORT_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    report = {"month": month, "passed": all(r["passed"] for r in results), "metrics": metrics, "results": results}
    (out_dir / f"{month}.json").write_text(json.dumps(report, indent=2, default=str))
    failed = [r for r in results if not r["passed"]]
    if failed:
        lines = [f"  {r['name']}: actual={r['actual']} expected {r['expected']}" for r in failed]
        raise QualityGateError(f"{len(failed)} quality check(s) failed for {month}:\n" + "\n".join(lines))
    return results
