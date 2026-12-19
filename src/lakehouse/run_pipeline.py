"""Command line entry point. Each stage is a separate command so Airflow can run them as tasks.

  python -m lakehouse.run_pipeline --stage all --month 2025-01
  python -m lakehouse.run_pipeline --stage bronze|silver_clean|quality|silver_merge|gold --month 2025-01
"""
import argparse
import json
import sys

from lakehouse import config, quality
from lakehouse.spark import get_spark

COUNTS_FILE = "_batch_counts.json"


def _counts_path(month: str):
    return config.REPORT_DIR / f"{month}{COUNTS_FILE}"


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--stage", required=True,
                   choices=["all", "bronze", "silver_clean", "quality", "silver_merge", "gold"])
    p.add_argument("--month", required=True, help="YYYY-MM, e.g. 2025-01")
    a = p.parse_args()
    config.validate_month(a.month)
    stages = ["bronze", "silver_clean", "quality", "silver_merge", "gold"] if a.stage == "all" else [a.stage]

    spark = get_spark("lakehouse")
    # imported here so unit tests that only touch config/quality never need Spark
    from lakehouse import bronze, gold, silver

    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    try:
        for stage in stages:
            if stage == "bronze":
                bronze.ingest_trips(spark, a.month)
                zones_file = config.DATA_DIR / "taxi_zone_lookup.csv"
                if zones_file.exists():
                    bronze.ingest_zones(spark)
                xml_file = config.DATA_DIR / "tlc_industry_indicators.xml"
                if xml_file.exists():
                    bronze.ingest_xml(spark)
            elif stage == "silver_clean":
                counts = silver.clean_to_staging(spark, a.month)
                _counts_path(a.month).write_text(json.dumps(counts))
            elif stage == "quality":
                counts = json.loads(_counts_path(a.month).read_text())
                metrics = silver.profile_batch(spark, counts)
                quality.run_gate(metrics, quality.default_rules(), a.month)
                print(f"[quality] all checks passed for {a.month}")
            elif stage == "silver_merge":
                silver.merge_into_silver(spark, a.month)
                if (config.DATA_DIR / "taxi_zone_lookup.csv").exists():
                    silver.build_zones(spark)
            elif stage == "gold":
                gold.build_gold(spark)
    except quality.QualityGateError as exc:
        print(f"[quality] GATE FAILED - pipeline stopped.\n{exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
