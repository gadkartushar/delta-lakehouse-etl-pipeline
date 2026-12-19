"""Bronze layer: land raw data in Delta with load metadata. Three source formats: Parquet, CSV, XML."""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse import config
from lakehouse.spark import write_replace_where
from lakehouse.xml_flatten import flatten_records

# Stable column types for the trips table. TLC changes its schema across years, so we pin it here
# (missing columns become NULL) to keep the Delta schema from breaking between months.
TRIP_COLUMNS = {
    "vendorid": "int", "tpep_pickup_datetime": "timestamp", "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int", "trip_distance": "double", "ratecodeid": "int",
    "store_and_fwd_flag": "string", "pulocationid": "int", "dolocationid": "int",
    "payment_type": "int", "fare_amount": "double", "extra": "double", "mta_tax": "double",
    "tip_amount": "double", "tolls_amount": "double", "improvement_surcharge": "double",
    "total_amount": "double", "congestion_surcharge": "double", "airport_fee": "double",
    "cbd_congestion_fee": "double",
}


def ingest_trips(spark, month: str) -> int:
    """Parquet -> bronze.yellow_trips (one source file per month, safe to re-run)."""
    path = config.trips_file(month)
    if not Path(path).exists():
        raise FileNotFoundError(f"{path} not found. Run scripts/download_data.py --months {month}")
    name = config.trips_filename(month)
    raw = spark.read.parquet(path)
    lower = {c.lower(): c for c in raw.columns}
    cols = [
        (F.col(lower[c]).cast(t) if c in lower else F.lit(None).cast(t)).alias(c)
        for c, t in TRIP_COLUMNS.items()
    ]
    df = (raw.select(*cols)
          .withColumn("_source_file", F.lit(name))
          .withColumn("_ingested_at", F.current_timestamp()))
    dest = config.layer_path("bronze", "yellow_trips")
    write_replace_where(df, dest, f"_source_file = '{name}'")
    n = spark.read.format("delta").load(dest).filter(F.col("_source_file") == name).count()
    print(f"[bronze] yellow_trips {month}: {n} rows")
    return n


def ingest_zones(spark, csv_path: str = None) -> int:
    """CSV -> bronze.taxi_zones (small lookup table, full refresh)."""
    path = csv_path or str(config.DATA_DIR / "taxi_zone_lookup.csv")
    raw = spark.read.option("header", True).csv(path)
    df = (raw.toDF(*[c.strip().lower() for c in raw.columns])
          .withColumn("_ingested_at", F.current_timestamp()))
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        config.layer_path("bronze", "taxi_zones"))
    n = df.count()
    print(f"[bronze] taxi_zones: {n} rows")
    return n


def ingest_xml(spark, xml_path: str = None) -> int:
    """XML -> bronze.industry_indicators (flattened in Python, all columns kept as strings)."""
    path = xml_path or str(config.DATA_DIR / "tlc_industry_indicators.xml")
    records = flatten_records(path)
    if not records:
        raise ValueError(f"No records found in {path}")
    keys = sorted({k for r in records for k in r})
    schema = StructType([StructField(k, StringType(), True) for k in keys])
    rows = [tuple(r.get(k) for k in keys) for r in records]
    df = spark.createDataFrame(rows, schema).withColumn("_ingested_at", F.current_timestamp())
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        config.layer_path("bronze", "industry_indicators"))
    print(f"[bronze] industry_indicators: {len(records)} rows, {len(keys)} columns")
    return len(records)
