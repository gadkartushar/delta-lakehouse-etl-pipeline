"""Silver layer: clean, quarantine bad rows, de-duplicate, gate on quality, then MERGE into Silver.

Flow for one month:
  clean_to_staging()  -> valid rows to a staging Delta table, bad rows to a quarantine table
  profile_batch()     -> small metrics dict for the quality gate
  merge_into_silver() -> MERGE INTO silver.yellow_trips (only runs if the gate passed)
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.spark import write_replace_where

KEY_COLS = config.REQUIRED_KEY_COLUMNS
NULL_CHECK_COLS = config.REQUIRED_NON_NULL_COLUMNS
RANGE_CHECK_COLS = ["trip_distance", "fare_amount", "total_amount"]


def clean_to_staging(spark, month: str) -> dict:
    name = config.trips_filename(month)
    start, end = config.month_bounds(month)
    bronze = (spark.read.format("delta").load(config.layer_path("bronze", "yellow_trips"))
              .filter(F.col("_source_file") == name))
    pu, do = F.col("tpep_pickup_datetime"), F.col("tpep_dropoff_datetime")

    reason = (
        F.when(pu.isNull() | do.isNull(), "null_timestamp")
        .when(F.col("pulocationid").isNull() | F.col("dolocationid").isNull(), "null_location")
        .when(do < pu, "dropoff_before_pickup")
        .when((pu < F.lit(start).cast("timestamp")) | (pu >= F.lit(end).cast("timestamp")), "pickup_outside_month")
        .when(F.col("trip_distance") < 0, "negative_distance")
        .when(F.col("fare_amount") < 0, "negative_fare")
        .when(F.col("total_amount") < 0, "negative_total")
    )
    tagged = bronze.withColumn("_reject_reason", reason).cache()
    bronze_rows = tagged.count()

    # Dead-letter table: keep every rejected row and why, instead of silently dropping it.
    rejected = tagged.filter(F.col("_reject_reason").isNotNull()).withColumn("_month", F.lit(month))
    write_replace_where(rejected, config.layer_path("silver", "yellow_trips_rejected"), f"_month = '{month}'")
    rejected_rows = rejected.count()

    key_payload = F.to_json(F.struct(*[F.col(c).alias(c) for c in KEY_COLS]))
    key = F.sha2(key_payload, 256)
    candidates = (tagged.filter(F.col("_reject_reason").isNull())
                  .drop("_reject_reason").withColumn("trip_key", key).cache())
    valid_rows = candidates.count()
    distinct_keys = candidates.select("trip_key").distinct().count()
    duplicate_rows = valid_rows - distinct_keys

    # Duplicates are removed before the quality gate, but their original count is retained
    # so a badly duplicated source batch still fails the gate instead of passing silently.
    clean = (
        candidates.dropDuplicates(["trip_key"])
        .withColumn("pickup_date", F.to_date(pu))
        .withColumn("pickup_hour", F.hour(pu))
        .withColumn("pickup_month", F.date_format(pu, "yyyy-MM"))
        .withColumn("duration_min", (F.unix_timestamp(do) - F.unix_timestamp(pu)) / 60.0)
    )
    (clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .save(config.layer_path("staging", "yellow_trips_clean")))
    candidates.unpersist()
    tagged.unpersist()
    print(f"[silver] {month}: bronze={bronze_rows} valid={valid_rows} "
          f"rejected={rejected_rows} duplicates_removed={duplicate_rows}")
    return {"bronze_rows": bronze_rows, "valid_rows": valid_rows,
            "rejected_rows": rejected_rows, "duplicate_rows": duplicate_rows}


def profile_batch(spark, counts: dict) -> dict:
    """Compute the metrics the quality gate needs, in a single pass over the staged batch."""
    df = spark.read.format("delta").load(config.layer_path("staging", "yellow_trips_clean"))
    exprs = [F.count("*").alias("row_count")]
    exprs += [F.sum(F.col(c).isNull().cast("int")).alias(f"null__{c}") for c in NULL_CHECK_COLS]
    for c in RANGE_CHECK_COLS:
        exprs += [F.min(c).alias(f"min__{c}"), F.max(c).alias(f"max__{c}")]
    metrics = df.agg(*exprs).first().asDict()
    metrics = {k: (int(v) if isinstance(v, int) else v) for k, v in metrics.items()}
    metrics.update(counts)
    return metrics


def merge_into_silver(spark, month: str) -> None:
    staging = spark.read.format("delta").load(config.layer_path("staging", "yellow_trips_clean"))
    dest = config.layer_path("silver", "yellow_trips")
    if DeltaTable.isDeltaTable(spark, dest):
        (DeltaTable.forPath(spark, dest).alias("t")
         .merge(staging.alias("s"), "t.trip_key = s.trip_key")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
    else:
        staging.write.format("delta").partitionBy("pickup_month").save(dest)
    print(f"[silver] merged {month} into silver.yellow_trips")


def build_zones(spark) -> None:
    """Silver zones lookup: trimmed, typed, de-duplicated."""
    bz = spark.read.format("delta").load(config.layer_path("bronze", "taxi_zones"))
    sz = (bz.select(F.col("locationid").cast("int").alias("locationid"),
                    F.trim("borough").alias("borough"), F.trim("zone").alias("zone"),
                    F.trim("service_zone").alias("service_zone"))
          .dropna(subset=["locationid"]).dropDuplicates(["locationid"]))
    sz.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        config.layer_path("silver", "taxi_zones"))
