"""Gold layer: business-ready tables that analysts can query with plain SQL."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse import config


def _save(df, table: str, zorder: list = None) -> None:
    path = config.layer_path("gold", table)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    if zorder:
        try:
            DeltaTable.forPath(df.sparkSession, path).optimize().executeZOrderBy(*zorder)
        except Exception as exc:  # OPTIMIZE is a nice-to-have; never fail the pipeline for it
            print(f"[gold] OPTIMIZE skipped for {table}: {exc}")
    print(f"[gold] wrote {table}")


def build_gold(spark) -> None:
    trips = spark.read.format("delta").load(config.layer_path("silver", "yellow_trips"))
    zones = spark.read.format("delta").load(config.layer_path("silver", "taxi_zones"))

    daily = trips.groupBy("pickup_date").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
    )
    _save(daily, "daily_trips", ["pickup_date"])

    zone_demand = (trips.join(zones, trips.pulocationid == zones.locationid, "left")
                   .groupBy("borough", "zone")
                   .agg(F.count("*").alias("trips"),
                        F.round(F.sum("total_amount"), 2).alias("revenue"),
                        F.round(F.avg("fare_amount"), 2).alias("avg_fare")))
    _save(zone_demand, "zone_demand", ["borough", "zone"])

    hourly = (trips.withColumn("day_of_week", F.date_format("pickup_date", "E"))
              .groupBy("day_of_week", "pickup_hour")
              .agg(F.count("*").alias("trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare")))
    _save(hourly, "hourly_demand", ["day_of_week", "pickup_hour"])
