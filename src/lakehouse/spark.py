import os

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession


def get_spark(app_name: str = "lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_replace_where(df, path: str, predicate: str) -> None:
    """Idempotent write: replaces only the rows matching `predicate` (re-running a month is safe)."""
    spark = df.sparkSession
    writer = df.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        writer = writer.option("replaceWhere", predicate).option("mergeSchema", "true")
    writer.save(path)
