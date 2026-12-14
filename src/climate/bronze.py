"""Bronze: the raw GSOD files and station list, as delivered, in Delta. Every column stays a string."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from climate.config import Paths
from climate.spark import write_delta

GSOD_COLUMNS = [
    "STATION", "DATE", "LATITUDE", "LONGITUDE", "ELEVATION", "NAME",
    "TEMP", "TEMP_ATTRIBUTES", "DEWP", "DEWP_ATTRIBUTES", "SLP", "SLP_ATTRIBUTES",
    "STP", "STP_ATTRIBUTES", "VISIB", "VISIB_ATTRIBUTES", "WDSP", "WDSP_ATTRIBUTES",
    "MXSPD", "GUST", "MAX", "MAX_ATTRIBUTES", "MIN", "MIN_ATTRIBUTES",
    "PRCP", "PRCP_ATTRIBUTES", "SNDP", "FRSHTT",
]  # fmt: skip
GSOD_SCHEMA = StructType([StructField(c, StringType()) for c in GSOD_COLUMNS])


def read_raw_daily(spark: SparkSession, paths: Paths) -> DataFrame:
    return (
        spark.read.option("header", "true")
        .schema(GSOD_SCHEMA)
        .csv(paths.raw_glob)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("year", F.substring("DATE", 1, 4).cast("int"))
    )


def read_station_history(spark: SparkSession, paths: Paths) -> DataFrame:
    df = spark.read.option("header", "true").csv(paths.isd_history_spark)
    # Delta does not accept spaces or parentheses in column names.
    return df.toDF(*[c.lower().replace(" ", "_").replace("(", "").replace(")", "") for c in df.columns])


def build(spark: SparkSession, paths: Paths) -> dict:
    daily = read_raw_daily(spark, paths)
    write_delta(daily, paths.table("bronze_gsod_daily"), partition_by=["year"])
    write_delta(read_station_history(spark, paths), paths.table("bronze_stations"))
    return {"bronze_gsod_daily": spark.read.format("delta").load(paths.table("bronze_gsod_daily")).count()}
