"""Silver: typed, metric, deduplicated daily weather per station, with data-quality checks.

GSOD conventions handled here:
  - temperatures in °F, precipitation in inches, wind in knots
  - missing values are sentinels: 9999.9 (temperatures, pressure), 999.9 (wind, visibility, snow), 99.99 (precipitation)
  - FRSHTT is six 0/1 flags: fog, rain, snow, hail, thunder, tornado
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from climate import quality
from climate.config import Paths
from climate.spark import read_delta, write_delta

PLAUSIBLE_C = (-40.0, 50.0)  # outside this, a French daily temperature is an error


def _num(col: str, sentinel: float) -> Column:
    """Parse a padded numeric string; the sentinel and unparsable values become NULL."""
    v = F.expr(f"try_cast(trim({col}) as double)")
    return F.when(v == F.lit(sentinel), None).otherwise(v)


def _f_to_c(col: str) -> Column:
    return F.round((_num(col, 9999.9) - 32.0) * 5.0 / 9.0, 2)


def _plausible(c: Column) -> Column:
    return F.when(c.between(*PLAUSIBLE_C), c)


def clean_daily(bronze: DataFrame) -> DataFrame:
    flags = F.lpad(F.trim("FRSHTT"), 6, "0")
    df = bronze.select(
        F.col("STATION").alias("station_id"),
        F.to_date("DATE").alias("date"),
        F.col("year"),
        _f_to_c("TEMP").alias("temp_c_raw"),
        _f_to_c("MAX").alias("tmax_c_raw"),
        _f_to_c("MIN").alias("tmin_c_raw"),
        _f_to_c("DEWP").alias("dewpoint_c"),
        F.expr("try_cast(trim(TEMP_ATTRIBUTES) as int)").alias("temp_obs_count"),
        F.round(_num("PRCP", 99.99) * 25.4, 1).alias("precip_mm"),
        F.trim("PRCP_ATTRIBUTES").alias("precip_flag"),
        F.round(_num("WDSP", 999.9) * 0.514444, 2).alias("wind_ms"),
        (flags.substr(1, 1) == "1").alias("fog"),
        (flags.substr(2, 1) == "1").alias("rain"),
        (flags.substr(3, 1) == "1").alias("snow"),
        (flags.substr(5, 1) == "1").alias("thunder"),
        F.col("source_file"),
    )
    df = (
        df.withColumn("temp_out_of_range", F.col("temp_c_raw").isNotNull() & ~F.col("temp_c_raw").between(*PLAUSIBLE_C))
        .withColumn("temp_c", _plausible(F.col("temp_c_raw")))
        .withColumn("tmax_c", _plausible(F.col("tmax_c_raw")))
        .withColumn("tmin_c", _plausible(F.col("tmin_c_raw")))
        # Precipitation flag "I" means the day's precipitation was not reported, not that it was dry.
        .withColumn("precip_mm", F.when(F.col("precip_flag") == "I", None).otherwise(F.col("precip_mm")))
        .drop("temp_c_raw", "tmax_c_raw", "tmin_c_raw")
    )
    # A station-day can appear twice if a file was re-issued: keep the one built from the most observations.
    w = Window.partitionBy("station_id", "date").orderBy(F.col("temp_obs_count").desc_nulls_last(), "source_file")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def clean_stations(bronze_stations: DataFrame, daily: DataFrame) -> DataFrame:
    seen = daily.groupBy("station_id").agg(F.min("date").alias("first_date"), F.max("date").alias("last_date"))
    return (
        bronze_stations.select(
            F.concat("usaf", "wban").alias("station_id"),
            F.initcap(F.trim("station_name")).alias("station_name"),
            F.col("lat").cast("double").alias("latitude"),
            F.col("lon").cast("double").alias("longitude"),
            F.col("elevm").cast("double").alias("elevation_m"),
        )
        .join(seen, "station_id", "inner")
        .dropDuplicates(["station_id"])
    )


def checks(daily: DataFrame) -> list[quality.CheckResult]:
    return [
        quality.unique(daily, ["station_id", "date"], "silver"),
        quality.share_where(daily, F.col("date").isNull(), "date parsed", 0.0, "silver"),
        quality.share_where(daily, F.col("temp_out_of_range"), "temp within -40..50 °C", 0.001, "silver"),
        quality.share_where(daily, F.col("tmax_c") < F.col("tmin_c"), "tmax >= tmin", 0.005, "silver"),
        quality.share_where(daily, F.col("temp_c").isNull(), "mean temp reported", 0.05, "silver"),
    ]


def build(spark: SparkSession, paths: Paths) -> list[quality.CheckResult]:
    daily = clean_daily(read_delta(spark, paths.table("bronze_gsod_daily"))).cache()
    results = checks(daily)
    quality.enforce(spark, results, paths.table("quality_checks"))
    write_delta(daily, paths.table("silver_daily_weather"), partition_by=["year"])
    write_delta(
        clean_stations(read_delta(spark, paths.table("bronze_stations")), daily), paths.table("silver_stations")
    )
    daily.unpersist()
    return results
