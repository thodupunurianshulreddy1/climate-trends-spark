"""Gold: the tables the report reads.

gold_station_year      one station-year: means, hot days, tropical nights, frost days, coverage
gold_station_trend     one station: warming in °C per decade (least squares), change between first and last decade
gold_france_annual     one year: mean anomaly vs 1991-2020 across stations, average extreme-day counts
gold_hot_spells        one spell: 3+ consecutive days with Tmax >= 30 °C at a station
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from climate import config, quality
from climate.config import Paths
from climate.spark import read_delta, write_delta


def station_year(daily: DataFrame) -> DataFrame:
    days_in_year = F.when(
        ((F.col("year") % 4 == 0) & (F.col("year") % 100 != 0)) | (F.col("year") % 400 == 0), 366
    ).otherwise(365)
    return (
        daily.groupBy("station_id", "year")
        .agg(
            F.count("temp_c").alias("days_reported"),
            F.round(F.avg("temp_c"), 2).alias("mean_temp_c"),
            F.round(F.avg("tmax_c"), 2).alias("mean_tmax_c"),
            F.round(F.avg("tmin_c"), 2).alias("mean_tmin_c"),
            F.sum(F.when(F.col("tmax_c") >= config.HOT_DAY_C, 1).otherwise(0)).alias("hot_days"),
            F.sum(F.when(F.col("tmin_c") >= config.TROPICAL_NIGHT_C, 1).otherwise(0)).alias("tropical_nights"),
            F.sum(F.when(F.col("tmin_c") < config.FROST_DAY_C, 1).otherwise(0)).alias("frost_days"),
            F.max("tmax_c").alias("max_tmax_c"),
        )
        .withColumn("coverage", F.round(F.col("days_reported") / days_in_year, 3))
        .withColumn("is_valid_year", F.col("coverage") >= config.MIN_YEAR_COVERAGE)
    )


def _ols_slope(x: str, y: str):
    """Least-squares slope from plain aggregates, so it runs in one distributed groupBy."""
    n = F.count(y)
    num = n * F.sum(F.col(x) * F.col(y)) - F.sum(x) * F.sum(y)
    den = n * F.sum(F.col(x) * F.col(x)) - F.sum(x) * F.sum(x)
    return num / den


def station_trend(sy: DataFrame, stations: DataFrame) -> DataFrame:
    valid = sy.where("is_valid_year")
    first = (config.FIRST_YEAR, config.FIRST_YEAR + 9)
    last = (config.LAST_YEAR - 9, config.LAST_YEAR)

    def decade_mean(period):
        return F.round(F.avg(F.when(F.col("year").between(*period), F.col("mean_temp_c"))), 2)

    trend = (
        valid.groupBy("station_id")
        .agg(
            F.count("*").alias("valid_years"),
            F.round(_ols_slope("year", "mean_temp_c") * 10, 3).alias("warming_c_per_decade"),
            F.round(_ols_slope("year", "hot_days") * 10, 2).alias("hot_days_change_per_decade"),
            decade_mean(first).alias("mean_temp_first_decade"),
            decade_mean(last).alias("mean_temp_last_decade"),
            F.sum(F.when(F.col("year").between(*first), 1).otherwise(0)).alias("years_in_first_decade"),
            F.sum(F.when(F.col("year").between(*last), 1).otherwise(0)).alias("years_in_last_decade"),
        )
        .where(F.col("valid_years") >= config.MIN_VALID_YEARS)
        .withColumn(
            "change_first_to_last_decade_c",
            F.when(
                (F.col("years_in_first_decade") >= 7) & (F.col("years_in_last_decade") >= 7),
                F.round(F.col("mean_temp_last_decade") - F.col("mean_temp_first_decade"), 2),
            ),
        )
    )
    return trend.join(
        stations.select("station_id", "station_name", "latitude", "longitude", "elevation_m"), "station_id", "inner"
    )


def france_annual(sy: DataFrame) -> DataFrame:
    """Average of station anomalies (each against its own 1991-2020 mean), so stations dropping in
    or out of the record do not bias the national curve."""
    b0, b1 = config.BASELINE
    valid = sy.where("is_valid_year")
    baseline = (
        valid.where(F.col("year").between(b0, b1))
        .groupBy("station_id")
        .agg(F.avg("mean_temp_c").alias("baseline_temp_c"), F.count("*").alias("baseline_years"))
        .where(F.col("baseline_years") >= 24)  # 80% of the 30-year normal
    )
    return (
        valid.join(baseline, "station_id")
        .withColumn("anomaly_c", F.col("mean_temp_c") - F.col("baseline_temp_c"))
        .groupBy("year")
        .agg(
            F.countDistinct("station_id").alias("stations"),
            F.round(F.avg("anomaly_c"), 3).alias("mean_anomaly_c"),
            F.round(F.avg("mean_temp_c"), 2).alias("mean_temp_c"),
            F.round(F.avg("hot_days"), 2).alias("avg_hot_days"),
            F.round(F.avg("tropical_nights"), 2).alias("avg_tropical_nights"),
            F.round(F.avg("frost_days"), 2).alias("avg_frost_days"),
        )
        .orderBy("year")
    )


def hot_spells(daily: DataFrame, stations: DataFrame) -> DataFrame:
    """Gaps and islands: consecutive hot dates share the same (date - row_number) key."""
    hot = daily.where(F.col("tmax_c") >= config.HOT_DAY_C).select("station_id", "date", "tmax_c")
    w = Window.partitionBy("station_id").orderBy("date")
    islands = hot.withColumn("grp", F.date_sub("date", F.row_number().over(w).cast("int")))
    return (
        islands.groupBy("station_id", "grp")
        .agg(
            F.min("date").alias("start_date"),
            F.max("date").alias("end_date"),
            F.count("*").alias("days"),
            F.max("tmax_c").alias("peak_tmax_c"),
        )
        .where(F.col("days") >= config.HEATWAVE_MIN_DAYS)
        .withColumn("year", F.year("start_date"))
        .drop("grp")
        .join(stations.select("station_id", "station_name"), "station_id", "left")
    )


def checks(sy: DataFrame, trend: DataFrame, annual: DataFrame) -> list[quality.CheckResult]:
    return [
        quality.unique(sy, ["station_id", "year"], "gold"),
        quality.share_where(sy, F.col("coverage") > 1.0, "coverage <= 1", 0.0, "gold"),
        quality.share_where(trend, F.abs("warming_c_per_decade") > 2.0, "plausible warming rate", 0.0, "gold"),
        quality.share_where(
            annual, F.col("stations") < config.MIN_STATIONS_PER_YEAR, "enough stations per year", 0.0, "gold"
        ),
    ]


def build(spark: SparkSession, paths: Paths) -> list[quality.CheckResult]:
    daily = read_delta(spark, paths.table("silver_daily_weather"))
    stations = read_delta(spark, paths.table("silver_stations"))
    sy = station_year(daily).cache()
    trend, annual = station_trend(sy, stations), france_annual(sy)
    results = checks(sy, trend, annual)
    quality.enforce(spark, results, paths.table("quality_checks"))
    write_delta(sy, paths.table("gold_station_year"))
    write_delta(trend, paths.table("gold_station_trend"))
    write_delta(annual, paths.table("gold_france_annual"))
    write_delta(hot_spells(daily, stations), paths.table("gold_hot_spells"))
    sy.unpersist()
    return results
