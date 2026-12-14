from datetime import date

from pyspark.sql import functions as F

from climate.bronze import GSOD_SCHEMA
from climate.silver import checks, clean_daily
from tests.conftest import gsod_row


def bronze_df(spark, rows, source="file:///raw/2020/x.csv"):
    df = spark.createDataFrame([tuple(r[c.name] for c in GSOD_SCHEMA) for r in rows], GSOD_SCHEMA)
    return df.withColumn("source_file", F.lit(source)).withColumn("year", F.lit(2020))


def test_converts_units_and_drops_sentinels(spark):
    rows = [
        gsod_row("S1", date(2020, 7, 1), 68.0, 86.0, 50.0, prcp=" 0.10"),
        gsod_row("S1", date(2020, 7, 2), 9999.9, 9999.9, 9999.9, prcp="99.99"),
    ]
    out = {r["date"]: r for r in clean_daily(bronze_df(spark, rows)).collect()}
    first, second = out[date(2020, 7, 1)], out[date(2020, 7, 2)]
    assert first["temp_c"] == 20.0 and first["tmax_c"] == 30.0 and first["tmin_c"] == 10.0
    assert first["precip_mm"] == 2.5  # 0.10 in
    assert first["wind_ms"] == 2.57  # 5 knots
    assert second["temp_c"] is None and second["tmax_c"] is None and second["precip_mm"] is None


def test_unreported_precipitation_is_null_not_zero(spark):
    rows = [gsod_row("S1", date(2020, 7, 1), 68.0, 86.0, 50.0, prcp=" 0.00", prcp_flag="I")]
    assert clean_daily(bronze_df(spark, rows)).first()["precip_mm"] is None


def test_weather_flags(spark):
    rows = [gsod_row("S1", date(2020, 1, 5), 30.0, 35.0, 25.0, frshtt="011010")]
    r = clean_daily(bronze_df(spark, rows)).first()
    assert (r["fog"], r["rain"], r["snow"], r["thunder"]) == (False, True, True, True)


def test_implausible_temperature_nulled_and_flagged(spark):
    rows = [gsod_row("S1", date(2020, 7, 1), 150.0, 160.0, 140.0)]  # 65 °C
    r = clean_daily(bronze_df(spark, rows)).first()
    assert r["temp_c"] is None and r["temp_out_of_range"]


def test_duplicate_station_day_keeps_best_observed(spark):
    a = bronze_df(spark, [gsod_row("S1", date(2020, 7, 1), 68.0, 86.0, 50.0, obs="8")], "a.csv")
    b = bronze_df(spark, [gsod_row("S1", date(2020, 7, 1), 70.0, 86.0, 50.0, obs="24")], "b.csv")
    out = clean_daily(a.unionByName(b)).collect()
    assert len(out) == 1 and out[0]["temp_obs_count"] == 24


def test_checks_pass_on_clean_data(spark):
    rows = [gsod_row("S1", date(2020, 7, d), 68.0, 86.0, 50.0) for d in range(1, 11)]
    assert all(r.passed for r in checks(clean_daily(bronze_df(spark, rows))))


def test_checks_catch_inverted_min_max(spark):
    rows = [gsod_row("S1", date(2020, 7, d), 68.0, 50.0, 86.0) for d in range(1, 11)]
    failed = {r.check for r in checks(clean_daily(bronze_df(spark, rows))) if not r.passed}
    assert failed == {"tmax >= tmin"}
