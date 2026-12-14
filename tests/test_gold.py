from datetime import date, timedelta

import pytest

from climate import config
from climate.gold import hot_spells, station_trend, station_year


def daily_df(spark, rows):
    cols = "station_id string, date date, year int, temp_c double, tmax_c double, tmin_c double"
    return spark.createDataFrame(rows, cols)


def stations_df(spark, ids):
    return spark.createDataFrame(
        [(s, s.title(), 48.0, 2.0, 50.0) for s in ids],
        "station_id string, station_name string, latitude double, longitude double, elevation_m double",
    )


def test_station_year_counts_and_leap_year_coverage(spark):
    start = date(2020, 1, 1)
    rows = [
        ("S1", start + timedelta(d), 2020, 15.0, 31.0 if d < 5 else 20.0, -1.0 if d < 3 else 21.0) for d in range(366)
    ]
    r = station_year(daily_df(spark, rows)).first()
    assert r["days_reported"] == 366 and r["coverage"] == 1.0 and r["is_valid_year"]
    assert (r["hot_days"], r["frost_days"], r["tropical_nights"]) == (5, 3, 363)


def test_hot_spells_need_three_consecutive_days(spark):
    d0 = date(2019, 6, 1)
    hot = [0, 1, 2, 3, 6, 7, 10, 11, 12]  # spells: 4 days, 2 days (too short), 3 days
    rows = [("S1", d0 + timedelta(d), 2019, 25.0, 32.0 + d / 10, 18.0) for d in hot]
    rows += [("S1", d0 + timedelta(d), 2019, 20.0, 25.0, 12.0) for d in (4, 5, 8, 9)]
    spells = sorted(
        hot_spells(daily_df(spark, rows), stations_df(spark, ["S1"])).collect(), key=lambda r: r["start_date"]
    )
    assert [(s["start_date"], s["days"]) for s in spells] == [(d0, 4), (d0 + timedelta(10), 3)]
    assert spells[1]["peak_tmax_c"] == pytest.approx(33.2)


def test_trend_is_least_squares_slope_per_decade(spark, monkeypatch):
    monkeypatch.setattr(config, "MIN_VALID_YEARS", 5)
    sy = spark.createDataFrame(
        [("S1", y, 10.0 + 0.04 * (y - 2000), 10, True) for y in range(2000, 2010)]
        + [("S1", 2010, 99.0, 10, False)],  # an invalid year must be ignored
        "station_id string, year int, mean_temp_c double, hot_days int, is_valid_year boolean",
    )
    r = station_trend(sy, stations_df(spark, ["S1"])).first()
    assert r["valid_years"] == 10 and r["warming_c_per_decade"] == pytest.approx(0.4)


def test_trend_skips_short_records(spark):
    sy = spark.createDataFrame(
        [("S1", y, 10.0, 0, True) for y in range(2000, 2010)],
        "station_id string, year int, mean_temp_c double, hot_days int, is_valid_year boolean",
    )
    assert station_trend(sy, stations_df(spark, ["S1"])).count() == 0
