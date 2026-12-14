"""Runs bronze -> silver -> gold on synthetic data with a known answer."""

import pytest

from climate import bronze, config, gold, silver
from climate.spark import read_delta


@pytest.fixture(scope="module")
def built(spark, synthetic_lakehouse):
    mp = pytest.MonkeyPatch()
    mp.setattr(config, "MIN_STATIONS_PER_YEAR", 2)
    bronze.build(spark, synthetic_lakehouse)
    silver.build(spark, synthetic_lakehouse)
    gold.build(spark, synthetic_lakehouse)
    mp.undo()
    return synthetic_lakehouse


def table(spark, paths, name):
    return read_delta(spark, paths.table(name))


def test_every_day_lands_once(spark, built):
    days = sum(366 if y % 4 == 0 else 365 for y in range(1975, 2025))
    assert table(spark, built, "silver_daily_weather").count() == 2 * days


def test_recovers_the_warming_rate(spark, built):
    trends = table(spark, built, "gold_station_trend").collect()
    assert len(trends) == 2
    for t in trends:
        assert t["warming_c_per_decade"] == pytest.approx(0.30, abs=0.01)
        assert t["change_first_to_last_decade_c"] == pytest.approx(1.2, abs=0.02)  # 40 years apart


def test_national_anomaly_crosses_zero_in_the_baseline(spark, built):
    annual = {r["year"]: r for r in table(spark, built, "gold_france_annual").collect()}
    assert len(annual) == 50 and annual[1975]["stations"] == 2
    assert annual[1975]["mean_anomaly_c"] < 0 < annual[2024]["mean_anomaly_c"]
    assert annual[2024]["mean_anomaly_c"] - annual[1975]["mean_anomaly_c"] == pytest.approx(1.47, abs=0.02)


def test_one_hot_spell_per_station_year(spark, built):
    spells = table(spark, built, "gold_hot_spells")
    assert spells.count() == 100 and {r["days"] for r in spells.select("days").collect()} == {3}


def test_quality_log_written(spark, built):
    log = table(spark, built, "quality_checks")
    assert log.where("not passed").count() == 0 and log.select("layer").distinct().count() == 2
