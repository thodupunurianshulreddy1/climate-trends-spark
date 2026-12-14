import pytest

from climate import quality
from climate.download import french_stations


def test_unique_check_counts_duplicate_rows(spark):
    df = spark.createDataFrame([("a", 1), ("a", 1), ("b", 2)], "k string, v int")
    r = quality.unique(df, ["k"], "test")
    assert (r.failing_rows, r.total_rows, r.passed) == (2, 3, False)


def test_enforce_raises_and_logs(spark, tmp_path):
    ok = quality._result("t", "fine", 0, 10, 0.0)
    bad = quality._result("t", "broken", 3, 10, 0.1)
    log = str(tmp_path / "quality_checks")
    with pytest.raises(quality.DataQualityError, match="broken: 3/10"):
        quality.enforce(spark, [ok, bad], log)
    assert spark.read.format("delta").load(log).count() == 2


def test_french_stations_filters_country_box_and_period(tmp_path):
    f = tmp_path / "isd.csv"
    f.write_text(
        '"USAF","WBAN","STATION NAME","CTRY","STATE","ICAO","LAT","LON","ELEV(M)","BEGIN","END"\n'
        '"071490","99999","PARIS-ORLY","FR","","LFPO","+48.717","+002.384","+0089.0","19730101","20251201"\n'
        '"079990","99999","TOO RECENT","FR","","","+45.000","+003.000","+0100.0","19900101","20251201"\n'
        '"789250","99999","MARTINIQUE","FR","","","+14.600","-061.000","+0005.0","19730101","20251201"\n'
        '"066700","99999","GENEVA","SZ","","","+46.200","+006.100","+0400.0","19730101","20251201"\n'
    )
    assert french_stations(f, 1975, 2024) == ["07149099999"]
