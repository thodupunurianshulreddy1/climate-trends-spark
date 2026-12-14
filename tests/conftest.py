import csv
import math
from datetime import date, timedelta
from pathlib import Path

import pytest

from climate.bronze import GSOD_COLUMNS
from climate.config import Paths
from climate.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    s = get_spark("climate-tests")
    yield s
    s.stop()


def gsod_row(
    station: str, day: date, temp_f, tmax_f, tmin_f, prcp="0.00", prcp_flag="G", frshtt="000000", obs="24"
) -> dict:
    """One GSOD line, padded the way NOAA pads numbers."""
    row = dict.fromkeys(GSOD_COLUMNS, "")
    row.update(
        STATION=station,
        DATE=day.isoformat(),
        LATITUDE="48.7",
        LONGITUDE="2.4",
        ELEVATION="89.0",
        NAME="TEST, FR",
        TEMP=f"{temp_f:6.1f}",
        TEMP_ATTRIBUTES=obs,
        DEWP="9999.9",
        SLP="9999.9",
        STP="9999.9",
        VISIB="999.9",
        WDSP="  5.0",
        MXSPD="999.9",
        GUST="999.9",
        MAX=f"{tmax_f:6.1f}",
        MIN=f"{tmin_f:6.1f}",
        PRCP=prcp,
        PRCP_ATTRIBUTES=prcp_flag,
        SNDP="999.9",
        FRSHTT=frshtt,
    )
    return row


def c_to_f(c: float) -> float:
    return c * 9 / 5 + 32


def write_gsod(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=GSOD_COLUMNS, quoting=csv.QUOTE_ALL)
        w.writeheader()
        w.writerows(rows)


@pytest.fixture(scope="session")
def synthetic_lakehouse(tmp_path_factory) -> Paths:
    """Two stations, 1975-2024, warming by exactly 0.30 °C per decade, plus a 3-day hot spell each July 1st."""
    root = tmp_path_factory.mktemp("lakehouse")
    stations = {"07149099999": 12.0, "07690099999": 15.0}  # station -> mean temperature in 1975
    for year in range(1975, 2025):
        for station, base in stations.items():
            rows, d = [], date(year, 1, 1)
            while d.year == year:
                doy = d.timetuple().tm_yday
                mean = base + 0.03 * (year - 1975) + 8 * math.sin(2 * math.pi * (doy - 110) / 365)
                tmax, tmin = mean + 5, mean - 6  # stays below 30 °C outside the planted spell
                if date(year, 7, 1) <= d <= date(year, 7, 3):
                    tmax = 33.0
                rows.append(
                    gsod_row(station, d, round(c_to_f(mean), 1), round(c_to_f(tmax), 1), round(c_to_f(tmin), 1))
                )
                d += timedelta(days=1)
            write_gsod(root / "Files" / "raw" / "gsod" / str(year) / f"{station}.csv", rows)
    ref = root / "Files" / "reference" / "isd-history.csv"
    ref.parent.mkdir(parents=True)
    ref.write_text(
        '"USAF","WBAN","STATION NAME","CTRY","STATE","ICAO","LAT","LON","ELEV(M)","BEGIN","END"\n'
        '"071490","99999","PARIS-ORLY","FR","","LFPO","+48.717","+002.384","+0089.0","19730101","20251201"\n'
        '"076900","99999","NICE","FR","","LFMN","+43.648","+007.209","+0004.0","19730101","20251201"\n'
    )
    return Paths(root, str(root))
