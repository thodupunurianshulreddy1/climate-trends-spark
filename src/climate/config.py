"""Paths and constants. One root folder holds everything, laid out like a Fabric Lakehouse:

    <root>/Files/raw/gsod/<year>/<station>.csv   raw downloads
    <root>/Files/reference/isd-history.csv        station metadata
    <root>/Tables/<layer>_<table>                 Delta tables

Locally the root is ./lakehouse. In a Microsoft Fabric notebook, Python file operations use the
mounted path /lakehouse/default while Spark uses paths relative to the default lakehouse
("Files/...", "Tables/..."), so the two roots can differ: set LAKEHOUSE_ROOT and SPARK_ROOT.
"""

import os
from dataclasses import dataclass
from pathlib import Path

GSOD_URL = "https://noaa-gsod-pds.s3.amazonaws.com/{year}/{station}.csv"
ISD_HISTORY_URL = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"

FIRST_YEAR = 1975
LAST_YEAR = 2024
# Baseline for anomalies: the current WMO climate normal period.
BASELINE = (1991, 2020)

# Metropolitan France (excludes overseas territories, which have their own country codes anyway).
FRANCE_BBOX = {"lat": (41.0, 51.5), "lon": (-5.5, 10.0)}

# A station-year counts for trends only if at least this share of days was reported.
MIN_YEAR_COVERAGE = 0.90
# A station gets a trend only with at least this many valid years.
MIN_VALID_YEARS = 40
# A national yearly value needs at least this many stations behind it.
MIN_STATIONS_PER_YEAR = 10

HOT_DAY_C = 30.0  # Tmax at or above
TROPICAL_NIGHT_C = 20.0  # Tmin at or above
FROST_DAY_C = 0.0  # Tmin below
HEATWAVE_MIN_DAYS = 3  # consecutive hot days that make a hot spell


@dataclass(frozen=True)
class Paths:
    root: Path  # for Python file operations (downloads)
    spark_root: str  # for Spark reads and writes ("" = relative to the Fabric default lakehouse)

    @classmethod
    def from_env(cls) -> "Paths":
        root = os.getenv("LAKEHOUSE_ROOT", "lakehouse")
        return cls(Path(root), os.getenv("SPARK_ROOT", str(Path(root).resolve())))

    def _spark(self, *parts: str) -> str:
        return "/".join([self.spark_root.rstrip("/"), *parts]) if self.spark_root else "/".join(parts)

    @property
    def raw(self) -> Path:
        return self.root / "Files" / "raw" / "gsod"

    @property
    def isd_history(self) -> Path:
        return self.root / "Files" / "reference" / "isd-history.csv"

    @property
    def raw_glob(self) -> str:
        """Spark path to every raw daily file."""
        return self._spark("Files", "raw", "gsod", "*", "*.csv")

    @property
    def isd_history_spark(self) -> str:
        return self._spark("Files", "reference", "isd-history.csv")

    def table(self, name: str) -> str:
        return self._spark("Tables", name)
