"""Download station metadata and daily GSOD files for French stations into the raw zone."""

import concurrent.futures as cf
import csv
import logging
import time
import urllib.error
import urllib.request
from pathlib import Path

from climate import config
from climate.config import Paths

log = logging.getLogger(__name__)


def _fetch(url: str, dest: Path, retries: int = 3) -> bool:
    """Download url to dest. Returns False on 404 (that station has no file that year)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    for attempt in range(1, retries + 1):
        try:
            urllib.request.urlretrieve(url, tmp)
            tmp.replace(dest)
            return True
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return False
            err = e
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            err = e
        time.sleep(2**attempt)
    raise RuntimeError(f"could not download {url}: {err}")


def french_stations(isd_history: Path, first_year: int, last_year: int) -> list[str]:
    """Station ids (USAF+WBAN) in metropolitan France whose record spans the whole period."""
    (lat0, lat1), (lon0, lon1) = config.FRANCE_BBOX["lat"], config.FRANCE_BBOX["lon"]
    ids = []
    with isd_history.open(encoding="utf-8", errors="replace") as f:
        for r in csv.DictReader(f):
            if r["CTRY"] != "FR" or not r["LAT"] or not r["LON"]:
                continue
            if not (lat0 < float(r["LAT"]) < lat1 and lon0 < float(r["LON"]) < lon1):
                continue
            if r["BEGIN"] <= f"{first_year}0101" and r["END"] >= f"{last_year}0101":
                ids.append(r["USAF"] + r["WBAN"])
    return sorted(ids)


def download(
    paths: Paths, first_year: int = config.FIRST_YEAR, last_year: int = config.LAST_YEAR, workers: int = 16
) -> dict:
    if not paths.isd_history.exists():
        _fetch(config.ISD_HISTORY_URL, paths.isd_history)
    stations = french_stations(paths.isd_history, first_year, last_year)
    jobs = [(y, s) for y in range(first_year, last_year + 1) for s in stations]
    todo = [(y, s) for y, s in jobs if not (paths.raw / str(y) / f"{s}.csv").exists()]
    log.info("%d stations, %d station-years, %d to download", len(stations), len(jobs), len(todo))

    def one(job):
        y, s = job
        return _fetch(config.GSOD_URL.format(year=y, station=s), paths.raw / str(y) / f"{s}.csv")

    with cf.ThreadPoolExecutor(workers) as ex:
        results = list(ex.map(one, todo))
    stats = {"stations": len(stations), "downloaded": sum(results), "missing": results.count(False)}
    log.info("download finished: %s", stats)
    return stats
