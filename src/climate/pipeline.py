"""Entry point: python -m climate.pipeline {download,bronze,silver,gold,export,all}

In a Microsoft Fabric notebook:
    import os; os.environ.update(LAKEHOUSE_ROOT="/lakehouse/default", SPARK_ROOT="")
    from climate import pipeline; pipeline.run(["all"])
"""

import argparse
import logging
import sys
from pathlib import Path

from climate import bronze, download, gold, silver
from climate.config import Paths
from climate.quality import DataQualityError
from climate.spark import get_spark, read_delta

log = logging.getLogger("climate.pipeline")

GOLD_TABLES = ["gold_station_year", "gold_station_trend", "gold_france_annual", "gold_hot_spells"]


def export(spark, paths: Paths, out_dir: Path) -> None:
    """Small gold tables to CSV for Power BI."""
    out_dir.mkdir(parents=True, exist_ok=True)
    for t in GOLD_TABLES:
        pdf = read_delta(spark, paths.table(t)).toPandas()
        pdf.to_csv(out_dir / f"{t}.csv", index=False)
        log.info("%s: %d rows -> %s", t, len(pdf), out_dir / f"{t}.csv")


def run(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("steps", nargs="+", choices=["download", "bronze", "silver", "gold", "export", "all"])
    p.add_argument("--export-dir", default="exports", type=Path)
    args = p.parse_args(argv)
    steps = ["download", "bronze", "silver", "gold", "export"] if "all" in args.steps else args.steps
    paths = Paths.from_env()

    if "download" in steps:
        download.download(paths)
    spark = get_spark()
    try:
        if "bronze" in steps:
            log.info("bronze: %s", bronze.build(spark, paths))
        if "silver" in steps:
            for r in silver.build(spark, paths):
                log.info(
                    "silver check %-28s %s (%d/%d)",
                    r.check,
                    "PASS" if r.passed else "FAIL",
                    r.failing_rows,
                    r.total_rows,
                )
        if "gold" in steps:
            for r in gold.build(spark, paths):
                log.info(
                    "gold check %-30s %s (%d/%d)", r.check, "PASS" if r.passed else "FAIL", r.failing_rows, r.total_rows
                )
        if "export" in steps:
            export(spark, paths, args.export_dir)
    except DataQualityError as e:
        log.error("%s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(run())
