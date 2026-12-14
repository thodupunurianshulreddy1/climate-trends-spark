"""Data-quality checks. Each returns a result row; failing a hard check stops the pipeline."""

from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    layer: str
    check: str
    failing_rows: int
    total_rows: int
    threshold_share: float
    passed: bool
    checked_at: str


def _result(layer: str, check: str, failing: int, total: int, threshold: float) -> CheckResult:
    share = failing / total if total else 0.0
    now = datetime.now(timezone.utc).isoformat()
    return CheckResult(layer, check, failing, total, threshold, share <= threshold, now)


def unique(df: DataFrame, keys: list[str], layer: str) -> CheckResult:
    total = df.count()
    dupes = df.groupBy(*keys).count().where("count > 1").agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0]
    return _result(layer, f"unique({', '.join(keys)})", int(dupes), total, 0.0)


def share_where(df: DataFrame, condition: Column, name: str, max_share: float, layer: str) -> CheckResult:
    row = df.agg(F.count(F.lit(1)).alias("total"), F.sum(F.when(condition, 1).otherwise(0)).alias("bad")).first()
    return _result(layer, name, int(row["bad"] or 0), int(row["total"]), max_share)


def enforce(spark: SparkSession, results: list[CheckResult], log_table: str | None = None) -> None:
    """Record every result (if a log table is given), then fail on any check that did not pass."""
    if log_table:
        rows = [asdict(r) for r in results]
        spark.createDataFrame(rows).write.format("delta").mode("append").save(log_table)
    failed = [r for r in results if not r.passed]
    if failed:
        details = "; ".join(f"{r.check}: {r.failing_rows}/{r.total_rows}" for r in failed)
        raise DataQualityError(f"{len(failed)} data-quality check(s) failed: {details}")
