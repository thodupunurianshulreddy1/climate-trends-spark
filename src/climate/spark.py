"""Spark session: reuse the one a Fabric notebook already provides, or start a local one with Delta Lake."""

from pyspark.sql import DataFrame, SparkSession


def get_spark(app_name: str = "climate-trends") -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:  # Microsoft Fabric / any managed notebook
        return active

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def write_delta(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    """Overwrite a Delta table, including its schema (each layer is rebuilt from the one below)."""
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)
