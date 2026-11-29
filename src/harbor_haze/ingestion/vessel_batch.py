"""Batch side of the vessel features: historical AIS in the lake -> hourly features + vessel registry.

* lake/features/vessel_hourly  same columns as the streaming job's output (shared `vessel_hourly`)
* lake/features/bay_hourly     the same counts for the whole bay, one row for every hour of each loaded window
* lake/raw/vessel_registry      latest known type/size per MMSI, used by the stream-static join
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import Window
from pyspark.sql import functions as F

from harbor_haze.common import LAKE, load_config, log, record, setup_logging, window_days
from harbor_haze.features import bay_hourly, vessel_hourly
from harbor_haze.spark import get_spark

AIS = LAKE / "raw" / "ais"
BRONZE_STATIC = LAKE / "stream" / "bronze" / "topic=ais.static"
REGISTRY = LAKE / "raw" / "vessel_registry"
STATIC_JSON = "mmsi long, ts string, vessel_type int, vessel_name string, length double, draft double"


def build_registry(spark, ais) -> int:
    """Latest known type/size per MMSI from historical AIS plus live ShipStaticData (bronze)."""
    hist = ais.where(F.col("vessel_type") > 0).select(
        "mmsi", "vessel_type", "vessel_name", "length", "draft", F.col("ts").alias("seen_at")
    )
    if BRONZE_STATIC.exists():
        live = (
            spark.read.parquet(str(BRONZE_STATIC))
            .select(F.from_json("payload", STATIC_JSON).alias("s"))
            .select("s.*")
            .where(F.col("vessel_type") > 0)
            .select("mmsi", "vessel_type", "vessel_name", "length", "draft", F.to_timestamp("ts").alias("seen_at"))
        )
        hist = hist.unionByName(live)
    latest = Window.partitionBy("mmsi").orderBy(F.col("seen_at").desc())
    registry = hist.withColumn("rn", F.row_number().over(latest)).where("rn = 1").drop("rn")
    rows = registry.collect()  # small (thousands of vessels); collect so we can overwrite the path we read from
    spark.createDataFrame(rows, registry.schema).coalesce(1).write.mode("overwrite").parquet(str(REGISTRY))
    return len(rows)


def spine_days(cfg: dict, ais_days: set[date]) -> list[date]:
    """Every day of each loaded configured window, plus any AIS day outside all windows.

    Windows are tried smallest first, and a window counts as loaded only if it holds AIS days that the
    windows already taken do not cover. So a dev load (inside the full window) does not pull in the full
    window, while a day that failed to load inside a loaded window still gets its hours (as low coverage).
    """
    windows = sorted((set(window_days(cfg, name)) for name in cfg["windows"]), key=len)
    days: set[date] = set()
    for window in windows:
        if (window & ais_days) - days:
            days |= window
    return sorted(days | ais_days)


def bay_hourly_full(ais, low_coverage_pings: int, days: list[date]):
    """Bay-wide counts for every hour of `days`: hours without pings get zero counts.

    `low_coverage` flags hours with fewer pings than the threshold (AIS gaps, not empty water).
    """
    day = F.to_timestamp("date")
    hours = ais.sparkSession.createDataFrame([(d,) for d in days], "date date").select(
        F.explode(F.sequence(day, day + F.expr("INTERVAL 23 HOURS"), F.expr("INTERVAL 1 HOUR"))).alias("hour_utc")
    )
    counts = bay_hourly(ais)
    zero = {c: 0 for c in counts.columns if c.startswith("n_")}
    return (
        hours.join(counts, "hour_utc", "left")
        .fillna(zero)
        .withColumn("low_coverage", F.col("n_pings") < low_coverage_pings)
        .select(*counts.columns, "low_coverage")
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--registry-only", action="store_true", help="only refresh the vessel registry")
    a = p.parse_args()
    setup_logging()
    cfg = load_config()
    spark = get_spark("vessel-batch")
    ais = spark.read.parquet(str(AIS))
    if a.registry_only:
        log.info("vessel registry: %s vessels", f"{build_registry(spark, ais):,}")
        spark.stop()
        return

    hourly = vessel_hourly(ais, cfg["study_area"]["grid_deg"]).withColumn("date", F.to_date("hour_utc"))
    hourly.repartition("date").write.mode("overwrite").partitionBy("date").parquet(
        str(LAKE / "features" / "vessel_hourly")
    )

    ais_days = {r.date for r in ais.select("date").distinct().collect()}
    bay = bay_hourly_full(ais, cfg["features"]["low_coverage_pings"], spine_days(cfg, ais_days))
    bay.repartition(1).sortWithinPartitions("hour_utc").write.mode("overwrite").parquet(
        str(LAKE / "features" / "bay_hourly")
    )

    build_registry(spark, ais)

    n_hours = spark.read.parquet(str(LAKE / "features" / "vessel_hourly")).count()
    n_vessels = spark.read.parquet(str(LAKE / "raw" / "vessel_registry")).count()
    n_bay = spark.read.parquet(str(LAKE / "features" / "bay_hourly")).count()
    log.info(
        "vessel features: %s cell-hours, %s bay hours; registry: %s vessels",
        f"{n_hours:,}",
        f"{n_bay:,}",
        f"{n_vessels:,}",
    )
    record("vessel_batch", cell_hours=n_hours, bay_hours=n_bay, registry_vessels=n_vessels)
    spark.stop()


if __name__ == "__main__":
    main()
