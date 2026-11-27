"""Spark Structured Streaming: live AIS positions (Kafka) -> hourly vessel features per grid cell and bay-wide.

Reads `ais.positions`, joins the vessel type from the vessel registry (historical AIS plus the live
`ais.static` messages in bronze; `make registry` refreshes it and the stream loads it at start),
drops repeated reports, aggregates with the same `vessel_hourly` and `bay_hourly` functions used in
batch, and writes:

* lake/stream/vessel_hourly, lake/stream/bay_hourly (Parquet, append): each hour once, after the watermark
  closes it (final values)
* `features.vessel_hourly`, `features.bay_hourly` topics (update): the current hour's running values every
  trigger, for the live UI; consumers keep the latest message per (cell, hour) or per hour
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from harbor_haze.common import DATA_DIR, LAKE, load_config, setup_logging
from harbor_haze.features import bay_hourly, vessel_hourly
from harbor_haze.spark import get_spark

POSITION = T.StructType(
    [
        T.StructField("mmsi", T.LongType()),
        T.StructField("ts", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("sog", T.DoubleType()),
        T.StructField("cog", T.DoubleType()),
        T.StructField("heading", T.IntegerType()),
        T.StructField("status", T.IntegerType()),
    ]
)
REGISTRY = LAKE / "raw" / "vessel_registry"
TOPIC_VESSEL_HOURLY = "features.vessel_hourly"
TOPIC_BAY_HOURLY = "features.bay_hourly"


def live_positions(positions: DataFrame, registry: DataFrame | None, watermark: str) -> DataFrame:
    """Streaming positions (POSITION columns, ts as timestamp) with vessel type, repeated reports dropped."""
    # Stream-static join: vessel type is not in position reports.
    if registry is not None:
        positions = positions.join(F.broadcast(registry), "mmsi", "left")
    else:
        positions = positions.withColumn("vessel_type", F.lit(None).cast("int"))
    # the same (mmsi, ts) can arrive from several receivers; batch drops these too
    return positions.withWatermark("ts", watermark).dropDuplicatesWithinWatermark(["mmsi", "ts"])


def live_hourly(positions: DataFrame, registry: DataFrame | None, watermark: str, grid_deg: float) -> DataFrame:
    """Streaming positions -> hourly vessel features per grid cell."""
    return vessel_hourly(live_positions(positions, registry, watermark), grid_deg)


def live_bay_hourly(positions: DataFrame, registry: DataFrame | None, watermark: str) -> DataFrame:
    """Streaming positions -> hourly vessel features for the whole bay (same columns as batch bay_hourly
    without `low_coverage`: the batch threshold is set from historical ping density, not the live feed's)."""
    return bay_hourly(live_positions(positions, registry, watermark))


def start_sinks(df: DataFrame, name: str, key: Column, topic: str, trigger: str, bootstrap: str) -> list:
    """Append the closed hours to lake/stream/<name> and the running values (update) to `topic`."""
    checkpoints = DATA_DIR / "checkpoints"
    to_lake = (
        df.writeStream.queryName(f"{name}_lake")
        .outputMode("append")
        .format("parquet")
        .option("path", str(LAKE / "stream" / name))
        .option("checkpointLocation", str(checkpoints / f"{name}_lake"))
        .trigger(processingTime=trigger)
        .start()
    )
    to_kafka = (
        df.select(key.alias("key"), F.to_json(F.struct(*df.columns)).alias("value"))
        .writeStream.queryName(f"{name}_kafka")
        .outputMode("update")
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .option("checkpointLocation", str(checkpoints / f"{name}_kafka_live"))
        .trigger(processingTime=trigger)
        .start()
    )
    return [to_lake, to_kafka]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--watermark", default="15 minutes", help="how late a position may arrive")
    p.add_argument("--trigger", default="1 minute")
    a = p.parse_args()
    setup_logging()
    cfg = load_config()
    spark = get_spark("vessel-stream", kafka=True)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")

    positions = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", "ais.positions")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), POSITION).alias("p"))
        .select("p.*")
        .withColumn("ts", F.to_timestamp("ts"))
        .where(F.col("lat").isNotNull() & F.col("lon").isNotNull())
        .withColumn("sog", F.when(F.col("sog").between(0, 60), F.col("sog")))
    )

    registry = None
    if REGISTRY.exists():
        # Copy it into memory once: the batch job rewrites these files, and a lazy read would lose them mid-stream.
        rows = spark.read.parquet(str(REGISTRY)).select("mmsi", "vessel_type").collect()
        registry = spark.createDataFrame(rows, "mmsi long, vessel_type int")
    grid = cfg["study_area"]["grid_deg"]
    queries = start_sinks(
        live_hourly(positions, registry, a.watermark, grid),
        "vessel_hourly",
        F.concat_ws(":", "cell_lat", "cell_lon"),
        TOPIC_VESSEL_HOURLY,
        a.trigger,
        bootstrap,
    ) + start_sinks(
        live_bay_hourly(positions, registry, a.watermark),
        "bay_hourly",
        F.date_format("hour_utc", "yyyy-MM-dd'T'HH:mm'Z'"),
        TOPIC_BAY_HOURLY,
        a.trigger,
        bootstrap,
    )
    for q in queries:
        print(f"started query {q.name or q.id}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
