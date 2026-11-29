"""Runs the real streaming logic (watermark, dedupe, registry join, hourly windows) on a file source."""

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from harbor_haze.streaming.vessel_stream import POSITION, live_bay_hourly, live_hourly


@pytest.fixture(scope="module")
def spark():
    from harbor_haze.spark import get_spark

    s = get_spark("tests-stream")
    yield s
    s.stop()


def write_batch(folder, name, rows):
    cols = ["mmsi", "ts", "lat", "lon", "sog", "cog", "heading", "status"]
    data = {c: [r[i] for r in rows] for i, c in enumerate(cols)}
    schema = pa.schema(
        [("mmsi", pa.int64()), ("ts", pa.timestamp("us")), ("lat", pa.float64()), ("lon", pa.float64()),
         ("sog", pa.float64()), ("cog", pa.float64()), ("heading", pa.int32()), ("status", pa.int32())]
    )  # fmt: skip
    pq.write_table(pa.table(data, schema=schema), folder / name)


def test_hour_is_emitted_once_after_watermark_with_duplicates_dropped(spark, tmp_path):
    src, out, chk = tmp_path / "src", tmp_path / "out", tmp_path / "chk"
    src.mkdir()
    registry = spark.createDataFrame([(1, 71), (2, 81)], "mmsi long, vessel_type int")
    # same fields as the Kafka payload, with ts already parsed to a timestamp
    stream_schema = T.StructType(
        [T.StructField("ts", T.TimestampType()) if f.name == "ts" else f for f in POSITION.fields]
    )

    def run_once():
        positions = spark.readStream.schema(stream_schema).parquet(str(src))
        q = (
            live_hourly(positions, registry, "15 minutes", 0.02)
            .writeStream.outputMode("append")
            .format("parquet")
            .option("path", str(out))
            .option("checkpointLocation", str(chk))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    # hour 10:00 with a duplicated report from vessel 1, plus vessel 2
    write_batch(src, "a.parquet", [
        (1, datetime(2024, 9, 1, 10, 5), 33.741, -118.241, 0.0, 0.0, 0, 5),
        (1, datetime(2024, 9, 1, 10, 5), 33.741, -118.241, 0.0, 0.0, 0, 5),
        (2, datetime(2024, 9, 1, 10, 20), 33.745, -118.245, 11.0, 0.0, 0, 0),
    ])  # fmt: skip
    run_once()
    assert spark.read.parquet(str(out)).count() == 0, "the hour must not be emitted before the watermark passes it"

    # a report at 11:30 moves the watermark past 11:00 + 15 min, closing the 10:00 hour
    write_batch(src, "b.parquet", [(1, datetime(2024, 9, 1, 11, 30), 33.741, -118.241, 0.0, 0.0, 0, 5)])
    run_once()
    run_once()  # watermark advances at the end of a batch; the next batch emits the closed window
    # format in the Spark session (UTC); collect() would convert timestamps to the laptop's local time
    rows = spark.read.parquet(str(out)).withColumn("hour", F.date_format("hour_utc", "yyyy-MM-dd HH:mm")).collect()
    assert len(rows) == 1
    r = rows[0]
    assert r.hour == "2024-09-01 10:00"
    assert (r.n_pings, r.n_vessels, r.n_stationary, r.n_underway, r.n_cargo, r.n_tanker) == (2, 2, 1, 1, 1, 1)


def test_bay_hourly_counts_each_vessel_once_across_cells(spark, tmp_path):
    src, out, chk = tmp_path / "src", tmp_path / "out", tmp_path / "chk"
    src.mkdir()
    registry = spark.createDataFrame([(1, 71), (2, 81), (3, 37)], "mmsi long, vessel_type int")
    stream_schema = T.StructType(
        [T.StructField("ts", T.TimestampType()) if f.name == "ts" else f for f in POSITION.fields]
    )

    def run_once():
        positions = spark.readStream.schema(stream_schema).parquet(str(src))
        q = (
            live_bay_hourly(positions, registry, "15 minutes")
            .writeStream.outputMode("append")
            .format("parquet")
            .option("path", str(out))
            .option("checkpointLocation", str(chk))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    # vessel 1 (cargo) at anchor, reported twice from two receivers; vessel 2 (tanker) crosses three cells;
    # vessel 3 (pleasure craft) moored
    write_batch(src, "a.parquet", [
        (1, datetime(2024, 9, 1, 10, 5), 33.70, -118.20, 0.1, 0.0, 0, 1),
        (1, datetime(2024, 9, 1, 10, 5), 33.70, -118.20, 0.1, 0.0, 0, 1),
        (2, datetime(2024, 9, 1, 10, 10), 33.701, -118.301, 12.0, 0.0, 0, 0),
        (2, datetime(2024, 9, 1, 10, 20), 33.721, -118.281, 12.0, 0.0, 0, 0),
        (2, datetime(2024, 9, 1, 10, 30), 33.741, -118.261, 12.0, 0.0, 0, 0),
        (3, datetime(2024, 9, 1, 10, 40), 33.76, -118.19, 0.0, 0.0, 0, 5),
    ])  # fmt: skip
    write_batch(src, "b.parquet", [(1, datetime(2024, 9, 1, 11, 30), 33.70, -118.20, 0.1, 0.0, 0, 1)])
    run_once()
    write_batch(src, "c.parquet", [(1, datetime(2024, 9, 1, 11, 31), 33.70, -118.20, 0.1, 0.0, 0, 1)])
    run_once()
    rows = spark.read.parquet(str(out)).withColumn("hour", F.date_format("hour_utc", "yyyy-MM-dd HH:mm")).collect()
    assert len(rows) == 1
    r = rows[0]
    assert r.hour == "2024-09-01 10:00"
    assert (r.n_pings, r.n_vessels, r.n_cargo_tanker, r.n_cargo_tanker_anchored, r.n_tanker) == (5, 3, 2, 1, 1)
    assert "cell_lat" not in spark.read.parquet(str(out)).columns
