# Live features

How one hour of live data becomes the input of the served model, and where that differs from the
historical (batch) features the model was trained on. Code: `streaming/vessel_stream.py` (ships),
`streaming/kafka_to_lake.py` (bronze), `serving/live.py` (wind, AirNow, model input),
`features.py` (shared with batch).

## 1. Positions in

`producer-ais` subscribes to AISStream for the study bounding box and sends each position report to
`ais.positions` as flat JSON, keyed by MMSI. `ts` is the receiver time in UTC, cut to the second.
`stream-vessels` reads the topic every minute and:

- parses the JSON, drops rows without a position, and sets a speed outside 0-60 knots to null (the same
  rule as the batch loader);
- joins the vessel type from the vessel registry (`lake/raw/vessel_registry`, copied into memory once
  at start and broadcast). Position reports carry no type; MarineCadastre rows do, so batch needs no join.

## 2. Repeats and late data

The same report can arrive from several AIS receivers. Both paths keep one row per `(mmsi, ts)`: batch
with `dropDuplicates`, the stream with `dropDuplicatesWithinWatermark`, which remembers keys only as
long as the watermark needs them.

The watermark is **15 minutes** on `ts`: a position more than 15 minutes older than the newest position
seen is dropped, and an hour is closed once the watermark passes its end. Measured on 2026-11-28, reports
arrived a median 3 s and at most 21 s after their `ts`, with no report out of order, so nothing was
dropped for lateness. The watermark moves only when new positions arrive: if the AIS feed stops, the
open hour stays open until data flows again.

## 3. Hourly aggregates

Positions are grouped into 1-hour tumbling windows on `ts` (`hour_utc` = start of the window), by the
same functions as batch: `vessel_hourly` (per 0.02 degree grid cell, named by its south-west corner)
and `bay_hourly` (the whole bounding box, each vessel once per hour).

| Count | A vessel counts when |
|---|---|
| `n_vessels` | it has at least one report in the cell (or bay) and hour |
| cargo / tanker | its AIS ship type is 70-79 / 80-89 (passenger 60-69, tug 31, 32, 52) |
| stationary | at least one report has status 1 (at anchor) or 5 (moored), or speed under 0.5 knots |
| underway | at least one report is not stationary (so a ship that arrives and anchors is in both) |
| `n_cargo_tanker_anchored` | it is cargo or tanker and at least one report has status 1. Moored ships (status 5) are left out: many run on shore power at the berth. **This is the model's ship feature.** |

Counts are distinct MMSIs with `approx_count_distinct`, because Spark cannot stream an exact distinct
count: 2 % relative error per cell (`CELL_RSD`), 1 % for the bay (`BAY_RSD`). Against an exact recount
from bronze, a closed live bay hour matched in every cargo, tanker, stationary and anchored count, and
`n_vessels` was off by at most 1 (2026-11-28, two hours).

## 4. Sinks and exactly-once

| Sink | Mode | What lands | Guarantee |
|---|---|---|---|
| `lake/stream/vessel_hourly`, `lake/stream/bay_hourly` | append, Parquet | each hour **once**, after the watermark closes it (about 77 minutes after it starts) | exactly-once: the checkpoint stores the Kafka offsets and state per batch, and the file sink commits each batch's files in `_spark_metadata`, so a batch replayed after a crash is not written twice |
| `features.vessel_hourly`, `features.bay_hourly` topics | update | the open hour's running values, for every cell or hour that changed in the batch | at-least-once (Spark's Kafka sink); a reader keeps the latest message per (hour, cell) or per hour: the cell key has no hour, and the previous hour can still change until the watermark closes it |
| `lake/stream/bronze` | append, Parquet | every message of the four input topics, as received | exactly-once per `(topic, partition, offset)` |

Checked after `kill -9` of containers, restarts of `stream-vessels` across an hour boundary and
`make down` / `make live` cycles: 0 duplicate `(topic, partition, offset)` in bronze (11,836 rows) and 0
duplicate keys in the two hourly tables (431 and 8 rows) on 2026-12-01.

The producers use Kafka's idempotent producer, so a retried send is not stored twice. Some records are
still sent again on purpose: AirNow first publishes an hour without its concentration and fills it in
1-3 hours later, so the producer re-sends a record whenever its value, AQI or category changes; and
after a restart AirNow re-sends its last 3 hours and NWS its latest observation. Readers keep the
latest record per key (below), so these repeats are harmless.

The lake gets no row for an hour without positions, and the stream has no `low_coverage` flag: the
batch threshold (2,000 reports an hour) comes from the historical feed, and every live hour is below it.

## 5. The rest of the model input (`serving/live.py`)

For each closed hour in `lake/stream/bay_hourly`, the API builds one row shaped like the training view:

| Input | Live | Batch (training) |
|---|---|---|
| Ships | `n_cargo_tanker_anchored` of the hour | the same column from `features/bay_hourly`; NULL in low-coverage hours, which are not used |
| Partial hours | the first hour after a start or a gap, and an hour followed by a gap (unless it is the newest), are dropped: they land with too few reports but are not marked | not needed |
| Wind | Long Beach airport (NWS `KLGB`): the last report inside the hour (normally the :53 routine one), else the report nearest the half hour within 90 minutes, else the hour is skipped. km/h / 3.6 = m/s. Speed 0 means calm (no direction); a missing direction with wind is dropped | Long Beach airport (GHCN-Hourly): every report in the hour averaged, direction as a vector mean; calm only if every report was calm |
| Hour of day, weekday | from `hour_utc` in America/Los_Angeles, Monday = 0 | `dim_time`, same rule |
| Smoke | 0: HMS smoke is daily and not live | HMS density over the port that local day |
| Year | the 2024 level (any year from 2024 on) | 2021 or 2024 |

`add_features` in `modeling/train.py` then derives the wind sine and cosine, the onshore flag (wind from
150-210 degrees, towards the monitor from the anchorage) and the ship x onshore term, for both training
and serving.

Measured NO2 and PM2.5 come from `airnow.observations` in bronze. AirNow's `RawConcentration` is used,
the hourly value comparable with EPA's hourly data, not its multi-hour NowCast. For each
`(site_id, parameter, ts)` the record with the highest `(partition, offset)` wins. Offsets restart from 0
only after `make reset-live`, which also clears bronze, so "highest offset" is always "sent last".
AirNow is shown next to the prediction; it is not a model input.

## 6. How live compares with batch

The aggregation code is the same, so the differences come from the feeds:

| | Live, 5 hours in `lake/stream` with the stack up all hour (2026-11-28 13:00 UTC, which spans a 1.5-minute restart, and 2026-12-01 15:00-18:00 UTC) | Batch, 2024, hours not low-coverage (p10 / median / p90) |
|---|---|---|
| reports per hour | 1,135-1,479 | 5,150 / 6,609 / 8,141 |
| vessels | 243-269 | 289 / 320 / 370 |
| cargo and tanker | 43-48 | 39 / 48 / 54 |
| anchored cargo and tanker | 11-13 | 9 / 13 / 17 |

AISStream sees far fewer reports and small craft than the MarineCadastre files, but the cargo, tanker
and anchored counts, the only ones the model uses, sit at the 2024 median. Compare vessel counts
between the two, never `n_pings`.
