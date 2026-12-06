# Data layout

Every dataset the pipeline writes: where it is, what one row is, how it is partitioned, who writes and
who reads it, and the time zone of each timestamp. `data/` is not in git; `make ingest WINDOW=full`
rebuilds the lake (plain `make ingest` loads only the 3-day `dev` window), `make live` fills
`lake/stream/`. Column definitions for the
vessel tables and the counting rules are in [`data/README.md`](../data/README.md).

Row counts are from the full study windows (182 days: 2021-09-01 to 2021-11-30 and 2024-09-01 to
2024-11-30), read with `make lake-summary` and `psql` on 2026-12-02. The stream counts are whatever the
live stack had written by then and grow while it runs.

**Time zones.** Every `ts`, `ts_utc`, `hour_utc` and `kafka_ts` is UTC (Spark runs with
`spark.sql.session.timeZone=UTC`), and every `date=` partition is a UTC day. The exceptions are named in
the tables: EPA's `ts_local` (local standard time, UTC-8 all year), the HMS `date` (the day of the
analysis file) and the warehouse's `*_local` columns (America/Los_Angeles, with daylight saving).

## Lake: `data/lake/raw/` (batch)

| Path | One row is | Key columns | Partitioned by | Rows | Written by | Read by |
|---|---|---|---|---|---|---|
| `raw/ais/` | one AIS position report inside the bounding box | `mmsi`, `ts` (UTC), `lat`, `lon`, `sog`, `status`, `vessel_type` | `date=` (UTC day of `ts`) | 30,932,240 (16.7 M in 2021, 14.2 M in 2024) | `make ingest-ais` | `make vessel-features`, `make registry` |
| `raw/epa_hourly/` | one monitor (site and instrument `poc`) x parameter x hour | `site_id` (`06-037-4009` format), `poc`, `ts_utc`, `ts_local` (UTC-8), `value`, `units` | `param=` (`no2`, `pm25`, `pm25_nonref`, `wind`), `date=` (UTC) | 53,762 at 5 sites | `make ingest-epa` | `make warehouse-load` |
| `raw/ghcnh/` | one airport weather report (routine or special; can be several per hour) | `ts_utc`, `wind_direction` (deg, null when calm or variable), `wind_speed` (m/s), `wind_calm`, temperature, humidity | `station=`, `year=` | 12,860 | `make ingest-weather` | `make warehouse-load` |
| `raw/hms_smoke/` | one day | `date` (day of the HMS file), `smoke_density` (0-3), `smoke_polygons`, `file_found` | `year=` | 182 | `make ingest-smoke` | `make warehouse-load` |
| `raw/vessel_registry/` | one vessel (MMSI) | `mmsi`, `vessel_type`, `length`, `draft`, `seen_at` (UTC) | none, one file | 4,730 | `make vessel-features`, `make registry` | `stream-vessels` (once, at start) |

The registry takes the latest known type per MMSI from `raw/ais` plus the live `ais.static` messages in
`stream/bronze`. EPA wind speed is in knots, GHCN-Hourly in m/s (see the units table in
[`data/README.md`](../data/README.md#wind-units)).

## Lake: `data/lake/features/` (batch)

| Path | One row is | Key | Partitioned by | Rows | Written by | Read by |
|---|---|---|---|---|---|---|
| `features/vessel_hourly/` | one 0.02 degree grid cell x hour that had at least one position | `hour_utc` (UTC), `cell_lat`, `cell_lon` (south-west corner) | `date=` (UTC) | 721,792 | `make vessel-features` | `make warehouse-load` |
| `features/bay_hourly/` | one hour, whole bounding box, every hour of every loaded window | `hour_utc` (UTC) | none, one file | 4,368 (106 flagged `low_coverage`) | `make vessel-features` | `make warehouse-load` |

Don't add `vessel_hourly` counts across cells: a moving ship is counted in every cell it crosses. Use
`bay_hourly` for bay-wide counts.

## Lake: `data/lake/stream/` (live)

| Path | One row is | Key | Partitioned by | Written by | Read by |
|---|---|---|---|---|---|
| `stream/bronze/` | one Kafka message, as received | `topic`, `partition`, `offset`; `kafka_ts` (UTC); `key`; `payload` (the JSON text) | `topic=`, `date=` (UTC day of `kafka_ts`) | `stream-bronze` | API (AirNow and NWS records), `make registry` (`ais.static`) |
| `stream/vessel_hourly/` | one grid cell x hour, written once after the hour closes | `hour_utc`, `cell_lat`, `cell_lon` | none | `stream-vessels` | nothing in the repo yet |
| `stream/bay_hourly/` | one hour, whole bay, written once after it closes | `hour_utc` | none | `stream-vessels` | API |

- On 2026-12-02 bronze held 11,865 messages (8,499 `ais.positions`, 2,956 `ais.static`, 372 AirNow,
  38 NWS) and the two hourly tables 431 and 8 rows.
- Timestamps inside `payload`: AIS `ts` is UTC, truncated to the second; AirNow `ts` is the UTC start of
  the hour; NWS `ts` is ISO 8601 with a `+00:00` offset.
- `stream/bay_hourly` has the batch columns without `low_coverage`, and only hours with positions. Each
  micro-batch writes files even when no hour closed, so most files in these folders are empty (297 of
  305 in `bay_hourly`). Spark lists the committed files in `_spark_metadata/`.
- `data/checkpoints/` holds the streaming state and Kafka offsets of the five streaming queries
  (`bronze`, and a lake and a Kafka query for each of the two hourly tables). It belongs with
  `lake/stream/`: delete them only together (`make reset-live`), see
  [live-operations.md](live-operations.md#what-never-to-run).

## Kafka topics

| Topic | Message is | Key | Partitions | Retention | Producer | Consumers |
|---|---|---|---|---|---|---|
| `ais.positions` | one position report | MMSI | 3 | 7 days | `producer-ais` | `stream-bronze`, `stream-vessels` |
| `ais.static` | one ShipStaticData message (type, name, size) | MMSI | 1 | compacted (latest per MMSI) | `producer-ais` | `stream-bronze` |
| `airnow.observations` | one site x parameter x hour; sent again when AirNow revises it | site id | 1 | 30 days | `producer-airnow` | `stream-bronze` |
| `weather.observations` | one NWS observation | station | 1 | 30 days | `producer-nws` | `stream-bronze` |
| `features.vessel_hourly` | running values of one cell for the open hour, once a minute | `cell_lat:cell_lon` | 1 | 30 days | `stream-vessels` | console only |
| `features.bay_hourly` | running bay values for the open hour, once a minute | hour, `yyyy-MM-ddTHH:mmZ` | 1 | 30 days | `stream-vessels` | console only |

## Models and runs: `data/`

| Path | Contents | Written by | Read by |
|---|---|---|---|
| `models/no2_lb_4009_A/`, `_B/` | the two served scikit-learn pipelines (MLflow format) | `make train` | API (loaded once per process) |
| `models/no2_lb_4009_meta.json` | onshore sector, Elevated threshold (`elevated_from_ppb`), training range of the ship count, CV errors | `make train` | API |
| `mlflow.db`, `mlartifacts/` | every MLflow run and its artifacts | `make train`, `make train-season` | `make mlflow-ui` |
| `model_results*.md` | the result tables | `make train`, `make train-season` | people |
| `manifest.jsonl` | one line per load: bytes downloaded, rows read, rows kept | every ingestion job | `make lake-summary` |
| `cache/`, `staging/` | EPA, GHCN-Hourly and HMS downloads (kept), AIS national files (deleted after each batch) | ingestion jobs | ingestion jobs |

## Warehouse: Postgres (`make warehouse-load`)

Dropped and rebuilt from the lake on every load. Time key `time_key` = `YYYYMMDDHH` in UTC; every
hourly join is in UTC, local time is kept in `dim_time`. Smoke is the one exception: HMS is daily, so
it joins on the local (America/Los_Angeles) date.

| Table | One row is | Key | Rows |
|---|---|---|---|
| `dim_time` | one UTC hour of the study windows | `time_key`; `ts_utc`, `ts_local`, `hour_local`, `dow_local` (Monday = 0, America/Los_Angeles) | 4,368 |
| `dim_station` | one EPA monitor | `station_key`; `site_id`, `distance_km`, nearest airport | 5 |
| `dim_parameter` | one pollutant (`pm25`, `pm25_nonref`, `no2`) | `parameter_key` | 3 |
| `dim_smoke` | one local calendar day | `date_key` (`YYYYMMDD`) | 182 |
| `fact_air_quality` | monitor x pollutant x hour (instruments at one site averaged) | `time_key`, `station_key`, `parameter_key` | 27,831 |
| `fact_weather_hourly` | airport x hour (reports averaged, direction as a vector mean) | `wx_station`, `time_key` | 8,599 |
| `fact_site_wind_hourly` | monitor x hour, wind at the monitor (knots) | `station_key`, `time_key` | 12,966 |
| `fact_vessel_activity_hourly` | monitor x hour, ships in cells within 10 km of the monitor | `station_key`, `time_key` | 8,958 |
| `fact_bay_activity_hourly` | hour, whole bay | `time_key` | 4,368 |
| `v_hourly_model` (view) | one hour: NO2 at Long Beach (4009) and Compton (1302), PM2.5, anchored cargo/tanker ships (NULL in low-coverage hours), airport and monitor wind | `time_key` | 4,368 |
| `v_pm25_model` (view) | one PM2.5 reading with everything joined | `ts_utc`, `site_id` | 8,353 |

`make train` reads `v_hourly_model` and `dim_smoke`.
