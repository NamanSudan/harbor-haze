# Architecture

harbor-haze asks whether ship traffic near the Port of Los Angeles / Long Beach helps predict hourly
NO2 at a nearby monitor. A batch path loads three months of 2021 and three months of 2024 from four
public sources, cuts them to San Pedro Bay with Spark, builds hourly vessel features, loads a Postgres
star schema and trains two linear models (with and without ships) tracked in MLflow. A live path
streams vessel positions, air quality and weather through Kafka, computes the same hourly vessel
features with Spark Structured Streaming, and serves a predicted NO2 value and an alert level for the
last finished hour through a FastAPI service and a Streamlit page. Everything runs on one machine:
the batch jobs on the host, the live path in Docker Compose.

![System architecture: batch, live, and model and serving](img/architecture.svg)

Boxes are processes or stores; arrows point from the writer to what it writes, or from a store to its
reader. The dashed arrow is the vessel registry, which `stream-vessels` reads once when it starts.

## Components

**Configuration.** [`config/sources.yaml`](../config/sources.yaml) holds the study area (bounding box
33.35-33.85 N, 118.55-117.95 W; 30 km monitor radius; 0.02 degree grid), the two windows
(Sep-Nov 2021 and Sep-Nov 2024, plus a 3-day `dev` window), every source URL and the polling intervals.
[`config/kafka/topics.yaml`](../config/kafka/topics.yaml) declares the six topics.

### Historical (batch, on the host)

| Component | What it does | Code |
|---|---|---|
| AIS loader | Downloads one national MarineCadastre file per day (zipped CSV for 2021, GeoParquet for 2024), four days at a time, reads them with Spark, keeps positions inside the bounding box, drops repeated `(mmsi, ts)`, deletes the national file. Skips days already in the lake. | [`ingestion/ais_history.py`](../src/harbor_haze/ingestion/ais_history.py) |
| EPA loader | Reads the national hourly files for PM2.5 (88101, 88502), NO2 (42602) and wind with Spark and keeps California monitors within 30 km of the port. | [`ingestion/epa_hourly.py`](../src/harbor_haze/ingestion/epa_hourly.py) |
| Weather loader | GHCN-Hourly for Long Beach (USW00023129) and LAX (USW00023174) airports with pyarrow; stores calm and variable wind as a null direction. | [`ingestion/ghcnh.py`](../src/harbor_haze/ingestion/ghcnh.py) |
| Smoke loader | NOAA HMS daily smoke polygons; records the densest polygon over the port centre. | [`ingestion/hms_smoke.py`](../src/harbor_haze/ingestion/hms_smoke.py) |
| Vessel features | Spark: hourly vessel counts per grid cell and for the whole bay, and the vessel registry (latest ship type per MMSI). | [`ingestion/vessel_batch.py`](../src/harbor_haze/ingestion/vessel_batch.py), [`features.py`](../src/harbor_haze/features.py) |
| Warehouse | Reads the lake with pandas and rebuilds a Postgres star schema in one transaction: 5 fact tables, 4 dimensions, 2 model views. | [`warehouse/`](../src/harbor_haze/warehouse/) |
| Model training | Linear models A (weather + time of day + smoke) and B (A + anchored cargo/tanker ships and ships x onshore wind), cross-validated in blocks of one ISO week, logged to MLflow; saves the served models and their metadata in `data/models/`. | [`modeling/train.py`](../src/harbor_haze/modeling/train.py) |

### Live (Docker Compose, `make live`)

| Component | What it does | Code |
|---|---|---|
| Producers | Three containers. `producer-ais` holds a WebSocket to AISStream for the bounding box; `producer-airnow` polls AirNow every 15 min for the last 3 hours; `producer-nws` polls the latest KLGB and KLAX observations every 10 min. Each message is flattened to JSON and keyed by MMSI, site or station. | [`streaming/producers.py`](../src/harbor_haze/streaming/producers.py) |
| Kafka | One broker (Apache Kafka 3.9, KRaft), topics created by the one-shot `kafka-init` container. Data on the `harbor-haze_kafka-data` volume. | [`infra/docker/compose.yaml`](../infra/docker/compose.yaml), [`streaming/topics.py`](../src/harbor_haze/streaming/topics.py) |
| `stream-bronze` | Spark Structured Streaming: writes every message of the four input topics to `lake/stream/bronze`, as received, once a minute. | [`streaming/kafka_to_lake.py`](../src/harbor_haze/streaming/kafka_to_lake.py) |
| `stream-vessels` | Spark Structured Streaming: `ais.positions` joined with the vessel registry, repeats dropped, hourly features per cell and for the bay with the same functions as batch. Closed hours go to `lake/stream/`, running values of the open hour to the two `features.*` topics. | [`streaming/vessel_stream.py`](../src/harbor_haze/streaming/vessel_stream.py) |
| Console | Redpanda Console on http://localhost:8085 to browse topics. Nothing else reads the `features.*` topics. | compose file |

Details of the live features: [live-features.md](live-features.md).

### Model and serving

| Component | What it does | Code |
|---|---|---|
| API | FastAPI on http://localhost:8000 (`/docs`). `/predict` gives models A and B and the alert for the last finished hour; `/history` the last 1-72 finished hours with the measured NO2; `/health` model and data freshness. Reads `lake/stream` and `data/models`, not Kafka. | [`serving/api.py`](../src/harbor_haze/serving/api.py), [`serving/live.py`](../src/harbor_haze/serving/live.py) |
| Alert level | EPA AQI category for 1-hour NO2, plus an "Elevated" tier inside Good: a prediction in the top 10 % of model A's own predictions on the training hours (20.0 ppb with the current models). Predictions are floored at 0. | [`serving/alerts.py`](../src/harbor_haze/serving/alerts.py) |
| Alert page | Streamlit on http://localhost:8501. Calls the API every 60 s; never reads the lake. Warns when the hour shown is older than 2.5 h or an input is stale. | [`serving/app.py`](../src/harbor_haze/serving/app.py) |

## Where things run

| Runs on the host (`.venv`, Java 17) | Runs in Docker (the project's own services share one image, [`infra/docker/app/Dockerfile`](../infra/docker/app/Dockerfile); Kafka, the console and Postgres use their public images) |
|---|---|
| `make ingest`, `make vessel-features`, `make registry`, `make warehouse-load` (loader; Postgres itself is a container), `make train`, `make mlflow-ui`, `make check` | Kafka, `kafka-init`, console, the three producers, both streaming jobs, API, page, Postgres (`warehouse` profile) |

`data/` on the host is mounted into the containers at `/app/data`, so the batch jobs and the containers
share one lake. See [data-layout.md](data-layout.md) for every dataset and
[live-operations.md](live-operations.md) for running the live stack.
