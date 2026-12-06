# harbor-haze

**Does ship traffic near the Port of Los Angeles / Long Beach help predict hourly air quality?**

We join vessel positions (AIS) to nearby air-quality monitors and test whether vessel activity
(how many ships, how fast, anchored or underway, what type) improves hourly PM2.5 and NO2
prediction beyond weather and wildfire smoke. The same pipeline runs on live data
to drive a prototype early-warning alert based on AirNow AQI categories.

## Data

| Source | Mode | What we use |
|---|---|---|
| [NOAA MarineCadastre AIS](https://hub.marinecadastre.gov/pages/vesseltraffic) | historical | Every vessel position in US waters, one file per day (national), cut to San Pedro Bay |
| [AISStream](https://aisstream.io) | live | Vessel positions and static data over WebSocket |
| [EPA AQS hourly data](https://aqs.epa.gov/aqsweb/airdata/download_files.html) | historical | Hourly PM2.5, NO2 and wind at monitors within 30 km of the port |
| [AirNow API](https://docs.airnowapi.org/) | live | Current PM2.5, NO2 and ozone near the port |
| [NOAA GHCN-Hourly](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) | historical | Wind, temperature, humidity at Long Beach and LAX airports |
| [NWS API](https://www.weather.gov/documentation/services-web-api) | live | Latest observations at KLGB and KLAX |
| [NOAA HMS smoke](https://www.ospo.noaa.gov/products/land/hms.html) | historical | Daily smoke polygons (is the port under smoke?) |

The study area, time windows and every URL live in [`config/sources.yaml`](config/sources.yaml).
Two windows are compared on purpose: **Sep-Nov 2021**, when dozens of ships queued at anchor in
San Pedro Bay, and **Sep-Nov 2024**, after ships were held offshore. The AIS alone is about
300 MB per day compressed: the full window reads 54.6 GB (1.55 billion national position reports)
with Spark and keeps the 30.9 million inside the study area.

## Architecture

```mermaid
flowchart LR
  H["Historical sources<br/>AIS, EPA, weather, NOAA smoke"] --> B["Spark batch jobs<br/>ingest + vessel features"]
  L["Live sources<br/>AISStream, AirNow, NWS"] --> K["Kafka + Spark streaming<br/>hourly vessel features"]
  B --> D[("Parquet lake<br/>raw, features, stream")]
  K --> D
  D --> W["Warehouse<br/>Postgres, 9 tables, 2 model views"]
  W --> M["Model<br/>hourly NO2 + MLflow runs"]
  M --> A["API + alert page<br/>predicted NO2"]
  K -. live features .-> A
```

The same pipeline in more detail, batch on the left and live on the right:

```
 historical (batch, Spark)                                live (streaming)
 ─────────────────────────                                ────────────────
 MarineCadastre AIS ─┐                      AISStream ──► ais.positions / ais.static ─┐
 EPA AQS hourly ─────┤                      AirNow ─────► airnow.observations ────────┤ Kafka
 GHCN-Hourly ────────┼─► data/lake/raw      NWS ────────► weather.observations ───────┘
 HMS smoke ──────────┘        │                                   │
                              ▼                                   ▼
               vessel_hourly (batch) ◄── same feature code ──► vessel_hourly (Spark Structured Streaming)
                              │                                   │
                              ▼                                   ▼
                       warehouse / model / API / UI   ◄──   features.vessel_hourly + data/lake/stream
```

Vessel features are computed by one function (`src/harbor_haze/features.py`) for both the
historical backfill and the live stream, so training and serving see the same features.

## Hypothesis

On onshore wind (from the anchorage, S-SW of the Long Beach monitor), more cargo and tanker ships at anchor means higher NO2 at Long Beach (monitor 4009). On offshore wind, and at the Compton monitor (1302), it should not. The model compares weather + time against the same plus anchored-ship counts.
Road traffic is not in the data, so it is not controlled for.

## Warehouse

A Postgres star schema (fact constellation) built from the lake: five fact tables sharing `dim_time` and `dim_station`, plus `dim_parameter` and `dim_smoke`. Two views are the modeling interface:

- `v_hourly_model`: one row per hour (4,368 rows). NO2 at Long Beach and Compton, PM2.5, bay-wide anchored cargo/tanker count, airport wind, monitor wind, calm flag.
- `v_pm25_model`: one row per PM2.5 reading.

```bash
make warehouse-up      # Postgres in Docker
make warehouse-load    # lake -> tables -> views, one transaction
make warehouse-psql    # SQL prompt; src/harbor_haze/warehouse/queries.sql has examples
```

Rules baked into the load: all joins in UTC (local time kept in `dim_time`); ship counts are NULL, not 0, in the 106 low-AIS-coverage hours; wind direction is NULL when calm; monitor wind is in knots, airport wind in m/s.

Key numbers: 27,831 fact rows; 4,326 NO2 hours at Long Beach, of which 4,215 have wind measured at the monitor (2,849 with airport wind); anchored cargo/tanker ships in the bay average 49.7 in 2021 and 13.3 in 2024, so compare within a year.

## Model and results

**Technique:** ordinary least squares linear regression (scikit-learn `LinearRegression` in a `Pipeline`;
hour and weekday one-hot encoded). Two models predict hourly NO2 at the Long Beach monitor (06-037-4009) on
the same hours. **A** (weather and time): local hour of day, day of week, wind speed, wind direction as sine and
cosine, onshore flag (wind from the anchorage, 150-210 degrees), HMS smoke density, 2024 indicator. **B** = A +
anchored cargo/tanker ships in the bay + ships x onshore. Linear, because the question is whether one variable
adds anything: the ship terms come out in ppb per ship. Validation: 5-fold `GroupKFold` with each ISO week held
out whole (28 weeks), scored by MAE of the out-of-fold predictions; 95 % intervals from a bootstrap of the weeks.

```bash
make warehouse-load && make train   # main analysis -> data/model_results.md
make train-season                   # robustness check: month, then year-month in the baseline
make intervals                      # bootstrap intervals, ships x onshore CI, robustness -> data/model_intervals.md
make mlflow-ui                      # browse the runs at http://localhost:5000
```

Every fit is an MLflow run (experiment `harbor-haze-no2`, 24 runs per full training) with its parameters (target,
wind source, features, CV scheme, estimator), metrics (MAE overall/onshore/offshore, ship coefficients) and the
fitted pipeline. Runs: `data/mlflow.db` and `data/mlartifacts/`. Served models and alert threshold:
`data/models/` (`no2_lb_4009_A`, `no2_lb_4009_B`, `no2_lb_4009_meta.json`). All of `data/` is gitignored.

| Monitor | Wind | Hours (onshore) | MAE A | MAE B | B - A, ppb [95 % interval] |
|---|---|---|---|---|---|
| Long Beach 4009 | at the monitor | 4,200 (1,102) | 6.828 | 6.787 | -0.041 [-0.155, +0.075] |
| Long Beach 4009 | airport | 3,902 (645) | 6.852 | 6.726 | -0.126 [-0.331, +0.047] |

**No detectable ship effect at this monitor at hourly resolution.** An onshore ship effect larger than about
3 ppb between the 2021 queue and no queue is ruled out; a smaller one is not. With calendar month in both models
B - A is +0.000 [-0.078, +0.077]; lagged ship counts, daily means, a wider sector, gradient boosting and PM2.5
as the target don't change this.

Serving: `make live` (whole stack) or `make app` (API and page only). API on http://localhost:8000 (`/predict`,
`/history`, `/health`, docs at `/docs`), alert page on http://localhost:8501. Model A drives the alert;
"Elevated" is the top 10 % of model A's own predictions (20 ppb and above). More: [architecture](docs/architecture.md),
[live features](docs/live-features.md), [live operations](docs/live-operations.md), [final report](docs/final-report.pdf).

## Quick start

Requirements: Docker, [uv](https://docs.astral.sh/uv/), Java 17 (for Spark on the host; if `java -version`
is not 17, set `JAVA_HOME` in `.env`), GNU make, Terraform (repo owner only).

```bash
make setup                 # .venv from uv.lock + git hooks
make env                   # creates .env; add AISSTREAM_API_KEY and AIRNOW_API_KEY
make check                 # lint + tests

make ingest                # historical sources for the small dev window (2 days)
make ingest WINDOW=full    # the full study windows (long; run in the background)
make lake-summary          # what landed, rows per table, GB downloaded

make up                    # Kafka + topics + console at http://localhost:8085
make live                  # + live producers + streaming jobs
make logs s=producer-ais   # follow one service
make down
make reset-live            # clean start: clears topics, stream checkpoints and data/lake/stream
```

All ingestion jobs are idempotent: rerunning a window rebuilds the same partitions, and AIS days
already in the lake (a partition with readable parquet files and at least one row) are skipped
unless `--force` is passed.

## Repository layout

```
config/            study area, windows, source URLs, Kafka topics
src/harbor_haze/
  ingestion/       historical loaders (AIS, EPA, GHCN-Hourly, HMS) and batch vessel features
  streaming/       live producers, topic creation, Spark Structured Streaming jobs
  warehouse/       Postgres star schema, loader, model views, example queries
  modeling/        NO2 models A vs B, weekly blocked CV, MLflow runs
  serving/         live API (FastAPI) and alert page (Streamlit)
  features.py      vessel features shared by batch and streaming
infra/
  docker/          compose stack and the pipeline image
  github/          this repository's settings, collaborators, branch protection and labels (Terraform)
tests/             unit tests (no network, Spark in local mode)
```

## Documentation

- [Architecture](docs/architecture.md): every component, the code that implements it, and a diagram.
- [Data layout](docs/data-layout.md): every dataset in the lake, Kafka and the warehouse: grain, keys,
  partitions, time zones, writers and readers.
- [Live operations](docs/live-operations.md): starting, checking, stopping and recovering the live stack.
- [Live features](docs/live-features.md): how an hour of live features is computed and how it matches
  the batch features.
- [Final report](docs/final-report.pdf): the project report (IEEE format): data, system, model, results.

## How we work

- **`dev`** is where work is integrated and tested; **`main`** holds the deliverable.
  Branch off `dev` (`feat/...`, `fix/...`), open a PR into `dev`, and get one teammate's approval.
  PRs into `dev` are squash-merged. When `dev` is ready, a PR from `dev` into `main` promotes it with a
  merge commit, so the two branches keep one history.
- Nobody commits or pushes straight to `dev` or `main`. GitHub branch protection requires a PR with one
  approval and green checks before anything merges into either branch. CI (`branch-policy`) fails PRs that
  break the flow, and the git hooks from `make setup` stop direct pushes locally. Every PR also needs green lint, tests, secret scan, image build and
  Terraform validate.
- One issue per task, labelled by lane (`lane: ingestion`, `lane: warehouse`, `lane: modeling`, ...).
- Keys live only in `.env` (gitignored). `make setup` installs pre-commit hooks that block
  private keys and secrets.
