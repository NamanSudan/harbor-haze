# Live operations

How to start, check, stop and recover the live stack. Run every command from the repository root.
Timings and memory below were measured on one laptop (Docker Desktop with 12 CPUs and 18 GiB) in runs
of 2 to 4.5 hours between 2026-11-28 and 2026-12-01, sampling `docker stats`, Kafka offsets and the sink
folders every 5 minutes.

## Before the first start

| Need | Why | How |
|---|---|---|
| `AISSTREAM_API_KEY`, `AIRNOW_API_KEY` in `.env` | the AIS and AirNow producers exit at once without them (NWS needs no key) | `make env`, then edit `.env` |
| `data/lake/raw/vessel_registry/` | without it no live vessel has a type, so every cargo and tanker count is 0 | `make vessel-features` (or unzip the shared lake into `data/`) |
| `data/models/` | the API answers 503 "models not found" without it | `make warehouse-load && make train` |
| Docker memory of at least 8 GiB, 10 GiB to be safe | see the table below | Docker Desktop settings |

## Start and check

```bash
make live        # builds the image if the code changed (1-3 min), then starts everything
make ps          # 9 containers Up, kafka "healthy" (kafka-init has exited, so it is not listed)
make logs s=producer-ais      # "AISStream: N messages sent so far" every minute
make logs s=stream-vessels    # "started query ..." four times, then quiet
```

- Kafka console: http://localhost:8085. The topics `features.vessel_hourly` and `features.bay_hourly`
  get new messages every minute once positions flow.
- API: http://localhost:8000/health shows whether the models are loaded and the newest timestamp of
  each input. http://localhost:8000/docs lists the endpoints.
- Page: http://localhost:8501. Until the first full hour lands it shows a yellow "no finished hour yet"
  box with the time of each input. That is expected.
- `make up` starts only Kafka, the topics and the console; `make app` only the API and the page (useful
  to look at hours already in the lake without running producers).

### Registry step, 15 minutes after a start

`stream-vessels` reads the vessel registry once when it starts. Vessels first seen live are counted, but
not as cargo or tanker, until the registry has their `ais.static` message. Once the stack has run for
about 15 minutes, and before the hour you want to show begins:

```bash
make registry
docker compose -f infra/docker/compose.yaml --env-file .env --profile live restart stream-vessels
```

The restart resumes from the checkpoint; nothing is lost or counted twice. Without this step the
cargo/tanker count ran about 8 % low (49 instead of 53 in one measured hour).

## Timings

| Event | When | Measured |
|---|---|---|
| Containers Up after `make live` (image already built) | about 30 s | 2026-12-01, after a `make down` |
| Hour H written to `lake/stream/` | **H + 77 min** (end of H + 15-min watermark + about 2 min until a batch passes it) | H+77:05 for cells and H+77:19 for the bay table on 2026-11-28; every hour from 15:00 to 18:00 UTC on 2026-12-01 at H+1:17 |
| First prediction on the page | 1 h 17 min to 2 h 17 min after the start | the first hour after a start is partial and skipped |
| 24-hour chart draws a line | after the second full hour | one point draws no line |
| Measured NO2 / PM2.5 from AirNow | 1-3 h after the hour | AirNow publishes the AQI first, the value later |

So to show hour H at a given time, start the stack at least 20 minutes before H (to leave room for the
registry step) and present after H + 80 minutes. Starting earlier only adds hours.

The page warns when the hour it shows is more than 2.5 h old, when the newest wind report is more than
2 h old, and when the newest AirNow hour is more than 4 h old.

## Memory and CPU

| Container | Peak memory | Notes |
|---|---|---|
| `stream-vessels` | 5.15 GiB | 3 GB Spark heap (`STREAM_VESSELS_MEMORY`) plus off-heap. Fails with OutOfMemoryError at 1 GB. CPU 100-270 %, with spikes to every CPU Docker has. |
| `kafka` | 1.17 GiB | |
| `stream-bronze` | 0.88 GiB | 1 GB heap (`STREAM_BRONZE_MEMORY`); heap after GC stays near 100 MB |
| `api`, `ui`, `console` | 0.25, 0.15, 0.20 GiB | |
| three producers | about 30 MiB each | |
| **Sum of peaks** | **about 7.9 GiB** | 2026-12-01, 4 h 26 min run |

Micro-batches run every minute. The bay query is the heaviest: median 21-22 s, at most 52-58 s, so it
stays inside the 1-minute trigger (about 100 batches per query in each of two runs on 2026-11-28).

## Stop

```bash
make down
```

Stops and removes every container of the stack (Kafka, the console and the `live` profile). The Kafka volume (all topics and offsets), the
checkpoints and the lake are kept, so the next `make live` resumes where it stopped. The hour in which
the stack stopped and the first hour after the next start land as partial hours; the API skips them.
Postgres is in its own `warehouse` profile: `make live` does not start it and `make down` does not stop it.

## Failures

| What you see | Cause | What to do |
|---|---|---|
| A container restarts by itself | a crash (every live container except the one-shot `kafka-init` has `restart: unless-stopped`) | nothing; Docker restarts it within a minute. Tested with `kill -9` of the producers, the API, Kafka and the console. |
| A container is missing from `make ps` (`docker compose -f infra/docker/compose.yaml --profile live ps -a` shows it as Exited) | it was stopped with `docker stop` or `docker kill` (Docker treats that as a manual stop and does not restart it) | `make live` (starts only what is missing) |
| A producer restarts about once a minute; its log says `AISSTREAM_API_KEY is not set` (or `AIRNOW_...`) | key missing in `.env` | add the key, `make live` |
| `stream-vessels` keeps restarting; `make logs s=stream-vessels` shows `OutOfMemoryError` | heap too small | `STREAM_VESSELS_MEMORY=4g` in `.env`, `make live` |
| Page: "No recent data from: measured air quality (AirNow)" | AirNow down or the producer stopped | predictions go on (AirNow is not a model input). The producer logs `poll failed` and catches up by re-polling the last 3 h. |
| Page: "No recent data from: wind (NWS)", then no new hours | NWS down | an hour needs a wind report within 90 min, so new hours stop after about 1.5 h; they resume when NWS answers |
| No new hours, ships stale | AISStream down or `stream-vessels` stopped | the producer reconnects with backoff (1 s doubling to 60 s; also after 90 s of silence). When `stream-vessels` is back, it catches up from Kafka: stopped for 16 minutes across an hour boundary, that hour still landed on time with no duplicates. |
| Kafka stopped | | producers buffer and deliver when it is back, for up to 5 minutes (the Kafka client's default delivery timeout; after that the log shows `delivery failed` and those messages are lost); the streaming jobs restart a few times and then continue. Tested with a 2.5-minute stop. |
| Docker Desktop restarted or the laptop rebooted | | open Docker Desktop and wait; the containers come back by themselves unless `make down` ran. Keep the laptop on power and awake (`caffeinate -dims` on macOS) during a demo. |
| After `make train` the API still shows the old threshold | the API loads the models once per process | `docker compose -f infra/docker/compose.yaml --env-file .env --profile live restart api` |

## Clean start

Only when the state is broken (for example after a change to the streaming query or the topic layout):

```bash
make reset-live    # asks for "yes"; CONFIRM=yes skips the question
make live
```

`reset-live` stops the stack and deletes the Kafka volume `harbor-haze_kafka-data`, `data/checkpoints`
and `data/lake/stream`, and nothing else (`lake/raw`, `lake/features`, `data/models` and the Postgres
volume stay). It deletes the three together because the file sinks remember the batch numbers they
have written in `lake/stream/*/_spark_metadata`: with fresh checkpoints and old sink folders they would
skip every batch number they have seen, without an error. After a reset, run the registry step again
and wait about 80 minutes for the first full hour.

## What never to run

On a machine whose live data you want to keep:

- `make reset-live`, `docker compose ... down -v` or `docker volume rm harbor-haze_kafka-data`: they
  delete every topic, and with them the AirNow and NWS history that exists only in Kafka and bronze.
- Deleting `data/checkpoints` on its own (see above), or anything under `data/lake/stream/`.
- `docker system prune --volumes`.
- `docker stop` / `docker kill` on a container you want back: use `make down` and `make live`.
- `make train` while the stack runs, unless you restart `api` afterwards.
