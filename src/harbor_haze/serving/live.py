"""Read the live lake written by `make live` and build the model input for each finished hour.

Sources (see data/README.md, "Live data"):
* lake/stream/bay_hourly          ships per hour, written once the watermark closes the hour (~77 min after it starts)
* lake/stream/bronze (NWS)        wind at Long Beach airport, km/h -> m/s
* lake/stream/bronze (AirNow)     observed NO2 / PM2.5; AirNow revises an hour after publishing it, so the
                                  latest record per (site, parameter, hour) by Kafka (partition, offset) wins

Nothing here writes. Every reader returns an empty frame when its source has not landed yet.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from harbor_haze.common import LAKE
from harbor_haze.modeling.train import add_features

WIND_STATION = "KLGB"  # Long Beach airport: the wind the served models were trained on (as m/s)
SITE = "06-037-4009"  # Long Beach Signal Hill: the NO2 monitor the models predict
CONTEXT_NO2_SITES = {"06-037-1302": "Compton", "06-037-4008": "710 Near Road"}
LOCAL_TZ = "America/Los_Angeles"
WIND_MAX_GAP = pd.Timedelta(minutes=90)  # nearest NWS report allowed when none falls inside the hour
SMOKE_LIVE = 0.0  # no live smoke feed (HMS is daily, historical only)
DAYS = 3  # bronze days to read: enough for a 24-hour history, keeps reads fast


# --------------------------------------------------------------------------- raw readers
def _read_parquet_dirs(dirs: list[Path]) -> pd.DataFrame:
    frames = []
    for d in dirs:
        if any(d.rglob("*.parquet")):
            frames.append(ds.dataset(d, format="parquet").to_table().to_pandas())
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def read_bronze(topic: str, lake: Path = LAKE, days: int = DAYS) -> pd.DataFrame:
    """Payload fields of the last `days` date partitions of one bronze topic, plus partition/offset."""
    base = lake / "stream" / "bronze" / f"topic={topic}"
    dirs = sorted(base.glob("date=*"))[-days:] if base.exists() else []
    raw = _read_parquet_dirs(dirs)
    if raw.empty:
        return raw
    fields = pd.json_normalize([json.loads(p) for p in raw["payload"]])
    return pd.concat([fields, raw[["partition", "offset", "kafka_ts"]].reset_index(drop=True)], axis=1)


def read_bay_hourly(lake: Path = LAKE) -> pd.DataFrame:
    """Finished hours of bay-wide ship counts, oldest first, without the partial hours around a stop.

    The stack starts and stops in the middle of an hour, and those hours land with too few pings but are not
    marked. So an hour is dropped when the hour before it is missing (the first hour after a start or a gap),
    and when the hour after it is missing, unless it is the newest hour (the hour in which the stack stopped).
    """
    df = _read_parquet_dirs([lake / "stream" / "bay_hourly"])
    if df.empty:
        return df
    df["hour_utc"] = pd.to_datetime(df["hour_utc"], utc=True)
    df = df.sort_values("hour_utc", kind="stable").drop_duplicates("hour_utc", keep="last").reset_index(drop=True)
    hour = pd.Timedelta(hours=1)
    after_gap = df.hour_utc.diff().ne(hour)  # also true for the first row
    before_gap = df.hour_utc.diff(-1).ne(-hour) & df.index.to_series().lt(len(df) - 1)
    return df[~after_gap & ~before_gap].reset_index(drop=True)


def airnow_latest(air: pd.DataFrame) -> pd.DataFrame:
    """One row per (site, parameter, hour): the newest version AirNow sent."""
    if air.empty:
        return air
    air = air.copy()
    air["ts"] = pd.to_datetime(air["ts"], utc=True)
    air = air.sort_values(["partition", "offset"])
    return air.drop_duplicates(["site_id", "parameter", "ts"], keep="last").reset_index(drop=True)


def latest_observed(air: pd.DataFrame, site: str, parameter: str) -> dict | None:
    """Most recent hour with a raw value (AirNow publishes the value 1-3 hours after the AQI)."""
    if air.empty:
        return None
    rows = air[(air.site_id == site) & (air.parameter == parameter) & air["value"].notna()]
    if rows.empty:
        return None
    r = rows.sort_values("ts").iloc[-1]
    return {
        "site_id": site,
        "site_name": r.get("site_name"),
        "parameter": parameter,
        "hour_utc": r.ts.isoformat(),
        "value": float(r.value),
        "unit": r.get("unit"),
        "aqi": None if pd.isna(r.get("aqi")) else int(r.get("aqi")),
    }


def latest_category(air: pd.DataFrame, site: str, parameter: str) -> dict | None:
    """Most recent hour with an AQI category (AirNow sends the AQI before the raw value)."""
    if air.empty or "category" not in air:
        return None
    rows = air[(air.site_id == site) & (air.parameter == parameter) & air["category"].notna()]
    if rows.empty:
        return None
    r = rows.sort_values("ts").iloc[-1]
    return {"parameter": parameter, "hour_utc": r.ts.isoformat(), "aqi": None if pd.isna(r.aqi) else int(r.aqi),
            "category": int(r.category)}  # fmt: skip


def wind_series(nws: pd.DataFrame, station: str = WIND_STATION) -> pd.DataFrame:
    """One row per report: ts, direction (deg, NaN when calm or variable), speed m/s."""
    if nws.empty:
        return pd.DataFrame(columns=["ts", "wind_direction", "wind_speed_ms"])
    w = nws[nws.station == station].copy()
    w["ts"] = pd.to_datetime(w["ts"], utc=True)
    w["wind_direction"] = pd.to_numeric(w["wind_direction_deg"], errors="coerce")
    w["wind_speed_ms"] = pd.to_numeric(w["wind_speed_kmh"], errors="coerce") / 3.6
    w = w.dropna(subset=["wind_speed_ms"])
    # NWS reports calm as direction 0 with speed 0; in training, calm hours have no direction (lgb_wind_calm)
    w.loc[w["wind_speed_ms"].eq(0), "wind_direction"] = np.nan
    # direction is only usable when known, or when the air is calm (speed 0): then it is "no direction"
    w = w[w["wind_direction"].notna() | w["wind_speed_ms"].eq(0)]
    return w.sort_values("ts").drop_duplicates("ts", keep="last")[["ts", "wind_direction", "wind_speed_ms"]]


def wind_for_hour(wind: pd.DataFrame, hour: pd.Timestamp) -> dict | None:
    """The last report inside the hour (normally the :53 routine one), else the nearest within 90 minutes."""
    if wind.empty:
        return None
    inside = wind[(wind.ts >= hour) & (wind.ts < hour + pd.Timedelta(hours=1))]
    if not inside.empty:
        r = inside.iloc[-1]
    else:
        gap = (wind.ts - (hour + pd.Timedelta(minutes=30))).abs()
        if gap.min() > WIND_MAX_GAP:
            return None
        r = wind.loc[gap.idxmin()]
    return {
        "ts": r.ts.isoformat(),
        "direction_deg": None if pd.isna(r.wind_direction) else float(r.wind_direction),
        "speed_ms": float(r.wind_speed_ms),
    }


# --------------------------------------------------------------------------- model input
def model_input(hours: pd.DataFrame, wind: pd.DataFrame) -> pd.DataFrame:
    """Rows shaped like v_hourly_model for the hours that have ships and wind, with the model features added.

    Uses the airport-wind columns the served models were trained on; smoke is 0 (no live feed) and the
    year flag is the 2024 one (add_features sets it from the timestamp).
    """
    rows = []
    for _, h in hours.iterrows():
        w = wind_for_hour(wind, h.hour_utc)
        if w is None:
            continue
        local = h.hour_utc.tz_convert(LOCAL_TZ)
        rows.append(
            {
                "ts_utc": h.hour_utc,
                "hour_local": int(local.hour),
                "dow_local": int(local.day_of_week),  # Monday = 0, as in dim_time
                "smoke_density": SMOKE_LIVE,
                "n_cargo_tanker_anchored": float(h.n_cargo_tanker_anchored),
                "n_cargo_tanker": float(h.get("n_cargo_tanker", np.nan)),
                "n_vessels": float(h.get("n_vessels", np.nan)),
                "n_pings": float(h.get("n_pings", np.nan)),
                "lgb_wind_direction": np.nan if w["direction_deg"] is None else w["direction_deg"],
                "lgb_wind_speed_ms": w["speed_ms"],
                "wind_ts": w["ts"],
            }
        )
    if not rows:
        return pd.DataFrame()
    return add_features(pd.DataFrame(rows), "lgb_wind_direction", "lgb_wind_speed_ms")


def snapshot(lake: Path = LAKE) -> dict:
    """Everything the API needs from the lake, read once per request."""
    air = airnow_latest(read_bronze("airnow.observations", lake))
    hours = read_bay_hourly(lake)
    wind = wind_series(read_bronze("weather.observations", lake))
    return {"air": air, "hours": hours, "wind": wind, "inputs": model_input(hours, wind)}
