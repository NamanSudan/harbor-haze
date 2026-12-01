"""FastAPI: predicted NO2 at Long Beach (06-037-4009) and an alert level for the last finished hour.

    make app        # API at http://localhost:8000 (docs at /docs) and the page at http://localhost:8501

Two models from task B, both trained on Long Beach airport wind:
* A, weather + time (no ships): the prediction and the alert
* B, A + anchored cargo/tanker ships: shown beside A. In the historical study the ship terms did not
  improve the prediction (see the task B pull request), so the two should stay close.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import pandas as pd
from fastapi import FastAPI, HTTPException, Query

from harbor_haze.common import LAKE
from harbor_haze.modeling import train as mt
from harbor_haze.serving import live
from harbor_haze.serving.alerts import alert_level

app = FastAPI(title="harbor-haze NO2 alert", version="0.1.0")
DESCRIPTIONS = {"A": "weather + time of day (no ships)", "B": "A + anchored cargo/tanker ships"}

# Module-level so tests can point them at a temporary lake and model folder.
lake_dir: Path = LAKE
_models: dict = {}


def load_models() -> tuple[dict, dict]:
    """Load both models and their metadata once; retry on the next request while they are missing."""
    if not _models:
        import mlflow.sklearn

        missing = [str(mt.serve_dir(m)) for m in mt.SERVE_MODELS if not mt.serve_dir(m).exists()]
        if missing or not mt.SERVE_META.exists():
            raise HTTPException(503, f"models not found ({', '.join(missing) or mt.SERVE_META}): run `make train`")
        _models["models"] = {m: mlflow.sklearn.load_model(str(mt.serve_dir(m))) for m in mt.SERVE_MODELS}
        _models["meta"] = json.loads(mt.SERVE_META.read_text())
    return _models["models"], _models["meta"]


def _num(v) -> float | None:
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else round(float(v), 2)


def predict_rows(inputs: pd.DataFrame, models: dict, meta: dict) -> list[dict]:
    """One dict per hour: ships, wind, both predictions and the alert from model A."""
    preds = {m: models[m].predict(inputs[mt.FEATURES[m]]) for m in models}
    lo, hi = meta["anchored_range"]["min"], meta["anchored_range"]["max"]
    out = []
    for i, r in inputs.reset_index(drop=True).iterrows():
        a, b = float(preds["A"][i]), float(preds["B"][i])
        ships = float(r.n_cargo_tanker_anchored)
        out.append(
            {
                "hour_utc": r.ts_utc.isoformat(),
                "hour_local": r.ts_utc.tz_convert(live.LOCAL_TZ).strftime("%Y-%m-%d %H:%M"),
                "ships": {
                    "anchored_cargo_tanker": ships,
                    "cargo_tanker": _num(r.n_cargo_tanker),
                    "vessels": _num(r.n_vessels),
                    "outside_training_range": not (lo <= ships <= hi),
                },
                "wind": {
                    "report_utc": r.wind_ts,
                    "direction_deg": _num(r.wind_dir),
                    "speed_ms": _num(r.wind_speed),
                    "calm": bool(r.wind_calm),
                    "from_anchorage": bool(r.onshore),
                },
                "predicted_no2_ppb": {"A": round(a, 1), "B": round(b, 1), "B_minus_A": round(b - a, 1)},
                "alert": alert_level(a, meta.get("elevated_from_ppb")),
            }
        )
    return out


def _observed(air: pd.DataFrame) -> dict:
    sites = {live.SITE: "Long Beach Signal Hill", **live.CONTEXT_NO2_SITES}
    return {
        "no2": live.latest_observed(air, live.SITE, "NO2"),
        "pm25": live.latest_observed(air, live.SITE, "PM2.5"),
        "no2_other_sites": [
            o | {"site_name": o.get("site_name") or name}
            for site, name in sites.items()
            if site != live.SITE and (o := live.latest_observed(air, site, "NO2"))
        ],
    }


def _freshness(snap: dict) -> dict:
    hours, wind, air = snap["hours"], snap["wind"], snap["air"]
    return {
        "ships_last_hour_utc": None if hours.empty else hours.hour_utc.max().isoformat(),
        "wind_last_report_utc": None if wind.empty else wind.ts.max().isoformat(),
        "airnow_last_hour_utc": None if air.empty else air.ts.max().isoformat(),
    }


def _model_info(meta: dict) -> dict:
    return {
        "site": live.SITE,
        "wind_source": "Long Beach airport (NWS KLGB), m/s",
        "onshore_sector_deg": meta["onshore_sector"],
        "elevated_from_ppb": meta.get("elevated_from_ppb"),
        "anchored_range_in_training": meta["anchored_range"],
        "models": {m: DESCRIPTIONS[m] for m in mt.SERVE_MODELS},
        "cv_mae_ppb": {m: round(v["mae_all"], 2) for m, v in meta["cv_mae"].items()},
        "assumptions": ["smoke = 0 (no live smoke feed)", "2024 year level", "ships = live AIS anchored count"],
    }


@app.get("/health")
def health() -> dict:
    """Is the API up, are the models loaded, has any live data landed?"""
    try:
        load_models()
        models_ok, detail = True, "models loaded"
    except HTTPException as e:
        models_ok, detail = False, e.detail
    snap = live.snapshot(lake_dir)
    return {"status": "ok", "models_loaded": models_ok, "detail": detail, "data": _freshness(snap)}


@app.get("/predict")
def predict() -> dict:
    """Predicted NO2 and the alert for the last finished hour that has both ships and wind."""
    models, meta = load_models()
    snap = live.snapshot(lake_dir)
    if snap["inputs"].empty:
        raise HTTPException(
            503,
            "no finished hour with ships and wind yet: an hour reaches stream/bay_hourly about 77 minutes "
            "after it starts, and the first hour after `make live` is skipped (partial)",
        )
    latest = predict_rows(snap["inputs"].tail(1), models, meta)[0]
    return latest | {"observed": _observed(snap["air"]), "data": _freshness(snap), "model": _model_info(meta)}


@app.get("/history")
def history(hours: int = Query(24, ge=1, le=72)) -> dict:
    """The last `hours` finished hours: ships, both predictions and the observed NO2 at the same monitor."""
    models, meta = load_models()
    snap = live.snapshot(lake_dir)
    inputs = snap["inputs"].tail(hours)
    rows = predict_rows(inputs, models, meta) if not inputs.empty else []
    air = snap["air"]
    if not air.empty:
        obs = air[(air.site_id == live.SITE) & (air.parameter == "NO2") & air["value"].notna()]
        by_hour = {ts.isoformat(): float(v) for ts, v in zip(obs.ts, obs.value, strict=True)}
        for r in rows:
            r["observed_no2_ppb"] = by_hour.get(r["hour_utc"])
    return {"hours": rows}
