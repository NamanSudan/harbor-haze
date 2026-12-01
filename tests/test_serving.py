"""Live reader, alert levels and the API on a tiny fake lake and tiny models (no Kafka, no network, no Docker)."""

import json

import mlflow.sklearn
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from test_modeling import hourly

from harbor_haze.modeling import train as mt
from harbor_haze.serving import alerts, api, live

H0 = pd.Timestamp("2026-11-30 18:00", tz="UTC")  # 10:00 PT


# --------------------------------------------------------------------------- alerts
@pytest.mark.parametrize(
    "ppb, threshold, level",
    [
        (12.0, 25.0, "Good"),
        (26.0, 25.0, "Elevated"),
        (53.4, 25.0, "Elevated"),  # rounds to 53: still Good, so Elevated
        (53.6, 25.0, "Moderate"),  # rounds to 54
        (150.0, 25.0, "Unhealthy for Sensitive Groups"),
        (26.0, None, "Good"),
    ],
)
def test_alert_levels(ppb, threshold, level):
    assert alerts.alert_level(ppb, threshold)["level"] == level


# --------------------------------------------------------------------------- fake lake
def write_bronze(lake, topic, payloads, date="2026-11-30"):
    d = lake / "stream" / "bronze" / f"topic={topic}" / f"date={date}"
    d.mkdir(parents=True)
    pd.DataFrame(
        {
            "key": "k",
            "payload": [json.dumps(p) for p in payloads],
            "partition": 0,
            "offset": np.arange(len(payloads)),
            "kafka_ts": H0,
        }
    ).to_parquet(d / "part-0.parquet")


def airnow(site, param, hour, value, aqi=10):
    return dict(site_id=site, site_name="X", parameter=param, ts=hour.strftime("%Y-%m-%dT%H:00Z"), value=value,
                unit="PPB", aqi=aqi, category=1, source="airnow")  # fmt: skip


@pytest.fixture
def lake(tmp_path):
    lake = tmp_path / "lake"
    (lake / "stream" / "bronze" / "_spark_metadata").mkdir(parents=True)  # Spark's folder must be ignored
    write_bronze(
        lake,
        "airnow.observations",
        [
            airnow(live.SITE, "NO2", H0, None),  # first published without a raw value ...
            airnow(live.SITE, "NO2", H0, 14.5),  # ... then revised: this one wins
            airnow(live.SITE, "NO2", H0 + pd.Timedelta(hours=1), None),  # newest hour, no value yet
            airnow(live.SITE, "PM2.5", H0, 9.0),
            airnow("06-037-1302", "NO2", H0, 18.0),
        ],
    )
    nws = [
        dict(station="KLGB", ts=(H0 + pd.Timedelta(minutes=m)).isoformat(), wind_direction_deg=d, wind_speed_kmh=s)
        for m, d, s in [(53, 200.0, 18.0), (113, 0.0, 0.0), (173, 300.0, 10.8), (233, 310.0, 7.2)]
    ] + [dict(station="KLAX", ts=H0.isoformat(), wind_direction_deg=90.0, wind_speed_kmh=50.0)]
    write_bronze(lake, "weather.observations", nws)
    bay = lake / "stream" / "bay_hourly"
    (bay / "_spark_metadata").mkdir(parents=True)
    hours = pd.date_range(H0 - pd.Timedelta(hours=1), periods=5, freq="h")  # first hour is partial
    pd.DataFrame(
        {
            "hour_utc": hours.tz_localize(None),  # Spark writes naive UTC timestamps
            "n_pings": [100, 900, 950, 1000, 980],
            "n_vessels": [10, 120, 118, 121, 119],
            "n_cargo_tanker": [3, 30, 31, 29, 30],
            "n_cargo_tanker_anchored": [1, 12, 14, 400, 13],
        }
    ).to_parquet(bay / "part-0.parquet")
    return lake


@pytest.fixture
def models(tmp_path, monkeypatch):
    """Tiny A and B models trained on synthetic airport-wind hours, saved where the API looks."""
    monkeypatch.setattr(mt, "MODELS_DIR", tmp_path / "models")
    monkeypatch.setattr(mt, "SERVE_META", tmp_path / "models" / "meta.json")
    df = hourly(14)
    df["lgb_wind_direction"], df["lgb_wind_speed_ms"] = df.site_wind_direction, df.site_wind_speed_knots / 1.94
    df = mt.usable_rows(mt.add_features(df, "lgb_wind_direction", "lgb_wind_speed_ms"), "no2_lb_4009")
    results = {m: mt.evaluate(df, "no2_lb_4009", "airport", m, folds=2) for m in ("A", "B")}
    for m, r in results.items():
        mlflow.sklearn.save_model(r.pipe, str(mt.serve_dir(m)))
    mt.SERVE_META.write_text(json.dumps(mt.serving_meta(df, results, mt.ONSHORE_SECTOR)))
    api._models.clear()
    yield
    api._models.clear()


# --------------------------------------------------------------------------- reader
def test_airnow_keeps_the_revised_value(lake):
    air = live.airnow_latest(live.read_bronze("airnow.observations", lake))
    obs = live.latest_observed(air, live.SITE, "NO2")
    assert obs["value"] == 14.5 and obs["hour_utc"] == H0.isoformat()  # the null newer hour is skipped
    assert live.latest_observed(air, live.SITE, "OZONE") is None


def test_wind_is_converted_and_calm_is_kept(lake):
    wind = live.wind_series(live.read_bronze("weather.observations", lake))
    assert len(wind) == 4  # KLAX ignored
    w = live.wind_for_hour(wind, H0)
    assert w["direction_deg"] == 200.0 and w["speed_ms"] == pytest.approx(5.0)
    calm = live.wind_for_hour(wind, H0 + pd.Timedelta(hours=1))  # NWS sends calm as 0 deg, 0 km/h
    assert calm["direction_deg"] is None and calm["speed_ms"] == 0.0
    assert live.wind_for_hour(wind, H0 + pd.Timedelta(hours=9)) is None  # nothing within 90 minutes


def test_model_input_skips_partial_first_hour_and_matches_training_features(lake):
    snap = live.snapshot(lake)
    inputs = snap["inputs"]
    assert len(snap["hours"]) == 4 and inputs.ts_utc.min() == H0
    assert set(mt.FEATURES["B"]) <= set(inputs.columns)
    first = inputs.iloc[0]
    assert (first.hour_local, first.onshore, first.year_2024, first.smoke_density) == (10, 1, 1, 0.0)
    assert inputs.iloc[1].wind_calm and inputs.iloc[1].wind_sin == 0.0


def test_empty_lake_gives_empty_inputs(tmp_path):
    snap = live.snapshot(tmp_path)
    assert snap["inputs"].empty and snap["air"].empty


# --------------------------------------------------------------------------- API
def test_predict_returns_both_models_alert_and_observations(lake, models, monkeypatch):
    monkeypatch.setattr(api, "lake_dir", lake)
    client = TestClient(api.app)
    assert client.get("/health").json()["models_loaded"] is True
    p = client.get("/predict").json()
    assert p["hour_utc"] == (H0 + pd.Timedelta(hours=3)).isoformat()  # last finished hour with wind
    assert set(p["predicted_no2_ppb"]) == {"A", "B", "B_minus_A"}
    assert p["alert"]["level"] in {"Good", "Elevated"}
    assert p["observed"]["no2"]["value"] == 14.5 and p["observed"]["pm25"]["value"] == 9.0
    assert p["observed"]["no2_other_sites"][0]["site_id"] == "06-037-1302"
    hist = client.get("/history?hours=24").json()["hours"]
    assert len(hist) == 4 and hist[0]["observed_no2_ppb"] == 14.5
    assert [h["ships"]["outside_training_range"] for h in hist] == [False, False, True, False]  # 400 ships


def test_predict_explains_what_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(mt, "MODELS_DIR", tmp_path / "none")
    monkeypatch.setattr(mt, "SERVE_META", tmp_path / "none" / "meta.json")
    monkeypatch.setattr(api, "lake_dir", tmp_path)
    api._models.clear()
    client = TestClient(api.app)
    r = client.get("/predict")
    assert r.status_code == 503 and "make train" in r.json()["detail"]
    assert client.get("/health").json()["models_loaded"] is False
