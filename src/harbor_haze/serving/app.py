"""Streamlit page: ships at anchor, observed and predicted NO2 at Long Beach, and the alert.

    make app        # http://localhost:8501 (reads the API at API_URL, default http://localhost:8000)

The page only calls the API; it never reads the lake or the models itself.
"""

from __future__ import annotations

import os

import pandas as pd
import requests
import streamlit as st

API_URL = os.environ.get("API_URL", "http://localhost:8000")
REFRESH = "60s"

LEVEL_STYLE = {  # AirNow colours for the AQI categories; Elevated sits inside Good
    "Good": ("#00a651", "Good"),
    "Elevated": ("#b5a800", "Elevated (Good, but in the model's top 10 %)"),
    "Moderate": ("#e6b800", "Moderate"),
    "Unhealthy for Sensitive Groups": ("#ff7e00", "Unhealthy for Sensitive Groups"),
    "Unhealthy": ("#ff0000", "Unhealthy"),
    "Very Unhealthy": ("#8f3f97", "Very Unhealthy"),
    "Hazardous": ("#7e0023", "Hazardous"),
}

st.set_page_config(page_title="Harbor Haze: NO2 alert", page_icon="⚓", layout="wide")


def get(path: str):
    """(json, None) or (None, message)."""
    try:
        r = requests.get(f"{API_URL}{path}", timeout=20)
    except requests.RequestException as e:
        return None, f"API not reachable at {API_URL} ({e.__class__.__name__}). Is `make app` running?"
    if r.status_code != 200:
        return None, r.json().get("detail", r.text) if "json" in r.headers.get("content-type", "") else r.text
    return r.json(), None


def local(ts: str | None) -> str:
    if not ts:
        return "none yet"
    return pd.Timestamp(ts).tz_convert("America/Los_Angeles").strftime("%a %H:%M PT")


def observed_metric(col, label: str, obs: dict | None, unit: str) -> None:
    if obs:
        col.metric(label, f"{obs['value']:.1f} {unit}", help=f"AirNow, hour starting {local(obs['hour_utc'])}")
        col.caption(f"hour starting {local(obs['hour_utc'])}")
    else:
        col.metric(label, "no value yet")
        col.caption("AirNow publishes raw values 1-3 hours late")


@st.fragment(run_every=REFRESH)
def page() -> None:
    st.title("Harbor Haze: NO2 early warning, Long Beach")
    st.caption(
        "Predicted hourly NO2 at the Long Beach Signal Hill monitor (06-037-4009) from live wind, time of day "
        f"and ships at anchor in San Pedro Bay. Refreshes every {REFRESH}."
    )

    p, err = get("/predict")
    if err:
        st.warning(err)
        health, _ = get("/health")
        if health:
            d = health["data"]
            st.caption(
                f"Models loaded: {'yes' if health['models_loaded'] else 'no'} · ships up to the hour starting "
                f"{local(d['ships_last_hour_utc'])} · wind report {local(d['wind_last_report_utc'])} · AirNow up to "
                f"{local(d['airnow_last_hour_utc'])}"
            )
        return

    pred, alert, ships, wind = p["predicted_no2_ppb"], p["alert"], p["ships"], p["wind"]
    stale_names = {"ships": "ships (AIS)", "wind": "wind (NWS)", "airnow": "measured air quality (AirNow)"}
    if p["hour_stale"]:
        st.warning(
            f"Out of date: the newest hour with both ships and wind started {p['hour_age_h']:.1f} hours ago "
            f"({p['hour_local']} PT). An hour normally appears about 77 minutes after it starts. "
            "Check that the live stack is running (`make ps`)."
        )
    if p["data"]["stale"]:
        st.warning(
            "No recent data from: " + ", ".join(stale_names[k] for k in p["data"]["stale"]) + ". See the times at "
            "the bottom of the page."
        )
    colour, label = LEVEL_STYLE.get(alert["level"], ("#666", alert["level"]))
    st.markdown(
        f"<div style='background:{colour};color:white;padding:14px 18px;border-radius:8px;font-size:1.3em'>"
        f"<b>Alert: {label}</b> &nbsp;·&nbsp; predicted {pred['A']:.1f} ppb NO2 for the hour starting "
        f"{p['hour_local']} PT</div>",
        unsafe_allow_html=True,
    )
    st.caption(
        f"Alert from model A. EPA AQI category for NO2: {alert['aqi_category']} (Good is up to 53 ppb). "
        f"'Elevated' marks a Good hour at or above {alert['elevated_from']} ppb: the top 10 % of model A's "
        "predictions for fall 2021 and 2024. In those hours the measured NO2 was in its own top 10 % "
        f"(above {p['model']['no2_p90_measured_ppb']} ppb) about three times as often as in other hours. "
        "Model trained on Sep-Nov: in late November it under-predicted by 2-5 ppb, so in December expect "
        "the prediction to run low."
    )
    now = p["observed"]["category_now"]
    if now:
        st.write(
            "**Measured now** (AirNow AQI category at the same monitor): "
            + " · ".join(f"{c['parameter']} {c['name']} (AQI {c['aqi']}, {local(c['hour_utc'])})" for c in now)
        )

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Cargo/tanker ships at anchor", f"{ships['anchored_cargo_tanker']:.0f}")
    c1.caption(f"{ships['vessels']:.0f} vessels in the bay that hour" if ships["vessels"] is not None else "")
    c2.metric("Predicted NO2, model A (no ships)", f"{pred['A']:.1f} ppb")
    c3.metric(
        "Predicted NO2, model B (with ships)",
        f"{pred['B']:.1f} ppb",
        delta=f"{pred['B_minus_A']:+.1f} ppb vs A",
        delta_color="off",
    )
    c3.caption("B - A is not a ship effect: B's ship term picked up the fall season trend in training.")
    if p["floored_at_zero"]:
        st.caption(
            f"Model {' and '.join(p['floored_at_zero'])} predicted below 0 ppb (the linear model goes below 0 in "
            "strong wind), so it is shown as 0."
        )
    observed_metric(c4, "Observed NO2", p["observed"]["no2"], "ppb")
    observed_metric(c5, "Observed PM2.5", p["observed"]["pm25"], "µg/m³")

    direction = "calm" if wind["calm"] else f"from {wind['direction_deg']:.0f}°"
    sector = p["model"]["onshore_sector_deg"]
    st.write(
        f"**Wind** (Long Beach airport, report {local(wind['report_utc'])}): {direction} at "
        f"{wind['speed_ms']:.1f} m/s, "
        + ("**blowing from the anchorage**" if wind["from_anchorage"] else "not from the anchorage")
        + f" ({sector[0]:.0f}-{sector[1]:.0f}°)."
    )
    if ships["outside_training_range"]:
        rng = p["model"]["anchored_range_in_training"]
        st.info(
            f"The live anchored count ({ships['anchored_cargo_tanker']:.0f}) is outside the range the models "
            f"saw in training ({rng['min']:.0f}-{rng['max']:.0f}), so model B is extrapolating. Live AIS also "
            "picks up fewer ships than the historical files."
        )

    hist, herr = get("/history?hours=24")
    if hist and hist["hours"]:
        h = pd.DataFrame(
            {
                # one label per hour (sorts in time order), so the charts show whole hours, not 5-minute ticks
                "hour (PT)": [
                    pd.Timestamp(r["hour_utc"]).tz_convert("America/Los_Angeles").strftime("%m-%d %H:00")
                    for r in hist["hours"]
                ],
                "model A (no ships)": [r["predicted_no2_ppb"]["A"] for r in hist["hours"]],
                "model B (with ships)": [r["predicted_no2_ppb"]["B"] for r in hist["hours"]],
                "observed": [r.get("observed_no2_ppb") for r in hist["hours"]],
                "ships at anchor": [r["ships"]["anchored_cargo_tanker"] for r in hist["hours"]],
            }
        ).set_index("hour (PT)")
        left, right = st.columns([2, 1])
        left.subheader("NO2 at Long Beach, last 24 hours (ppb)")
        left.line_chart(h[["observed", "model A (no ships)", "model B (with ships)"]])
        right.subheader("Ships at anchor")
        right.bar_chart(h[["ships at anchor"]])
    elif herr:
        st.caption(herr)

    others = p["observed"]["no2_other_sites"]
    if others:
        st.write(
            "**NO2 elsewhere:** "
            + " · ".join(f"{o['site_name']} {o['value']:.1f} ppb ({local(o['hour_utc'])})" for o in others)
        )

    mae = p["model"]["cv_mae_ppb"]
    st.info(
        "**What the study found (task B).** In fall 2021 and 2024, adding the anchored-ship count changed the "
        f"cross-validated error of these airport-wind models only from {mae['A']} to {mae['B']} ppb, the gain was "
        "no larger when the wind blew from the anchorage, and the Compton monitor (on the same wind from the "
        "anchorage, but twice as far away) gained as much. Once month was added to the baseline the gain "
        "disappeared at both sites: it was the 2021 queue's seasonal timing, not a ship effect. So model A "
        "drives the alert and model B is shown for comparison. This does not rule out a ship contribution to "
        "NO2; the anchored count is just not a useful hourly predictor at this monitor."
    )

    d = p["data"]
    st.caption(
        f"Data: ships up to the hour starting {local(d['ships_last_hour_utc'])} (each hour lands about 77 "
        f"minutes after it starts) · wind report {local(d['wind_last_report_utc'])} · AirNow up to "
        f"{local(d['airnow_last_hour_utc'])}. Assumptions: " + "; ".join(p["model"]["assumptions"]) + "."
    )


page()
