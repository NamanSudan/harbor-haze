"""Alert level for a predicted 1-hour NO2 concentration (ppb).

The official level is the EPA Air Quality Index category for NO2 (the categories AirNow reports). Long Beach
NO2 is almost always inside "Good" (up to 53 ppb), so an extra early-warning tier, "Elevated", marks a
"Good" hour whose prediction is in the top 10 % of model A's own predictions on the training hours (computed by
`make train` and saved next to the models). It cannot be the top 10 % of measured NO2: the model never predicts
that high, because a model without the hour-to-hour noise has a narrower range than the measurements.
"""

from __future__ import annotations

# Upper bound (inclusive, ppb) of each EPA AQI category for 1-hour NO2.
AQI_NO2 = [
    (53, "Good"),
    (100, "Moderate"),
    (360, "Unhealthy for Sensitive Groups"),
    (649, "Unhealthy"),
    (1249, "Very Unhealthy"),
    (float("inf"), "Hazardous"),
]
ELEVATED = "Elevated"
# AirNow's category numbers, the same for every pollutant
AIRNOW_CATEGORY = {1: "Good", 2: "Moderate", 3: "Unhealthy for Sensitive Groups", 4: "Unhealthy",
                   5: "Very Unhealthy", 6: "Hazardous"}  # fmt: skip


def aqi_category(no2_ppb: float) -> str:
    """EPA AQI category of a 1-hour NO2 value. Values are rounded to whole ppb first, as the AQI does."""
    v = round(max(no2_ppb, 0.0))
    return next(name for upper, name in AQI_NO2 if v <= upper)


def alert_level(no2_ppb: float, elevated_from: float | None) -> dict:
    """{'level', 'aqi_category', 'elevated_from'}; level is the AQI category, or Elevated inside Good."""
    category = aqi_category(no2_ppb)
    elevated = category == "Good" and elevated_from is not None and no2_ppb >= elevated_from
    return {"level": ELEVATED if elevated else category, "aqi_category": category, "elevated_from": elevated_from}
