"""Bootstrap intervals and robustness inputs on a small synthetic table (no Postgres)."""

import numpy as np
import pandas as pd

from harbor_haze.modeling import intervals as iv
from harbor_haze.modeling import train as mt


def hourly(n_days: int = 42, seed: int = 0) -> pd.DataFrame:
    """Hours shaped like v_hourly_model + smoke, with a built-in ship effect on onshore wind only."""
    rng = np.random.default_rng(seed)
    ts = pd.date_range("2021-09-01", periods=24 * n_days, freq="h", tz="UTC")
    n = len(ts)
    direction = rng.uniform(0, 360, n)
    onshore = (direction >= 150) & (direction < 210)
    ships = rng.integers(0, 80, n).astype(float)
    hour = ts.tz_convert("America/Los_Angeles").hour
    no2 = 10 + 3 * np.cos(2 * np.pi * hour / 24) + 0.2 * ships * onshore + rng.normal(0, 1, n)
    return pd.DataFrame(
        {
            "ts_utc": ts,
            "hour_local": hour,
            "dow_local": ts.tz_convert("America/Los_Angeles").day_of_week,
            "no2_lb_4009": no2,
            "n_cargo_tanker_anchored": ships,
            "low_coverage": False,
            "site_wind_direction": direction,
            "site_wind_speed_knots": rng.uniform(1, 12, n),
            "smoke_density": 0.0,
        }
    )


def featured(df: pd.DataFrame) -> pd.DataFrame:
    return mt.add_features(df, "site_wind_direction", "site_wind_speed_knots")


def test_bootstrap_is_reproducible_and_brackets_the_difference():
    df = mt.usable_rows(featured(hourly(42)), "no2_lb_4009")
    ea, eb = iv.oof_errors(df, "no2_lb_4009")
    idx = iv.week_index(df["ts_utc"])
    first = iv.bootstrap_diff(ea, eb, idx, np.random.default_rng(1), n=200)
    again = iv.bootstrap_diff(ea, eb, idx, np.random.default_rng(1), n=200)
    assert first == again
    lo, hi = first
    assert lo <= eb.mean() - ea.mean() <= hi


def test_resample_keeps_whole_weeks():
    ts = pd.Series(pd.date_range("2021-09-06", periods=24 * 21, freq="h", tz="UTC"))
    idx = iv.week_index(ts)
    sample = iv.resample_weeks(idx, np.random.default_rng(0))
    assert len(sample) == len(ts)  # three full weeks drawn, three full weeks back
    labels = mt.week_groups(ts).to_numpy()[sample]
    assert all((labels == w).sum() % (24 * 7) == 0 for w in np.unique(labels))


def test_built_in_ship_effect_is_found():
    # the synthetic NO2 rises with ships on onshore wind, so B must beat A and the interval must exclude 0
    df = mt.usable_rows(featured(hourly(42)), "no2_lb_4009")
    r = iv.compare(df, "no2_lb_4009", rng=np.random.default_rng(0), n_boot=200)
    assert r["diff"] < 0 and r["hi"] < 0


def test_lag_shifts_within_a_year_and_flags_coverage():
    raw = hourly(1).head(4).copy()
    raw["n_cargo_tanker_anchored"] = [10.0, 20.0, 30.0, 40.0]
    raw["low_coverage"] = [False, True, False, False]
    lagged = iv.lag_ships(raw, 1)
    assert lagged["n_cargo_tanker_anchored"].tolist()[1:] == [10.0, 20.0, 30.0]
    # hour 0 has no earlier hour; hours 1 and 2 touch the low-coverage hour
    assert lagged["low_coverage"].tolist() == [True, True, True, False]
