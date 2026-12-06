"""Bootstrap intervals and robustness inputs on a small synthetic table (no Postgres)."""

import numpy as np
import pandas as pd
from tests.test_modeling import featured, hourly

from harbor_haze.modeling import intervals as iv
from harbor_haze.modeling import train as mt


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
