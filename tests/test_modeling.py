"""Model features, filtering and cross-validation on small synthetic tables (no Postgres, no MLflow)."""

import numpy as np
import pandas as pd
import pytest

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
            "no2_compton_1302": 15 + rng.normal(0, 1, n),
            "n_cargo_tanker_anchored": ships,
            "low_coverage": False,
            "site_wind_direction": direction,
            "site_wind_speed_knots": rng.uniform(1, 12, n),
            "smoke_density": 0.0,
        }
    )


def featured(df):
    return mt.add_features(df, "site_wind_direction", "site_wind_speed_knots")


def test_onshore_sector_bounds():
    d = pd.Series([149.9, 150.0, 200.0, 209.9, 210.0, 45.0, 510.0, np.nan])
    assert mt.is_onshore(d).tolist() == [0, 1, 1, 1, 0, 0, 1, 0]


def test_calm_hours_kept_without_direction():
    df = hourly(1).head(3).copy()
    df.loc[0, ["site_wind_direction", "site_wind_speed_knots"]] = [np.nan, 0.0]  # calm
    df.loc[1, ["site_wind_direction", "site_wind_speed_knots"]] = [np.nan, 5.0]  # direction missing
    f = featured(df)
    assert f.loc[0, ["wind_sin", "wind_cos", "onshore"]].tolist() == [0.0, 0.0, 0]
    kept = mt.usable_rows(f, "no2_lb_4009")
    assert len(kept) == 2 and kept["wind_calm"].iloc[0]


def test_usable_rows_drop_outages_missing_ships_and_smoke():
    df = hourly(1).head(5).copy()
    df.loc[0, "low_coverage"] = True
    df.loc[1, "n_cargo_tanker_anchored"] = np.nan
    df.loc[2, "smoke_density"] = np.nan
    df.loc[3, "no2_lb_4009"] = np.nan
    assert len(mt.usable_rows(featured(df), "no2_lb_4009")) == 1


def test_interaction_and_year():
    df = hourly(1).head(2).copy()
    df["site_wind_direction"] = [180.0, 30.0]
    df["n_cargo_tanker_anchored"] = [40.0, 40.0]
    df.loc[1, "ts_utc"] = pd.Timestamp("2024-10-01", tz="UTC")
    f = featured(df)
    assert f["anchored_x_onshore"].tolist() == [40.0, 0.0]
    assert f["year_2024"].tolist() == [0, 1]


def test_week_groups_keep_a_week_together():
    ts = pd.Series(pd.to_datetime(["2021-09-06 00:00", "2021-09-12 23:00", "2021-09-13 00:00"], utc=True))
    g = mt.week_groups(ts)
    assert g[0] == g[1] != g[2]


def test_cross_validation_never_splits_a_week():
    df = mt.usable_rows(featured(hourly(21)), "no2_lb_4009")
    groups = mt.week_groups(df["ts_utc"])
    from sklearn.model_selection import GroupKFold

    for _, test_idx in GroupKFold(n_splits=3).split(df, groups=groups):
        test_weeks = set(groups.iloc[test_idx])
        assert all(groups[groups.isin(test_weeks)].index.isin(test_idx))


def test_ship_terms_help_only_where_there_is_a_ship_effect():
    df = mt.usable_rows(featured(hourly()), "no2_lb_4009")
    a, b = (mt.evaluate(df, "no2_lb_4009", "site", m) for m in ("A", "B"))
    assert b.metrics["mae_onshore"] < a.metrics["mae_onshore"] - 1
    assert b.coefs["anchored_x_onshore"] == pytest.approx(0.2, abs=0.03)
    control = mt.evaluate(df, "no2_compton_1302", "site", "B")
    assert abs(control.coefs["anchored_x_onshore"]) < 0.03


def test_results_table_has_one_row_per_target_and_wind():
    df = mt.usable_rows(featured(hourly(14)), "no2_lb_4009")
    rs = [mt.evaluate(df, "no2_lb_4009", "site", m, folds=2) for m in ("A", "B")]
    table = mt.results_table(rs)
    assert table.count("| no2_lb_4009 | site |") == 1


def test_season_terms_absorb_a_month_trend_that_ships_only_proxy():
    """Ships rise month by month with NO2 but have no effect of their own: the month baseline takes it."""
    df = hourly(91)
    month = df["ts_utc"].dt.tz_convert("America/Los_Angeles").dt.month
    rng = np.random.default_rng(1)
    df["n_cargo_tanker_anchored"] = 20 * (month - 9) + rng.integers(0, 5, len(df))
    df["no2_lb_4009"] = 10 + 3 * (month - 9) + rng.normal(0, 1, len(df))
    df.loc[month == 8, "smoke_density"] = np.nan  # as in the warehouse: 31 Aug local has no smoke row
    f = mt.usable_rows(featured(df), "no2_lb_4009")
    assert set(f["month_local"]) == {9, 10, 11} and f["year_month_local"].iloc[0] == "2021-09"
    a, b = (mt.evaluate(f, "no2_lb_4009", "site", m) for m in ("A", "B"))
    assert b.metrics["mae_all"] < a.metrics["mae_all"] - 0.3  # without season terms ships look useful
    a_m, b_m = (mt.evaluate(f, "no2_lb_4009", "site", m, season="month") for m in ("A", "B"))
    assert abs(b_m.metrics["mae_all"] - a_m.metrics["mae_all"]) < 0.05  # with them the gain is gone
    assert "month_local" in mt.features("B", "month") and "month_local" not in mt.FEATURES["B"]


def test_both_airport_models_get_their_own_serving_folder():
    assert mt.SERVE_MODELS == ("A", "B") and mt.SERVE_WIND == "airport"
    assert mt.serve_dir("A") != mt.serve_dir("B") and mt.serve_dir("A").name == "no2_lb_4009_A"
