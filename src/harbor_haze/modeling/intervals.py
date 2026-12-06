"""Uncertainty and robustness of the ship effect: the tables behind the report's intervals.

    make intervals        # needs `make warehouse-load`; writes data/model_intervals.md

`make train` scores models A and B once. This module asks how sure that answer is, without changing the models:

1. Week-block bootstrap of B - A. The out-of-fold errors of A and B (the same CV as `make train`) are resampled
   by whole ISO weeks, 1,000 times, and the 2.5th and 97.5th percentiles of the mean difference give a 95 %
   interval. Whole weeks keep the correlation between neighbouring hours inside a resample.
2. The ships x onshore coefficient of model B, refitted on 400 week resamples: the direct test of the hypothesis,
   and what it implies for the onshore NO2 gap between the 2021 queue and 2024.
3. Robustness: the same comparison with ship counts lagged 1-6 h, a wider onshore sector, the stationary instead
   of the anchored count, PM2.5 as the target, daily means, and gradient boosting instead of linear regression.

Random numbers come from fixed seeds, so every run writes the same tables.
"""

from __future__ import annotations

import argparse
import warnings

import numpy as np
import pandas as pd
import pyarrow.dataset as pds
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import GroupKFold

from harbor_haze.common import DATA_DIR, LAKE, setup_logging
from harbor_haze.modeling import train as mt

SEED_MAIN = 9  # bootstrap of the main table (one generator, drawn in table order)
SEED_INTERACTION = 226
N_BOOT = 1000
N_REFIT = 400
SEASONS = ("none", "month", "year_month")
WIDE_SECTOR = (135.0, 250.0)
PM25 = "pm25_lb"  # Long Beach PM2.5: monitor 4004 in 2021, 4009 in 2024 (same location)
OUT = DATA_DIR / "model_intervals.md"


# --------------------------------------------------------------------------- bootstrap
def week_index(ts_utc: pd.Series) -> dict[str, np.ndarray]:
    """Row positions of each ISO week, in week order."""
    wk = mt.week_groups(ts_utc).to_numpy()
    return {w: np.where(wk == w)[0] for w in np.unique(wk)}


def resample_weeks(idx: dict[str, np.ndarray], rng: np.random.Generator) -> np.ndarray:
    """Row positions of one bootstrap sample: as many weeks as there are, drawn with replacement."""
    weeks = np.array(list(idx))
    return np.concatenate([idx[w] for w in rng.choice(weeks, len(weeks))])


def bootstrap_diff(
    err_a: np.ndarray, err_b: np.ndarray, idx: dict[str, np.ndarray], rng: np.random.Generator, n: int = N_BOOT
) -> tuple[float, float]:
    """95 % interval of mean(err_b) - mean(err_a), resampling whole weeks."""
    diffs = []
    for _ in range(n):
        s = resample_weeks(idx, rng)
        diffs.append(err_b[s].mean() - err_a[s].mean())
    lo, hi = np.percentile(diffs, [2.5, 97.5])
    return float(lo), float(hi)


def oof_errors(df: pd.DataFrame, target: str, season: str = "none", folds: int = 5) -> tuple[np.ndarray, np.ndarray]:
    """Absolute out-of-fold errors of A and B, with the same week-blocked CV as `make train`."""
    y = df[target].to_numpy()
    err = {m: np.abs(y - mt.cross_val_predict_by_week(df, target, m, folds, season)) for m in ("A", "B")}
    return err["A"], err["B"]


def compare(df: pd.DataFrame, target: str, season: str = "none", rng: np.random.Generator | None = None,
            folds: int = 5, n_boot: int = N_BOOT) -> dict:  # fmt: skip
    """B - A overall, onshore and offshore; with an interval when a generator is given."""
    ea, eb = oof_errors(df, target, season, folds)
    on = df["onshore"].to_numpy().astype(bool)
    out = {
        "n": len(df),
        "mae_a": ea.mean(),
        "mae_b": eb.mean(),
        "diff": eb.mean() - ea.mean(),
        "diff_on": eb[on].mean() - ea[on].mean() if on.any() else np.nan,
        "diff_off": eb[~on].mean() - ea[~on].mean() if (~on).any() else np.nan,
        "lo": np.nan,
        "hi": np.nan,
    }
    if rng is not None:
        out["lo"], out["hi"] = bootstrap_diff(ea, eb, week_index(df["ts_utc"]), rng, n_boot)
    return out


def interaction_ci(df: pd.DataFrame, target: str, season: str, rng: np.random.Generator,
                   n: int = N_REFIT) -> tuple[float, float, float]:  # fmt: skip
    """Model B's ships x onshore coefficient and its 95 % interval from refits on week resamples."""
    feats = mt.features("B", season)

    def coef(d: pd.DataFrame) -> float:
        return mt.coefficients(mt.make_pipeline("B", season).fit(d[feats], d[target]))["anchored_x_onshore"]

    idx = week_index(df["ts_utc"])
    boots = [coef(df.iloc[resample_weeks(idx, rng)]) for _ in range(n)]
    lo, hi = np.percentile(boots, [2.5, 97.5])
    return coef(df), float(lo), float(hi)


# --------------------------------------------------------------------------- robustness inputs
def lag_ships(raw: pd.DataFrame, hours: int) -> pd.DataFrame:
    """Ship count of `hours` earlier, within each year; the hour is unusable if either hour lacked AIS coverage."""
    r = raw.sort_values("ts_utc").reset_index(drop=True)
    year = pd.to_datetime(r["ts_utc"], utc=True).dt.year
    lagged = r.groupby(year)[["n_cargo_tanker_anchored", "low_coverage"]].shift(hours)
    out = r.copy()
    out["n_cargo_tanker_anchored"] = lagged["n_cargo_tanker_anchored"]
    out["low_coverage"] = (
        lagged["low_coverage"].astype("boolean").fillna(True) | r["low_coverage"].astype("boolean").fillna(True)
    ).astype(bool)
    return out


def with_stationary(raw: pd.DataFrame, lake=LAKE) -> pd.DataFrame:
    """The anchored count replaced by the stationary (anchored, moored or slow) cargo and tanker count."""
    bay = pds.dataset(lake / "features" / "bay_hourly", format="parquet").to_table().to_pandas()
    bay["ts_utc"] = pd.to_datetime(bay["hour_utc"], utc=True)
    r = raw.copy()
    r["ts_utc"] = pd.to_datetime(r["ts_utc"], utc=True)
    r = r.merge(bay[["ts_utc", "n_cargo_tanker_stationary"]], on="ts_utc", how="left")
    r["n_cargo_tanker_anchored"] = r["n_cargo_tanker_stationary"].where(r["low_coverage"].eq(False))
    return r


def daily_compare(df: pd.DataFrame, target: str, season: str = "none", min_hours: int = 18) -> dict:
    """A and B on daily means (days with at least `min_hours` usable hours), weekday (and month) as dummies."""
    d = df.copy()
    d["date"] = pd.to_datetime(d["ts_local"]).dt.date
    agg = (
        d.groupby("date")
        .agg(
            y=(target, "mean"),
            ships=("n_cargo_tanker_anchored", "mean"),
            on=("onshore", "mean"),
            ws=("wind_speed", "mean"),
            s=("wind_sin", "mean"),
            c=("wind_cos", "mean"),
            smoke=("smoke_density", "first"),
            yr=("year_2024", "first"),
            dow=("dow_local", "first"),
            month=("month_local", "first"),
            ts=("ts_utc", "first"),
            n=(target, "size"),
        )  # fmt: skip
        .reset_index()
    )
    agg = agg[agg["n"] >= min_hours].reset_index(drop=True)
    agg["sx"] = agg["ships"] * agg["on"]
    dummies = pd.get_dummies(agg[["dow"] + (["month"] if season == "month" else [])].astype(str), drop_first=True)
    xa = pd.concat([dummies.astype(float), agg[["ws", "s", "c", "on", "smoke", "yr"]]], axis=1)
    xb = pd.concat([xa, agg[["ships", "sx"]]], axis=1)
    groups = mt.week_groups(agg["ts"])
    pa, pb = np.zeros(len(agg)), np.zeros(len(agg))
    for tr, te in GroupKFold(5).split(xa, agg["y"], groups):
        pa[te] = LinearRegression().fit(xa.iloc[tr], agg["y"].iloc[tr]).predict(xa.iloc[te])
        pb[te] = LinearRegression().fit(xb.iloc[tr], agg["y"].iloc[tr]).predict(xb.iloc[te])
    ea, eb = np.abs(agg["y"] - pa).mean(), np.abs(agg["y"] - pb).mean()
    return {"n": len(agg), "mae_a": ea, "mae_b": eb, "diff": eb - ea}


def boosting_compare(df: pd.DataFrame, target: str, season: str = "none") -> dict:
    """Gradient boosting with and without the anchored count (trees find interactions themselves)."""
    cols = ["hour_local", "dow_local", "wind_speed", "wind_sin", "wind_cos", "onshore", "smoke_density", "year_2024"]
    cols += ["month_local"] if season == "month" else []
    y, groups = df[target].to_numpy(), mt.week_groups(df["ts_utc"])
    err = {}
    for model, use in (("A", cols), ("B", cols + ["n_cargo_tanker_anchored"])):
        p = np.zeros(len(df))
        for tr, te in GroupKFold(5).split(df, y, groups):
            g = HistGradientBoostingRegressor(
                max_iter=300, learning_rate=0.05, max_leaf_nodes=15, min_samples_leaf=40, random_state=0
            )
            p[te] = g.fit(df[use].iloc[tr], y[tr]).predict(df[use].iloc[te])
        err[model] = np.abs(y - p)
    return {"n": len(df), "mae_a": err["A"].mean(), "mae_b": err["B"].mean(), "diff": err["B"].mean() - err["A"].mean()}


# --------------------------------------------------------------------------- tables
def main_table(raw: pd.DataFrame) -> list[str]:
    rng = np.random.default_rng(SEED_MAIN)
    lines = [
        "| Target | Wind | Baseline | n | MAE A | MAE B | B - A | 95 % interval |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for wind in mt.WIND_SOURCES:
        featured = mt.add_features(raw, *mt.WIND_SOURCES[wind])
        for target in mt.TARGETS:
            df = mt.usable_rows(featured, target)
            for season in SEASONS:
                r = compare(df, target, season, rng)
                lines.append(
                    f"| {target} | {wind} | {season} | {r['n']:,} | {r['mae_a']:.3f} | {r['mae_b']:.3f} "
                    f"| {r['diff']:+.3f} | [{r['lo']:+.3f}, {r['hi']:+.3f}] |"
                )
    return lines


def interaction_table(raw: pd.DataFrame) -> list[str]:
    rng = np.random.default_rng(SEED_INTERACTION)
    lines = [
        "| Target | Wind | Baseline | ships x onshore coef | 95 % interval | x ship gap 2021-2024 (ppb) |",
        "|---|---|---|---|---|---|",
    ]
    for wind in mt.WIND_SOURCES:
        featured = mt.add_features(raw, *mt.WIND_SOURCES[wind])
        for target in mt.TARGETS:
            df = mt.usable_rows(featured, target)
            year = pd.to_datetime(df["ts_utc"], utc=True).dt.year
            ships = df["n_cargo_tanker_anchored"]
            gap = ships[year == 2021].mean() - ships[year == 2024].mean()
            for season in ("none", "month"):
                c, lo, hi = interaction_ci(df, target, season, rng)
                lines.append(
                    f"| {target} | {wind} | {season} | {c:+.4f} | [{lo:+.4f}, {hi:+.4f}] "
                    f"| {c * gap:+.2f} [{lo * gap:+.2f}, {hi * gap:+.2f}] ({gap:.1f} ships) |"
                )
    return lines


def robustness_table(raw: pd.DataFrame) -> list[str]:
    lines = [
        "| Case | Target | B - A, no season | B - A, + month |",
        "|---|---|---|---|",
    ]

    def row(label: str, target: str, fn) -> None:
        lines.append(f"| {label} | {target} | {fn('none')['diff']:+.3f} | {fn('month')['diff']:+.3f} |")

    site = mt.WIND_SOURCES["site"]
    for hours in range(1, 7):
        f = mt.add_features(lag_ships(raw, hours), *site)
        for t in mt.TARGETS:
            d = mt.usable_rows(f, t)
            row(f"ships lagged {hours} h", t, lambda s, d=d, t=t: compare(d, t, s))
    base = mt.add_features(raw, *site)
    for t in mt.TARGETS:
        d = mt.usable_rows(base, t)
        row("daily means", t, lambda s, d=d, t=t: daily_compare(d, t, s))
    f = mt.add_features(raw, *site, sector=WIDE_SECTOR)
    for t in mt.TARGETS:
        d = mt.usable_rows(f, t)
        row(f"onshore sector {WIDE_SECTOR[0]:g}-{WIDE_SECTOR[1]:g}", t, lambda s, d=d, t=t: compare(d, t, s))
    f = mt.add_features(with_stationary(raw), *site)
    for t in mt.TARGETS:
        d = mt.usable_rows(f, t)
        row("stationary instead of anchored", t, lambda s, d=d, t=t: compare(d, t, s))
    for t in mt.TARGETS:
        d = mt.usable_rows(base, t)
        row("gradient boosting (A vs A + ships)", t, lambda s, d=d, t=t: boosting_compare(d, t, s))
    d = mt.usable_rows(base, PM25)
    row("PM2.5 target (ug/m3)", PM25, lambda s: compare(d, PM25, s))
    return lines


def with_pm25(raw: pd.DataFrame) -> pd.DataFrame:
    out = raw.copy()
    year = pd.to_datetime(out["ts_utc"], utc=True).dt.year
    out[PM25] = out["pm25_lb_4009"].where(year == 2024, out["pm25_lb_4004"])
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dsn", default=None, help="default: WAREHOUSE_DSN or WAREHOUSE_* env vars")
    args = ap.parse_args()
    setup_logging()
    warnings.filterwarnings("ignore", category=FutureWarning)
    from harbor_haze.warehouse.build import default_dsn

    raw = with_pm25(mt.load_hourly(args.dsn or default_dsn()).sort_values("ts_utc").reset_index(drop=True))
    sections = [
        ("B - A with 95 % week-block bootstrap intervals",
         f"Out-of-fold errors of `make train`'s CV, {N_BOOT} resamples of whole ISO weeks, seed {SEED_MAIN}.",
         main_table(raw)),
        ("Ships x onshore coefficient of model B",
         f"{N_REFIT} refits on week resamples, seed {SEED_INTERACTION}; last column: coefficient x the mean "
         "difference in anchored ships between 2021 and 2024.",
         interaction_table(raw)),
        ("Robustness (B - A, wind at the monitor)",
         "Point estimates of the same week-blocked CV; daily means use days with at least 18 usable hours.",
         robustness_table(raw)),
    ]  # fmt: skip
    text = "\n\n".join(f"## {title}\n\n{note}\n\n" + "\n".join(lines) for title, note, lines in sections)
    OUT.write_text(text + "\n")
    print(text + f"\n\nwritten to {OUT}")


if __name__ == "__main__":
    main()
