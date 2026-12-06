"""Does the anchored-ship count improve hourly NO2 prediction when the wind blows from the anchorage?

Model A: weather + time + smoke. Model B: A + anchored cargo/tanker ships + ships x onshore wind.
Both are linear regressions, cross-validated in blocks of one ISO week so no week is split between
training and testing. Every (target, wind source, model) is one MLflow run.

    make train                      # every target and wind source; results in data/model_results.md
    make train-season               # the same with month / year-month in the baseline (robustness check)
    python -m harbor_haze.modeling.train --targets no2_lb_4009 --winds site

Onshore sector: 80 % of anchored cargo/tanker ship-hours (10th to 90th percentile, weighted by hours)
lie 153-207 degrees from monitor 06-037-4009, measured from features/vessel_hourly. Wind direction is
where the wind blows FROM, so wind from 150-210 degrees carries air from the anchorage to the monitor.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from harbor_haze.common import DATA_DIR, setup_logging

ONSHORE_SECTOR = (150.0, 210.0)  # degrees the wind blows from; lower bound inclusive, upper exclusive

TARGETS = ["no2_lb_4009", "no2_compton_1302"]  # main outcome, then the control site far from the ships
SECONDARY_TARGETS = ["pm25_lb_4009", "pm25_lb_4004"]  # same Long Beach spot: 4004 in 2021, 4009 in 2024

# Wind measured at the Long Beach NO2 monitor (knots, more hours) or at Long Beach airport (m/s; the
# only wind the live stack has, from NWS KLGB in km/h: divide by 3.6 before predicting).
WIND_SOURCES = {
    "site": ("site_wind_direction", "site_wind_speed_knots"),
    "airport": ("lgb_wind_direction", "lgb_wind_speed_ms"),
}

CATEGORICAL = ["hour_local", "dow_local"]
BASE_NUMERIC = ["wind_speed", "wind_sin", "wind_cos", "onshore", "smoke_density", "year_2024"]
SHIP_NUMERIC = ["n_cargo_tanker_anchored", "anchored_x_onshore"]
FEATURES = {
    "A": CATEGORICAL + BASE_NUMERIC,
    "B": CATEGORICAL + BASE_NUMERIC + SHIP_NUMERIC,
}

# Seasonal check: does the ship gain survive a baseline that knows the time of year?
#   none        the main analysis (and the model the API serves)
#   month       one level per calendar month (Sep, Oct, Nov), shared by both years
#   year_month  one level per month of each year: absorbs the 2021 queue's month-to-month trend, so only
#               ship changes within a month are left to explain NO2 (the strictest test)
SEASONS = {"none": [], "month": ["month_local"], "year_month": ["year_month_local"]}


def categorical(season: str = "none") -> list[str]:
    return CATEGORICAL + SEASONS[season]


def features(model: str, season: str = "none") -> list[str]:
    return SEASONS[season] + FEATURES[model]


# v_hourly_model has no smoke column: HMS smoke is one value per local day.
QUERY = """
SELECT m.*, sm.smoke_density
FROM v_hourly_model m
LEFT JOIN dim_smoke sm ON sm.date_local = m.ts_local::date
ORDER BY m.ts_utc
"""

EXPERIMENT = "harbor-haze-no2"
# The API serves both airport-wind models side by side: A (no ships) drives the alert, B (with ships) is shown
# next to it so the demo shows the finding. Only the main analysis (no season terms, default sector) is saved.
SERVE_TARGET, SERVE_WIND, SERVE_MODELS = "no2_lb_4009", "airport", ("A", "B")
MODELS_DIR = DATA_DIR / "models"


def serve_dir(model: str):
    """data/models/no2_lb_4009_A and _B: fixed paths the API container loads (data/ is mounted at /app/data)."""
    return MODELS_DIR / f"{SERVE_TARGET}_{model}"


SERVE_META = MODELS_DIR / f"{SERVE_TARGET}_meta.json"


def serving_meta(df: pd.DataFrame, results: dict[str, Result], sector: tuple[float, float]) -> dict:
    """What the API needs besides the models: the alert threshold and the range the models were trained on."""
    y, ships = df[SERVE_TARGET], df["n_cargo_tanker_anchored"]
    ts = pd.to_datetime(df["ts_utc"], utc=True)
    pred_a = results["A"].pipe.predict(df[FEATURES["A"]])
    return {
        "target": SERVE_TARGET,
        "wind_source": SERVE_WIND,
        "onshore_sector": list(sector),
        # The alert's "Elevated" tier: the top 10 % of model A's predictions on the training hours. Model A never
        # predicts as high as the measured 90th percentile, so a threshold there could never fire.
        "elevated_from_ppb": round(float(np.quantile(pred_a, 0.9)), 1),
        "no2_p90_measured_ppb": round(float(y.quantile(0.9)), 1),
        "no2_median_ppb": round(float(y.median()), 1),
        "anchored_range": {
            k: float(ships.quantile(q)) for k, q in [("min", 0), ("p10", 0.1), ("p90", 0.9), ("max", 1)]
        },
        "cv_mae": {m: r.metrics for m, r in results.items()},
        "n_rows": int(len(df)),
        "trained_on": [ts.min().isoformat(), ts.max().isoformat()],
    }


# --------------------------------------------------------------------------- features
def is_onshore(direction: pd.Series, sector: tuple[float, float] = ONSHORE_SECTOR) -> pd.Series:
    """1 when the wind blows from inside the sector, 0 otherwise (calm or missing direction included)."""
    d = direction % 360
    return ((d >= sector[0]) & (d < sector[1])).fillna(False).astype(int)


def add_features(
    df: pd.DataFrame, dir_col: str, speed_col: str, sector: tuple[float, float] = ONSHORE_SECTOR
) -> pd.DataFrame:
    """Model columns from one wind source. Shared with the API so training and serving match.

    Needs ts_utc, hour_local, dow_local, smoke_density, n_cargo_tanker_anchored and the two wind columns.
    Calm hours (speed 0, direction null) are kept with no direction: sin = cos = 0 and not onshore.
    """
    out = df.copy()
    speed = out[speed_col].astype(float)
    direction = out[dir_col].astype(float)
    calm = speed.eq(0) & direction.isna()
    rad = np.deg2rad(direction % 360)
    out["wind_speed"] = speed
    out["wind_dir"] = direction % 360
    out["wind_calm"] = calm
    out["wind_sin"] = np.where(calm, 0.0, np.sin(rad))
    out["wind_cos"] = np.where(calm, 0.0, np.cos(rad))
    out["onshore"] = is_onshore(direction, sector)
    ts = pd.to_datetime(out["ts_utc"], utc=True)
    out["year_2024"] = (ts.dt.year >= 2024).astype(int)
    local = ts.dt.tz_convert("America/Los_Angeles")
    out["month_local"] = local.dt.month
    out["year_month_local"] = local.dt.strftime("%Y-%m")
    out["n_cargo_tanker_anchored"] = out["n_cargo_tanker_anchored"].astype(float)
    out["anchored_x_onshore"] = out["n_cargo_tanker_anchored"] * out["onshore"]
    return out


def usable_rows(df: pd.DataFrame, target: str) -> pd.DataFrame:
    """Rows a model can use: target known, AIS coverage good, ships, wind and smoke known.

    Ship counts are NULL (not 0) in AIS outage hours. A missing wind direction is only allowed when calm.
    smoke_density is NULL for the 7 hours each year that are still 31 August in local time.
    """
    keep = (
        df[target].notna()
        & df["low_coverage"].eq(False)
        & df["n_cargo_tanker_anchored"].notna()
        & df["wind_speed"].notna()
        & (df["wind_dir"].notna() | df["wind_calm"])
        & df["smoke_density"].notna()
    )
    return df.loc[keep].reset_index(drop=True)


def week_groups(ts_utc: pd.Series) -> pd.Series:
    """ISO year-week label per row, the blocks for cross-validation."""
    iso = pd.to_datetime(ts_utc, utc=True).dt.isocalendar()
    return iso["year"].astype(str) + "-W" + iso["week"].astype(str).str.zfill(2)


# --------------------------------------------------------------------------- model
def make_pipeline(model: str, season: str = "none") -> Pipeline:
    cats = categorical(season)
    numeric = [c for c in features(model, season) if c not in cats]
    pre = ColumnTransformer(
        [
            ("time", OneHotEncoder(handle_unknown="ignore", drop="first"), cats),
            ("num", "passthrough", numeric),
        ],
        verbose_feature_names_out=False,
    )
    return Pipeline([("features", pre), ("ols", LinearRegression())])


def cross_val_predict_by_week(
    df: pd.DataFrame, target: str, model: str, folds: int = 5, season: str = "none"
) -> np.ndarray:
    """Out-of-fold predictions, each week held out as a whole."""
    X, y, groups = df[features(model, season)], df[target].to_numpy(), week_groups(df["ts_utc"])
    n_splits = min(folds, groups.nunique())
    pred = np.full(len(df), np.nan)
    for train_idx, test_idx in GroupKFold(n_splits=n_splits).split(X, y, groups):
        pipe = make_pipeline(model, season).fit(X.iloc[train_idx], y[train_idx])
        pred[test_idx] = pipe.predict(X.iloc[test_idx])
    return pred


def mae_by_sector(y: np.ndarray, pred: np.ndarray, onshore: np.ndarray) -> dict[str, float]:
    def mae(mask):
        return float(np.mean(np.abs(y[mask] - pred[mask]))) if mask.any() else float("nan")

    on = onshore.astype(bool)
    return {"mae_all": mae(np.ones_like(on)), "mae_onshore": mae(on), "mae_offshore": mae(~on)}


def coefficients(pipe: Pipeline) -> dict[str, float]:
    names = pipe.named_steps["features"].get_feature_names_out()
    return dict(zip(names, pipe.named_steps["ols"].coef_.tolist(), strict=True))


@dataclass
class Result:
    target: str
    wind: str
    model: str
    n: int
    n_onshore: int
    metrics: dict[str, float]
    coefs: dict[str, float]
    pipe: Pipeline
    season: str = "none"


def evaluate(df: pd.DataFrame, target: str, wind: str, model: str, folds: int = 5, season: str = "none") -> Result:
    """Cross-validated MAE by sector, then a final fit on every usable row."""
    pred = cross_val_predict_by_week(df, target, model, folds, season)
    y = df[target].to_numpy()
    metrics = mae_by_sector(y, pred, df["onshore"].to_numpy())
    pipe = make_pipeline(model, season).fit(df[features(model, season)], y)
    coefs = coefficients(pipe)
    return Result(target, wind, model, len(df), int(df["onshore"].sum()), metrics, coefs, pipe, season)


# --------------------------------------------------------------------------- IO
def load_hourly(dsn: str) -> pd.DataFrame:
    import psycopg

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(QUERY)
        cols = [c.name for c in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    num = [c for c in df.columns if c not in ("ts_utc", "ts_local", "low_coverage", "lgb_wind_calm")]
    df[num] = df[num].apply(pd.to_numeric, errors="coerce")
    return df


def setup_mlflow():
    """Runs in data/mlflow.db, artifacts in data/mlartifacts (both gitignored with data/)."""
    import mlflow

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", f"sqlite:///{DATA_DIR / 'mlflow.db'}"))
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT, artifact_location=(DATA_DIR / "mlartifacts").resolve().as_uri())
    mlflow.set_experiment(EXPERIMENT)
    return mlflow


def log_run(mlflow, r: Result, X_example: pd.DataFrame, sector: tuple[float, float], folds: int) -> None:
    from mlflow.models import infer_signature

    suffix = "" if r.season == "none" else f"-season_{r.season}"
    with mlflow.start_run(run_name=f"{r.target}-{r.wind}-{r.model}{suffix}"):
        mlflow.set_tags({"target": r.target, "wind": r.wind, "model": r.model, "season": r.season})
        mlflow.log_params(
            {
                "target": r.target,
                "model": r.model,
                "wind_source": r.wind,
                "wind_columns": ",".join(WIND_SOURCES[r.wind]),
                "onshore_sector": f"{sector[0]:g}-{sector[1]:g}",
                "cv": f"GroupKFold by ISO week, {folds} folds",
                "estimator": "LinearRegression",
                "season_terms": r.season,
                "features": ",".join(features(r.model, r.season)),
                "n_rows": r.n,
                "n_onshore": r.n_onshore,
            }
        )
        mlflow.log_metrics(r.metrics)
        for name in SHIP_NUMERIC + ["onshore", "year_2024", "smoke_density"]:
            if name in r.coefs:
                mlflow.log_metric(f"coef_{name}", r.coefs[name])
        signature = infer_signature(X_example, r.pipe.predict(X_example))
        mlflow.sklearn.log_model(r.pipe, name="model", signature=signature, input_example=X_example.head(5))


def save_served_model(r: Result, X_example: pd.DataFrame) -> Path:
    """A fixed path the API container can load (data/ is mounted at /app/data)."""
    import mlflow.sklearn
    from mlflow.models import infer_signature

    path = serve_dir(r.model)
    if path.exists():
        shutil.rmtree(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    mlflow.sklearn.save_model(r.pipe, str(path), signature=infer_signature(X_example, r.pipe.predict(X_example)))
    return path


def results_table(results: list[Result]) -> str:
    """One row per (target, wind): MAE of A and B, and B - A overall, onshore and offshore."""
    by = {(r.target, r.wind, r.model): r for r in results}
    lines = [
        "| Target | Wind | n (onshore) | MAE A | MAE B | B - A | B - A onshore | B - A offshore "
        "| ships coef | ships x onshore coef |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for (target, wind, model), b in by.items():
        if model != "B" or (target, wind, "A") not in by:
            continue
        a = by[(target, wind, "A")]
        d = {k: b.metrics[k] - a.metrics[k] for k in a.metrics}
        lines.append(
            f"| {target} | {wind} | {b.n:,} ({b.n_onshore:,}) | {a.metrics['mae_all']:.3f} "
            f"| {b.metrics['mae_all']:.3f} | {d['mae_all']:+.3f} | {d['mae_onshore']:+.3f} "
            f"| {d['mae_offshore']:+.3f} | {b.coefs.get('n_cargo_tanker_anchored', float('nan')):+.4f} "
            f"| {b.coefs.get('anchored_x_onshore', float('nan')):+.4f} |"
        )
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--targets", nargs="+", default=TARGETS, choices=TARGETS + SECONDARY_TARGETS)
    ap.add_argument("--winds", nargs="+", default=list(WIND_SOURCES), choices=list(WIND_SOURCES))
    ap.add_argument("--sector", nargs=2, type=float, default=ONSHORE_SECTOR, metavar=("FROM", "TO"))
    ap.add_argument("--folds", type=int, default=5)
    ap.add_argument(
        "--season",
        default="none",
        choices=list(SEASONS),
        help="extra baseline terms for the time of year (a robustness check; the API model uses none)",
    )
    ap.add_argument("--dsn", default=None, help="default: WAREHOUSE_DSN or WAREHOUSE_* env vars")
    ap.add_argument("--no-mlflow", action="store_true", help="print results only")
    args = ap.parse_args()
    setup_logging()

    from harbor_haze.warehouse.build import default_dsn

    sector = tuple(args.sector)
    raw = load_hourly(args.dsn or default_dsn())
    mlflow = None if args.no_mlflow else setup_mlflow()

    results, served = [], {}
    for wind in args.winds:
        featured = add_features(raw, *WIND_SOURCES[wind], sector=sector)
        for target in args.targets:
            df = usable_rows(featured, target)
            if df.empty:
                print(f"skip {target} with {wind} wind: no usable rows")
                continue
            for model in ("A", "B"):
                r = evaluate(df, target, wind, model, args.folds, args.season)
                results.append(r)
                print(
                    f"{target:18} {wind:8} {model}  n={r.n:,}  "
                    + "  ".join(f"{k}={v:.3f}" for k, v in r.metrics.items())
                )
                X_example = df[features(model, args.season)].head(50)
                if mlflow:
                    log_run(mlflow, r, X_example, sector, args.folds)
                serve = (target, wind) == (SERVE_TARGET, SERVE_WIND) and model in SERVE_MODELS
                if serve and sector == ONSHORE_SECTOR and args.season == "none":
                    print(f"saved the serving model {model} to {save_served_model(r, X_example)}")
                    served[model] = r
                    if set(served) == set(SERVE_MODELS):
                        SERVE_META.write_text(json.dumps(serving_meta(df, served, sector), indent=2) + "\n")
                        print(f"saved the alert threshold and training ranges to {SERVE_META}")

    table = results_table(results)
    out = DATA_DIR / ("model_results.md" if args.season == "none" else f"model_results_season_{args.season}.md")
    season_note = "" if args.season == "none" else f"Baseline also includes season terms: {args.season}. "
    out.write_text(
        season_note + f"Onshore sector: wind from {sector[0]:g}-{sector[1]:g} degrees. "
        f"MAE in the target's units, {args.folds}-fold CV blocked by ISO week. "
        "Negative B - A means the ship terms reduce the error.\n\n" + table + "\n"
    )
    print("\n" + table + f"\n\nwritten to {out}")


if __name__ == "__main__":
    main()
