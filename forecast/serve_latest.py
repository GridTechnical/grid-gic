"""Score the latest NOAA RTSW L1 with the saved band |dB/dt| model and write a small JSON.

  python -m forecast.serve_latest --out docs/data/forecast_latest.json

Reads the same NOAA RTSW 1-minute plasma + mag feeds as etl/ingest_solar_wind.py
(no Supabase, no secrets). The feature row is closed at the last L1 minute that has
real magnetic field AND real solar-wind speed. Nothing after that minute is used.
Missing values stay NaN. Pdyn is only computed from a real n and v. If the L1 input
is stale or too sparse the file says status="unavailable" instead of guessing.

The label the model learned is ESA Swarm along-track |dB/dt| (uT/s). It is NOT
ground or grid GIC. See forecast/MODEL_CARD.md.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from forecast.features import NUMERIC_FEATURES, add_trailing_features
from forecast.modeling import load_bundle
from forecast.predict import predict_frame

SCHEMA = 1
DEFAULT_MODEL = "forecast/artifacts/band_dbdt_hgb.joblib"
DEFAULT_OUT = "docs/data/forecast_latest.json"
FETCH_HOURS = 6  # features need up to 180 min of trailing L1
MAX_L1_AGE_MIN = 20  # newest usable L1 minute vs now
MIN_MINUTES_60 = 30  # real mag / speed / density minutes required in the last 60
EXPECTED_THRESHOLD = 0.05
EXPECTED_UNIT = "uT/s"
NOTE = (
    "Experimental: trained on ESA Swarm satellite |dB/dt|, not ground or grid GIC "
    "measurements. 60-minute arrival window, not a substorm onset clock."
)


def _iso(ts) -> str:
    return pd.Timestamp(ts).tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")


def _num(x, nd=3):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return round(v, nd) if np.isfinite(v) else None


def unavailable(now: pd.Timestamp, reason: str, detail: str | None = None, quality: dict | None = None) -> dict:
    return {
        "schema": SCHEMA,
        "status": "unavailable",
        "reason": reason,
        "detail": detail,
        "generated_utc": _iso(now),
        "issue_time_utc": None,
        "valid_start_utc": None,
        "valid_end_utc": None,
        "threshold": EXPECTED_THRESHOLD,
        "unit": EXPECTED_UNIT,
        "bands": [],
        "quality": quality or {},
        "note": NOTE,
    }


def build_payload(l1: pd.DataFrame, now: pd.Timestamp, bundle: dict) -> dict:
    """l1: UTC-indexed minute frame with bx/by/bz/bt, speed, density. Pure; no network."""
    now = pd.Timestamp(now)
    now = now.tz_localize("UTC") if now.tzinfo is None else now.tz_convert("UTC")
    meta = bundle.get("meta") or {}
    if meta.get("threshold") != EXPECTED_THRESHOLD or meta.get("unit") != EXPECTED_UNIT:
        raise RuntimeError(f"model threshold/unit changed: {meta.get('threshold')} {meta.get('unit')}")

    if l1 is None or len(l1) == 0:
        return unavailable(now, "no_l1_data", "RTSW returned no rows in the fetch window")
    l1 = l1.copy()
    if l1.index.tz is None:
        l1.index = l1.index.tz_localize("UTC")
    # Never use L1 stamped after "now".
    l1 = l1[l1.index <= now]
    if len(l1) == 0:
        return unavailable(now, "no_l1_data", "no L1 rows at or before now")

    feats = add_trailing_features(l1)
    # Row of the last minute with real Bz AND real speed. Features at t only see rows <= t.
    ok = feats["bz_gsm"].notna() & feats["bt"].notna() & feats["speed"].notna()
    last_any = feats.index[(feats["bz_gsm"].notna() | feats["speed"].notna())]
    quality: dict = {"l1_last_minute_any_utc": _iso(last_any[-1]) if len(last_any) else None}
    if not ok.any():
        return unavailable(now, "no_complete_l1_minute", "no minute with both mag and plasma", quality)
    t = feats.index[ok][-1]
    feats = feats.loc[:t]  # hard guarantee: nothing after the issue minute is visible
    row = feats.iloc[[-1]]

    age = (now - t).total_seconds() / 60.0
    win = feats.loc[t - pd.Timedelta(minutes=59) : t]
    counts = {
        "mag_minutes_60": int(win["bz_gsm"].notna().sum()),
        "plasma_minutes_60": int(win["speed"].notna().sum()),
        "density_minutes_60": int(win["density"].notna().sum()),
        "pdyn_minutes_60": int(win["pdyn_npa"].notna().sum()),
    }
    r = row.iloc[0]
    quality.update(
        {
            "l1_minute_utc": _iso(t),
            "l1_age_min": round(age, 1),
            **counts,
            "coverage_30": _num(r["coverage_30"]),
            "coverage_60": _num(r["coverage_60"]),
            "coverage_180": _num(r["coverage_180"]),
            "mag_ok": bool(np.isfinite(r["bz_gsm"]) and np.isfinite(r["bt"])),
            "plasma_ok": bool(np.isfinite(r["speed"])),
            "density_ok": bool(np.isfinite(r["density"])),
            "pdyn_from_real_n_v": bool(np.isfinite(r["pdyn_npa"])),
            "tau_min": _num(r["tau_min"], 1),
            "missing_features": [c for c in NUMERIC_FEATURES if not np.isfinite(r[c])],
        }
    )
    if age > MAX_L1_AGE_MIN:
        return unavailable(now, "l1_stale", f"newest complete L1 minute is {age:.0f} min old (max {MAX_L1_AGE_MIN})", quality)
    for key, label in (("mag_minutes_60", "mag"), ("plasma_minutes_60", "plasma"), ("density_minutes_60", "density")):
        if counts[key] < MIN_MINUTES_60:
            return unavailable(now, "l1_sparse", f"only {counts[key]} of the last 60 min have real {label} data (need {MIN_MINUTES_60})", quality)
    for col in ("bz_mean_180", "speed_mean_180", "bz_mean_60", "speed_mean_60", "density_mean_60", "pdyn_mean_60"):
        if not np.isfinite(r[col]):
            return unavailable(now, "l1_sparse", f"trailing feature {col} cannot be formed from the available L1", quality)

    frame = row.reset_index().rename(columns={row.index.name or "index": "time"})
    rec = predict_frame(bundle, frame)[0]
    cells = []
    for b in rec["bands"]:
        p = b["p_exceed"]
        if p is None or not np.isfinite(p) or not (0.0 <= p <= 1.0):
            return unavailable(now, "model_output_invalid", f"bad probability for {b['mlat_band']}/{b['mlt_sector']}", quality)
        cells.append(
            {
                "mlat_band": b["mlat_band"],
                "mlt_sector": b["mlt_sector"],
                "p_exceed": round(float(p), 3),
                "supported": bool(b["supported_by_training"]),
            }
        )
    return {
        "schema": SCHEMA,
        "status": "ok",
        "reason": None,
        "detail": None,
        "generated_utc": _iso(now),
        "issue_time_utc": rec["issue_time"],
        "valid_start_utc": rec["label_window_start"],
        "valid_end_utc": rec["label_window_end"],
        "threshold": EXPECTED_THRESHOLD,
        "unit": EXPECTED_UNIT,
        "quantity": "P(max Swarm along-track |dB/dt| in the mag-lat band and MLT sector exceeds threshold during the valid window)",
        "label_source": meta.get("label_source"),
        "model": "sklearn.HistGradientBoosting (band_dbdt_hgb)",
        "mlat_bands": list(dict.fromkeys(c["mlat_band"] for c in cells)),
        "mlt_sectors": list(dict.fromkeys(c["mlt_sector"] for c in cells)),
        "bands": cells,
        "quality": quality,
        "note": NOTE,
    }


def fetch_l1(now: pd.Timestamp) -> pd.DataFrame:
    root = Path(__file__).resolve().parents[1]
    etl = str(root / "etl")
    if etl not in sys.path:
        sys.path.insert(0, etl)
    from fetch_solar_wind import fetch_solar_wind_merged  # same NOAA RTSW source as the ingest

    start = now - pd.Timedelta(hours=FETCH_HOURS)
    return fetch_solar_wind_merged(start, now, resample="1min")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--out", default=DEFAULT_OUT)
    args = p.parse_args()

    now = pd.Timestamp(dt.datetime.now(dt.timezone.utc)).floor("s")
    bundle = load_bundle(args.model)
    try:
        l1 = fetch_l1(now)
    except Exception as exc:  # network / NOAA outage: say so, do not keep an old prediction
        print(f"RTSW fetch failed: {exc!r}", file=sys.stderr)
        payload = unavailable(now, "fetch_failed", type(exc).__name__)
    else:
        payload = build_payload(l1, now, bundle)

    text = json.dumps(payload, indent=1, allow_nan=False)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.write_text(text + "\n")
    tmp.replace(out)
    print(f"status={payload['status']} reason={payload['reason']} issue={payload['issue_time_utc']} -> {out}")


if __name__ == "__main__":
    main()
