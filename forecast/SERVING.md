# Serving

**Status (this PR):** a scheduled job (`.github/workflows/forecast_strip.yml`, every 15 min) runs `python -m forecast.serve_latest`, which scores the latest NOAA RTSW L1 with `band_dbdt_hgb.joblib` and writes `docs/data/forecast_latest.json`. `docs/index.html` shows it as an experimental strip (band x MLT probability, 0.05 µT/s). It does not feed the heatmap itself. If L1 is stale or sparse the JSON says `status: "unavailable"`, and the page shows "forecast unavailable" when the file is missing or its issue time is more than 45 min old. Dependencies are pinned in `forecast/requirements-serve.txt` (scikit-learn must match the pickle). The `forecast.band_hour` table below is still not created.

## Original notes (written before the strip existed)

The heatmap and the L1 RTSW strip do not read this model. The default artifact is Swarm along-track |dB/dt| (µT/s), not ground |dB/dt|. On the 4 Nov 2025 hold-out and on the 28 Oct–3 Nov storm it now beats a magnetic-latitude / MLT climatology on both ROC AUC and Brier (see the model card). It is still not wired in: the label is the satellite track, not a ground rate, and substorm onset still jitters inside the hour.

Suggested table, not created:

```text
forecast.band_hour
  issue_time        timestamptz   -- L1 time the features were closed
  valid_start       timestamptz   -- issue_time + 30 min
  valid_end         timestamptz   -- issue_time + 90 min
  mlat_band         text
  mlt_sector        text
  p_exceed          float
  dbdt_p10          float
  dbdt_p50          float
  dbdt_p90          float
  threshold         float
  unit              text          -- nT/s for NRCan, uT/s for Swarm
  model             text
```

A later job can score the latest RTSW hour with `forecast.predict` and upsert that table. Training history stays OMNI (or the cleaned `solar_wind_minute` archive). The live strip stays the operational RTSW feed.

Rules for that job:

- Close features at the last complete L1 minute. Never fill missing density, speed, or Pdyn with 0.
- Score every mag-lat band and MLT sector. Bands the training set never saw stay flagged unsupported.
- Map an MLT sector to geographic longitude only for display (`geographic_lon_for_mlt`). The model does not emit a city or a substation.
- Say that substorm onset jitters by tens of minutes. The product is a 60-minute arrival window, not an onset alarm.
