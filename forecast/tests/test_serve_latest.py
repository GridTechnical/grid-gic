"""forecast.serve_latest: stale/sparse L1 -> unavailable, no future L1, Pdyn only from real n and v. No network."""
from __future__ import annotations

import json
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from forecast.modeling import load_bundle
from forecast.physics import dynamic_pressure_npa
from forecast.serve_latest import build_payload

MODEL = Path(__file__).resolve().parents[1] / "artifacts" / "band_dbdt_hgb.joblib"
NOW = pd.Timestamp("2026-12-07T15:10:30Z")


def _l1(minutes=240, end="2026-12-07T15:08:00Z", **over):
    idx = pd.date_range(end=end, periods=minutes, freq="1min", tz="UTC")
    data = dict(
        bx_gsm=np.full(minutes, 1.0),
        by_gsm=np.full(minutes, 2.0),
        bz_gsm=np.full(minutes, -3.0),
        bt=np.full(minutes, 5.0),
        speed=np.full(minutes, 450.0),
        density=np.full(minutes, 5.0),
    )
    data.update({k: (np.asarray(v, dtype=float) if not np.isscalar(v) else np.full(minutes, v)) for k, v in over.items()})
    return pd.DataFrame(data, index=idx)


class ServeLatestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bundle = load_bundle(str(MODEL))

    def test_ok_payload_shape(self):
        out = build_payload(_l1(), NOW, self.bundle)
        self.assertEqual(out["status"], "ok")
        self.assertEqual(out["issue_time_utc"], "2026-12-07T15:08:00Z")
        self.assertEqual(out["valid_start_utc"], "2026-12-07T15:38:00Z")
        self.assertEqual(out["valid_end_utc"], "2026-12-07T16:38:00Z")
        self.assertEqual(out["threshold"], 0.05)
        self.assertEqual(len(out["bands"]), len(out["mlat_bands"]) * len(out["mlt_sectors"]))
        for c in out["bands"]:
            self.assertTrue(0.0 <= c["p_exceed"] <= 1.0)
        self.assertTrue(out["quality"]["pdyn_from_real_n_v"])
        json.dumps(out, allow_nan=False)

    def test_future_l1_is_ignored(self):
        base = _l1()
        fut = _l1(minutes=30, end="2026-12-07T15:40:00Z", bz_gsm=-40.0, speed=1500.0, density=40.0)
        a = build_payload(base, NOW, self.bundle)
        b = build_payload(pd.concat([base, fut]), NOW, self.bundle)
        self.assertEqual(a["bands"], b["bands"])
        self.assertEqual(a["issue_time_utc"], b["issue_time_utc"])

    def test_rows_after_issue_minute_do_not_change_it(self):
        # Plasma-only rows after the last complete minute must not leak into the features.
        base = _l1()
        extra = _l1(minutes=2, end="2026-12-07T15:10:00Z")
        extra[["bx_gsm", "by_gsm", "bz_gsm", "bt"]] = np.nan
        extra["speed"] = 1200.0
        a = build_payload(base, NOW, self.bundle)
        b = build_payload(pd.concat([base, extra]), NOW, self.bundle)
        self.assertEqual(a["bands"], b["bands"])

    def test_stale_is_unavailable(self):
        out = build_payload(_l1(end="2026-12-07T14:20:00Z"), NOW, self.bundle)
        self.assertEqual(out["status"], "unavailable")
        self.assertEqual(out["reason"], "l1_stale")
        self.assertEqual(out["bands"], [])
        self.assertIsNone(out["issue_time_utc"])

    def test_sparse_plasma_is_unavailable(self):
        speed = np.full(240, 450.0)
        speed[:-5] = np.nan  # only 5 real plasma minutes
        out = build_payload(_l1(speed=speed), NOW, self.bundle)
        self.assertEqual(out["status"], "unavailable")
        self.assertEqual(out["reason"], "l1_sparse")

    def test_missing_density_is_unavailable_not_zero(self):
        out = build_payload(_l1(density=np.nan), NOW, self.bundle)
        self.assertEqual(out["status"], "unavailable")
        self.assertEqual(out["reason"], "l1_sparse")
        self.assertFalse(out["quality"]["density_ok"])
        self.assertFalse(out["quality"]["pdyn_from_real_n_v"])

    def test_empty_is_unavailable(self):
        out = build_payload(_l1().iloc[0:0], NOW, self.bundle)
        self.assertEqual(out["status"], "unavailable")

    def test_pdyn_only_from_real_n_v(self):
        n = pd.Series([5.0, np.nan, 5.0])
        v = pd.Series([450.0, 450.0, np.nan])
        p = dynamic_pressure_npa(n, v)
        self.assertAlmostEqual(p.iloc[0], 1.6726e-6 * 5.0 * 450.0**2, places=9)
        self.assertTrue(p.iloc[1:].isna().all())


if __name__ == "__main__":
    unittest.main()
