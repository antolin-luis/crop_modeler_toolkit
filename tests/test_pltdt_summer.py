"""Summer-crop sowing estimate (``pltdt_finder/summer.py``) on synthetic Chaco series.

Harvest year 2024: a fallow from October, sown late December, crop peak in February.
"""

from __future__ import annotations

import pandas as pd

from pltdt_finder.greenup import estimate_sowing
from pltdt_finder.summer import estimate_summer_sowing


def _series(points: dict[str, float]) -> pd.DataFrame:
    return pd.DataFrame({"date": pd.to_datetime(list(points)),
                         "ndvi_median": list(points.values()), "clear_frac": 1.0})


LATE_SOY = {
    "2023-10-05": 0.30, "2023-10-25": 0.28, "2023-11-14": 0.25, "2023-12-04": 0.22,
    "2023-12-24": 0.21, "2024-01-08": 0.24, "2024-01-18": 0.36, "2024-01-28": 0.52,
    "2024-02-12": 0.74, "2024-03-03": 0.82, "2024-03-28": 0.60, "2024-04-12": 0.35,
}


def test_late_soybean_is_ok_and_sown_in_late_december():
    e = estimate_summer_sowing(_series(LATE_SOY), 1, 2024)
    assert e.status == "ok" and e.confident
    assert e.greenup_obs == pd.Timestamp("2024-01-18")
    # the rising limb puts the crossing before the first clear image above the seedbed
    assert pd.Timestamp("2024-01-08") <= e.greenup <= pd.Timestamp("2024-01-18")
    assert pd.Timestamp("2023-12-15") <= e.sowing <= pd.Timestamp("2024-01-05")
    assert e.peak == 0.82


def test_thermal_lag_uses_base_ten():
    tmean = pd.Series(26.0, index=pd.date_range("2023-09-01", "2024-06-30"))
    e = estimate_summer_sowing(_series(LATE_SOY), 1, 2024, tmean=tmean, gdd_typ=200.0)
    # 26 degC at base 10 = 16 degree-days a day: 200 -> 13 days back from green-up
    assert e.lag_days == 13


def test_forest_without_bare_phase_is_not_confident():
    forest = {d: 0.62 for d in ["2023-10-05", "2023-11-14", "2023-12-24", "2024-01-28",
                                "2024-02-12", "2024-03-03"]}
    e = estimate_summer_sowing(_series(forest), 1, 2024)
    assert not e.confident


def test_weedy_fallow_without_crop_peak_is_no_crop():
    weedy = {"2023-10-05": 0.25, "2023-11-14": 0.22, "2023-12-24": 0.21,
             "2024-01-18": 0.36, "2024-02-12": 0.45, "2024-03-03": 0.42}
    e = estimate_summer_sowing(_series(weedy), 1, 2024)
    assert e.status == "no_crop" and not e.confident


def test_greenup_gdd_base_is_passed_through():
    s = _series({"2025-08-10": 0.80, "2025-09-15": 0.20, "2025-10-20": 0.20,
                 "2025-11-03": 0.51})
    tmean = pd.Series(12.0, index=pd.date_range("2025-08-01", "2025-12-31"))
    kw = dict(season_start="2025-08-01", season_end="2025-12-31", bare_end="2025-11-15",
              tmean=tmean, gdd_typ=100.0)
    base0 = estimate_sowing(s, 1, **kw)
    base10 = estimate_sowing(s, 1, gdd_base=10.0, **kw)
    assert base0.lag_days == 9      # 12 dd/day
    assert base10.lag_days == 50    # 2 dd/day


def test_no_seedbed_is_not_confident():
    cover = {"2023-10-05": 0.55, "2023-11-14": 0.52, "2023-12-04": 0.50,
             "2024-01-08": 0.51, "2024-01-28": 0.66, "2024-02-12": 0.80, "2024-03-03": 0.85}
    e = estimate_summer_sowing(_series(cover), 1, 2024)
    assert e.status == "ok" and not e.confident
