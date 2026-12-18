"""Safrinha sowing heuristic (``pltdt_finder/safrinha.py``) on synthetic soy -> maize series."""

from __future__ import annotations

import pandas as pd

from pltdt_finder.greenup import gdd_back
from pltdt_finder.safrinha import estimate_safrinha_sowing

T = pd.Timestamp


def _series(points: dict[str, float]) -> pd.DataFrame:
    return pd.DataFrame({"date": pd.to_datetime(list(points)),
                         "ndvi_median": list(points.values()), "clear_frac": 1.0})


TYPICAL = {"2024-11-20": 0.35, "2024-12-20": 0.85, "2025-01-15": 0.80, "2025-02-01": 0.50,
           "2025-02-06": 0.30, "2025-02-11": 0.28, "2025-02-21": 0.29, "2025-03-03": 0.45,
           "2025-03-23": 0.75, "2025-04-20": 0.80}


def test_soy_then_maize():
    e = estimate_safrinha_sowing(_series(TYPICAL), 1, 2025)
    assert e.status == "ok" and e.confident
    assert e.soy_peak_date == T("2024-12-20")
    assert e.senesced == T("2025-02-06")
    assert e.window_start == T("2025-02-02")
    assert e.last_bare == T("2025-02-21") and e.greenup_obs == T("2025-03-03")
    # rising limb: 03-03 (u=0.33) implies -6.8 d, 03-23 (u=0.90) implies -7.2 d -> median -7
    assert e.greenup == T("2025-02-24")
    assert e.sowing == T("2025-02-10") and e.lag_days == 14
    assert e.maize_peak == 0.80


def test_sowing_never_before_the_soy_is_senesced():
    pts = {**TYPICAL, "2025-02-21": 0.40, "2025-02-11": 0.31}
    pts = {k: v for k, v in pts.items() if k not in ("2025-02-21",)}
    pts["2025-02-13"] = 0.47                     # greenup right after senescence
    e = estimate_safrinha_sowing(_series(pts), 1, 2025)
    assert e.greenup == T("2025-02-13")
    assert e.sowing == e.window_start == T("2025-02-02")


def test_fallow_after_soy_is_not_maize():
    pts = {"2024-12-20": 0.85, "2025-01-20": 0.75, "2025-02-06": 0.30, "2025-02-26": 0.28,
           "2025-03-15": 0.42, "2025-04-10": 0.45, "2025-05-10": 0.38}
    e = estimate_safrinha_sowing(_series(pts), 1, 2025)
    assert e.status == "no_second_crop" and not e.confident


def test_no_soy_canopy():
    pts = {"2024-12-20": 0.45, "2025-01-20": 0.50, "2025-03-20": 0.70}
    assert estimate_safrinha_sowing(_series(pts), 1, 2025).status == "no_soy"


def test_cloud_gap_over_the_trough_is_not_confident():
    pts = {"2024-12-20": 0.85, "2025-01-20": 0.70, "2025-02-06": 0.30, "2025-03-20": 0.70,
           "2025-04-20": 0.80}
    e = estimate_safrinha_sowing(_series(pts), 1, 2025)
    assert e.status == "ok" and e.gap_days == 42 and not e.confident
    assert e.last_bare <= e.greenup < e.greenup_obs == T("2025-03-20")


def test_crossing_is_clamped_to_the_last_bare_date():
    from pltdt_finder.safrinha import rising_limb_crossing
    d = [T("2025-02-20"), T("2025-02-22"), T("2025-03-20")]
    v = [0.20, 0.70, 0.80]                       # u=0.83 two days after the bare date
    assert rising_limb_crossing(d, v, 1, 2, 0.20, 0.08, d[0], 0.145, 0.92) == d[0]
    # a second hump no taller than `rise` has no limb to read: keep the observation date
    assert rising_limb_crossing(d, [0.2, 0.27, 0.25], 1, 1, 0.2, 0.08, d[0], 0.145, 0.92) == d[1]


def test_thermal_lag_uses_the_maize_base_temperature():
    days = pd.date_range("2024-10-01", "2025-06-30")
    tmean = pd.Series(25.0, index=days)          # 15 degC-days a day above 10 degC
    e = estimate_safrinha_sowing(_series(TYPICAL), 1, 2025, tmean=tmean)
    assert e.lag_days == 14                      # ceil(200 / 15)
    assert e.sowing_fixed == T("2025-02-10")
    assert gdd_back(tmean, T("2025-03-03"), 200, T("2025-01-01")) == T("2025-02-23")  # base 0: 200 / 25 = 8 days


def test_estimate_all_one_row_per_field_season():
    from pltdt_finder.safrinha_run import estimate_all
    s = _series(TYPICAL).assign(field_id=7)
    out = estimate_all(s, [2025, 2026])
    assert list(out.harvest_year) == [2025, 2026]
    assert list(out.status) == ["ok", "no_soy"]


def test_sample_square_and_spacing():
    from pltdt_finder.sample_mapbiomas import short, square, thin
    ring = square(-50.0, -17.0, 60)
    assert ring[0] == ring[-1] and len(ring) == 5
    width_m = (ring[1][0] - ring[0][0]) * 111_320 * 0.9563          # cos(17 deg)
    assert abs(width_m - 60) < 0.1
    pts = [{"lon": -50.0, "lat": -17.0}, {"lon": -50.003, "lat": -17.0},   # ~320 m apart
           {"lon": -50.02, "lat": -17.0}]
    assert len(thin(pts, 800)) == 2
    assert short("Santa Helena de Goiás") == "SANTA_HELENA_DE_GOIAS"
