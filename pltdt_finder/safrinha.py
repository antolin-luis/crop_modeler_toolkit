"""Sowing date of second-season maize (*safrinha*) from a field's NDVI series.

In the Brazilian Cerrado the safrinha follows soybean in the same summer. A field that
carried both leaves a two-hump trace:

    soy canopy (Dec-Feb)  ->  senescence / harvest  ->  short bare-stubble trough  ->  maize green-up

Maize is sown into the soybean stubble within days of the harvest, so the trough is short
and often half-hidden by rainy-season clouds. Per field and harvest year ``Y`` (season Oct
``Y-1`` to Jun ``Y``):

- ``soy_peak`` P: the highest clear NDVI in [``soy_from``, ``soy_to``]; must reach
  ``soy_min``, or the field carried no soybean that summer (``status = "no_soy"``).
- ``senesced`` H: the first date after P with NDVI <= ``senesced_ndvi``. Soy cannot be
  harvested before it senesces, so the last date still above it bounds the sowing
  from below: ``window_start = (date before H) + 1 day``.
- ``bare`` b: the lowest NDVI in [H, H + ``trough_days``] — the stubble signal.
- ``last_bare`` L: the last date in that span with NDVI <= b + ``rise``.
- ``greenup_obs``: the first clear date after L with NDVI > b + ``rise``. The crossing
  itself happened somewhere in (L, greenup_obs], and with January-March clouds that gap
  averages about two weeks, so taking the observation date biases the sowing late in
  proportion to the cloudiness.
- ``greenup`` G: the crossing date, read off the rising limb. Each clear observation
  between greenup_obs and the maize peak whose normalised NDVI u = (NDVI - b) / (peak - b)
  lies in (u0, ``u_max``), with u0 = ``rise`` / (peak - b), implies a crossing date on a
  logistic of slope ``rise_k`` per day: date - (logit(u) - logit(u0)) / rise_k. G is their
  median, clamped to [L, greenup_obs]. ``rise_k`` = 0.145/day is the median per-field
  logistic slope over 271 safrinha fields in south-west Goiás (2019, >= 3 rising-limb
  observations each).
- ``maize_peak``: the highest NDVI in (G, G + ``maize_days``]; below ``maize_min`` the
  second crop is not a grain crop worth calling maize (fallow, failed stand, thin
  millet/brachiaria cover; ``status = "no_second_crop"``).
- Sowing: G minus the sowing -> detectable-leaf lag, floored at ``window_start``. With a
  daily mean temperature series the lag is thermal time with base ``base`` (10 degC for
  maize; ``gdd_typ`` / ``gdd_min`` degree-days); without it, ``lag_typ`` / ``lag_min``
  days. ``sowing_fixed`` keeps the day-lag estimate for comparison.

``confident`` needs soybean, a senescence date, a green-up, a maize-sized second peak, and
no clear-sky gap longer than ``max_gap_days`` around the trough (``gap_days`` is the gap
between L and G). NDVI alone cannot tell maize from sorghum or a dense cover crop; a
``maize_min`` around 0.6 only drops the thinnest of those.
"""

from __future__ import annotations

import datetime as dt
import math
import statistics
from dataclasses import dataclass

import pandas as pd

from pltdt_finder.greenup import clear_series, despike, gdd_back


@dataclass(frozen=True)
class SafrinhaEstimate:
    field_id: int
    harvest_year: int
    status: str                                  # ok | no_soy | no_harvest | no_greenup | no_second_crop
    soy_peak_date: pd.Timestamp | None = None
    soy_peak: float | None = None
    senesced: pd.Timestamp | None = None
    bare_ndvi: float | None = None
    last_bare: pd.Timestamp | None = None
    greenup: pd.Timestamp | None = None
    greenup_obs: pd.Timestamp | None = None
    maize_peak: float | None = None
    maize_peak_date: pd.Timestamp | None = None
    window_start: pd.Timestamp | None = None
    window_end: pd.Timestamp | None = None
    sowing: pd.Timestamp | None = None
    sowing_fixed: pd.Timestamp | None = None
    gap_days: int | None = None
    lag_days: int | None = None
    confident: bool = False


def _logit(u: float) -> float:
    return math.log(u / (1 - u))


def rising_limb_crossing(dates: list, v: list, gi: int, m: int, bare: float, rise: float,
                         last_bare: pd.Timestamp, k: float, u_max: float) -> pd.Timestamp:
    """Date the NDVI crossed ``bare + rise``, from the rising-limb observations gi..m on a
    logistic of slope ``k``/day, clamped to [last_bare, dates[gi]]."""
    g = dates[gi]
    amp = v[m] - bare
    if amp <= rise:
        return g
    u0 = rise / amp
    offs = []
    for i in range(gi, m + 1):
        u = (v[i] - bare) / amp
        if u0 < u < u_max:
            offs.append((dates[i] - g).days - (_logit(u) - _logit(u0)) / k)
    if not offs:                       # jumped straight past u_max: one bound from the first obs
        offs = [-(_logit(u_max) - _logit(u0)) / k]
    off = statistics.median(offs)
    lo = (last_bare - g).days
    return g + dt.timedelta(days=round(min(0.0, max(lo, off))))


def estimate_safrinha_sowing(
    series: pd.DataFrame,
    field_id: int,
    harvest_year: int,
    *,
    soy_from: str = "11-01",          # of harvest_year - 1
    soy_to: str = "03-15",            # of harvest_year
    season_end: str = "06-30",        # of harvest_year
    soy_min: float = 0.70,
    senesced_ndvi: float = 0.45,
    trough_days: int = 45,
    rise: float = 0.08,
    maize_min: float = 0.60,
    maize_days: int = 90,
    max_gap_days: int = 25,
    min_clear: float = 0.5,
    spike: float = 0.12,
    spike_gap_days: int = 20,
    lag_min: int = 7,
    lag_typ: int = 14,
    tmean: pd.Series | None = None,
    base: float = 10.0,
    gdd_min: float = 90.0,
    gdd_typ: float = 200.0,
    rise_k: float = 0.145,
    u_max: float = 0.92,
) -> SafrinhaEstimate:
    """``series``: rows of one field with ``date``, ``ndvi_median``, ``clear_frac``."""
    y = harvest_year
    start = f"{y - 1}-10-01"
    s = despike(clear_series(series, start, f"{y}-{season_end}", min_clear), spike, spike_gap_days)
    dates = list(s["date"])
    v = list(s["ndvi_median"].astype(float))
    est = dict(field_id=field_id, harvest_year=y)

    soy_lo, soy_hi = pd.Timestamp(f"{y - 1}-{soy_from}"), pd.Timestamp(f"{y}-{soy_to}")
    soy_idx = [i for i, d in enumerate(dates) if soy_lo <= d <= soy_hi]
    if not soy_idx:
        return SafrinhaEstimate(**est, status="no_soy")
    p = max(soy_idx, key=lambda i: v[i])
    est.update(soy_peak_date=dates[p], soy_peak=v[p])
    if v[p] < soy_min:
        return SafrinhaEstimate(**est, status="no_soy")

    h = next((i for i in range(p + 1, len(v)) if v[i] <= senesced_ndvi), None)
    if h is None:
        return SafrinhaEstimate(**est, status="no_harvest")
    w0 = dates[h - 1] + dt.timedelta(days=1)
    est.update(senesced=dates[h], window_start=w0)

    span_end = dates[h] + dt.timedelta(days=trough_days)
    span = [i for i in range(h, len(v)) if dates[i] <= span_end]
    bare = min(v[i] for i in span)
    li = max(i for i in span if v[i] <= bare + rise)
    gi = next((i for i in range(li + 1, len(v)) if v[i] > bare + rise), None)
    est.update(bare_ndvi=bare, last_bare=dates[li])
    if gi is None:
        return SafrinhaEstimate(**est, status="no_greenup")
    g = dates[gi]
    gap = (g - dates[li]).days
    est.update(greenup=g, gap_days=gap)

    peak_end = g + dt.timedelta(days=maize_days)
    after = [i for i in range(gi, len(v)) if dates[i] <= peak_end]
    m = max(after, key=lambda i: v[i])
    est.update(maize_peak=v[m], maize_peak_date=dates[m], greenup_obs=g)
    g = rising_limb_crossing(dates, v, gi, m, bare, rise, dates[li], rise_k, u_max)
    est.update(greenup=g)

    fixed = max(w0, g - dt.timedelta(days=lag_typ))
    if tmean is None:
        w1 = max(w0, g - dt.timedelta(days=lag_min))
        sow = fixed
    else:
        w1 = gdd_back(tmean, g, gdd_min, w0, base=base)
        sow = gdd_back(tmean, g, gdd_typ, w0, base=base)
    est.update(window_end=w1, sowing=sow, sowing_fixed=fixed, lag_days=(g - sow).days)
    if v[m] < maize_min:
        return SafrinhaEstimate(**est, status="no_second_crop")
    return SafrinhaEstimate(**est, status="ok", confident=gap <= max_gap_days)
