"""Sowing date of a single summer crop (soybean / maize) sown into a fallow, from NDVI.

Southern-hemisphere summer season, harvest year Y: the field sits as fallow or stubble
from spring, is sown somewhere in November-January and greens up into a crop-sized peak
by February-March. The first part is the generic one-crop heuristic of
``greenup.estimate_sowing`` (last cover removed -> bare seedbed -> green-up), run on the
summer calendar; two things are added on top, both learned on the Brazilian safrinha
(``safrinha.py``) and both about the January-March rainy season:

- the green-up date is read off the rising limb (logistic of slope ``rise_k``/day) instead
  of taken as the first clear image above the seedbed: across cloud gaps the first clear
  image lands days after the real crossing, which would bias every sowing date late;
- a green-up must grow into a crop: a peak of at least ``crop_min`` within ``peak_days``.
  Native Chaco forest, pasture or a weedy fallow has no bare phase or no such peak and is
  reported as ``no_crop`` rather than as a sowing date.

The lag green-up -> sowing is thermal time at base ``base`` (10 degC) when ``tmean`` is
given, else ``lag_typ`` days.

``status``: ok / no_data / no_greenup / no_crop. ``confident`` needs ``ok``, a real seedbed
(the lowest NDVI before green-up at most ``seedbed_max``), a clear-sky gap over the
seedbed -> green-up step of at most ``max_gap_days``, and a sowing no earlier than
``earliest``. The seedbed test was added on the first Chaco season (2018/19): a third of
the sampled squares never went below ~0.5 — cover crop, weeds, pasture or forest — and
their 'green-up' was two weeks earlier than the bare-soil squares around them.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import pandas as pd

from pltdt_finder.greenup import clear_series, despike, estimate_sowing, gdd_back
from pltdt_finder.safrinha import rising_limb_crossing


@dataclass(frozen=True)
class SummerEstimate:
    field_id: int
    harvest_year: int
    status: str
    removed: pd.Timestamp | None = None
    bare_ndvi: float | None = None
    last_bare: pd.Timestamp | None = None
    greenup_obs: pd.Timestamp | None = None
    greenup: pd.Timestamp | None = None
    gap_days: int | None = None
    peak: float | None = None
    peak_date: pd.Timestamp | None = None
    window_start: pd.Timestamp | None = None
    window_end: pd.Timestamp | None = None
    sowing: pd.Timestamp | None = None
    sowing_fixed: pd.Timestamp | None = None
    lag_days: int | None = None
    confident: bool = False


def estimate_summer_sowing(
    series: pd.DataFrame,
    field_id: int,
    harvest_year: int,
    *,
    season_from: str = "10-01",      # of harvest_year - 1
    earliest: str = "11-15",         # of harvest_year - 1
    bare_end: str = "01-25",         # of harvest_year
    season_end: str = "04-15",       # of harvest_year
    cover_ndvi: float = 0.45,
    bare_ndvi: float = 0.35,
    rise: float = 0.08,
    crop_min: float = 0.60,
    peak_days: int = 90,
    max_gap_days: int = 25,
    seedbed_max: float = 0.35,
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
) -> SummerEstimate:
    """``series``: rows of one field with ``date``, ``ndvi_median``, ``clear_frac``."""
    y = harvest_year
    start, end = f"{y - 1}-{season_from}", f"{y}-{season_end}"
    e = estimate_sowing(series, field_id, season_start=start, season_end=end,
                        bare_end=f"{y}-{bare_end}", cover_ndvi=cover_ndvi,
                        bare_ndvi=bare_ndvi, rise=rise, spike=spike,
                        spike_gap_days=spike_gap_days, min_clear=min_clear,
                        lag_min=lag_min, lag_typ=lag_typ)
    if e.greenup is None:
        enough = len(clear_series(series, start, end, min_clear)) >= 2
        return SummerEstimate(field_id, y, "no_greenup" if enough else "no_data")

    s = despike(clear_series(series, start, end, min_clear), spike, spike_gap_days)
    dates = list(s["date"])
    v = list(s["ndvi_median"].astype(float))
    gi = dates.index(e.greenup)
    peak_end = e.greenup + dt.timedelta(days=peak_days)
    m = max((i for i in range(gi, len(v)) if dates[i] <= peak_end), key=lambda i: v[i])
    g = rising_limb_crossing(dates, v, gi, m, e.bare_ndvi, rise, e.last_bare, rise_k, u_max)

    w0 = e.window_start
    fixed = max(w0, g - dt.timedelta(days=lag_typ))
    if tmean is None:
        w1, sow = max(w0, g - dt.timedelta(days=lag_min)), fixed
    else:
        w1 = gdd_back(tmean, g, gdd_min, w0, base=base)
        sow = gdd_back(tmean, g, gdd_typ, w0, base=base)
    gap = (e.greenup - e.last_bare).days
    status = "ok" if v[m] >= crop_min else "no_crop"
    confident = (status == "ok" and gap <= max_gap_days and e.bare_ndvi <= seedbed_max
                 and sow >= pd.Timestamp(f"{y - 1}-{earliest}"))
    return SummerEstimate(field_id, y, status, removed=e.removed, bare_ndvi=e.bare_ndvi,
                          last_bare=e.last_bare, greenup_obs=e.greenup, greenup=g,
                          gap_days=gap, peak=v[m], peak_date=dates[m], window_start=w0,
                          window_end=w1, sowing=sow, sowing_fixed=fixed,
                          lag_days=(g - sow).days, confident=confident)
