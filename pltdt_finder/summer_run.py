"""Run the summer-crop sowing estimate over a field set, one row per field and harvest year.

    POSTGRES_HOST=<db> uv run python -m pltdt_finder.summer_run \\
        --field-set SpeedAgro_AR --seasons 2019 2025 --out /path/to/folder \\
        [--tmean-dir /path/weather_daily --tmean-key WSTA]

``--tmean-dir`` gives the thermal-time lag without ERA5 silver under the fields: one CSV per
weather station, ``<dir>/<attrs[tmean-key]>.csv``, with a ``date`` column and either
``T2M_MAX``/``T2M_MIN`` (NASA POWER names) or ``tmax``/``tmin``. ``--gdd`` takes it from
ERA5 silver instead (``weather.field_tmean``). Writes ``<out>/summer_estimates.csv``: the
shapefile attributes of each field (``attrs``, flattened) plus every ``SummerEstimate``
column.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from pltdt_finder.io import load_field_mean_series
from pltdt_finder.summer import estimate_summer_sowing

_ATTRS_SQL = """
SELECT field_id, src_id, name, attrs, ST_Y(ST_Centroid(geom)) AS lat,
       ST_X(ST_Centroid(geom)) AS lon
FROM field_parcel WHERE field_set = %s ORDER BY field_id
"""


def field_attrs(field_set: str) -> pd.DataFrame:
    from src.db import load as db_load

    conn = db_load.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(_ATTRS_SQL, (field_set,))
            rows = cur.fetchall()
    finally:
        conn.close()
    out = []
    for fid, src_id, name, attrs, lat, lon in rows:
        a = attrs if isinstance(attrs, dict) else json.loads(attrs or "{}")
        out.append({"field_id": fid, "src_id": src_id, "name": name, "lat": lat, "lon": lon,
                    **{k: v for k, v in a.items() if k not in ("ID", "NAME")}})
    return pd.DataFrame(out)


def tmean_from_dir(attrs: pd.DataFrame, folder: str | Path, key: str) -> dict[int, pd.Series]:
    """``{field_id: tmean}`` from one daily CSV per value of the ``key`` attribute."""
    folder = Path(folder)
    cache: dict[str, pd.Series] = {}
    out: dict[int, pd.Series] = {}
    for fid, k in zip(attrs["field_id"], attrs[key]):
        k = str(k)
        if k not in cache:
            w = pd.read_csv(folder / f"{k}.csv", parse_dates=["date"])
            tx = w["T2M_MAX"] if "T2M_MAX" in w else w["tmax"]
            tn = w["T2M_MIN"] if "T2M_MIN" in w else w["tmin"]
            cache[k] = pd.Series(((tx + tn) / 2).to_numpy(), index=w["date"], name="tmean")
        out[int(fid)] = cache[k]
    return out


def estimate_all(series: pd.DataFrame, seasons: list[int], tmean: dict | None = None,
                 **kw) -> pd.DataFrame:
    rows = []
    for fid, s in series.groupby("field_id"):
        for y in seasons:
            e = estimate_summer_sowing(s, int(fid), y, tmean=(tmean or {}).get(int(fid)), **kw)
            rows.append(asdict(e))
    return pd.DataFrame(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--field-set", required=True)
    ap.add_argument("--seasons", type=int, nargs=2, required=True, help="harvest years, inclusive")
    ap.add_argument("--out", required=True)
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--gdd", action="store_true", help="thermal-time lag from ERA5 silver tmean")
    g.add_argument("--tmean-dir", help="thermal-time lag from per-station daily CSVs")
    ap.add_argument("--tmean-key", default="WSTA", help="field attribute naming the CSV")
    a = ap.parse_args()

    y0, y1 = a.seasons
    start, end = f"{y0 - 1}-09-01", f"{y1}-06-30"
    series = load_field_mean_series(a.field_set, start=start, end=end)
    if series.empty:
        raise SystemExit(f"no NDVI for field set {a.field_set!r}")
    attrs = field_attrs(a.field_set)
    tmean = None
    if a.gdd:
        from pltdt_finder.weather import field_tmean

        tmean = field_tmean(a.field_set, start, end)
    elif a.tmean_dir:
        tmean = tmean_from_dir(attrs, a.tmean_dir, a.tmean_key)
    est = estimate_all(series, list(range(y0, y1 + 1)), tmean)
    est = attrs.merge(est, on="field_id", how="right")
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    est.to_csv(out / "summer_estimates.csv", index=False)
    print(f"{len(est)} field-seasons, {int(est.confident.sum())} confident")
    print(est.groupby(["harvest_year", "status"]).size().unstack(fill_value=0).to_string())


if __name__ == "__main__":
    main()
