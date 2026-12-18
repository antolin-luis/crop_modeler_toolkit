"""Run the safrinha sowing estimate over a sampled field set, one row per field-season.

Reads the field-level NDVI series (``io.load_field_mean_series``), the field's municipality
from the shapefile attributes (``MUNI`` / ``CD_MUN``, as ``sample_mapbiomas`` writes them),
and optionally the thermal-time lag inputs (``weather.field_tmean``, needs ERA5 silver
under the fields). Writes ``<out>/safrinha_estimates.csv``::

    POSTGRES_HOST=localhost uv run python -m pltdt_finder.safrinha_run \\
        --field-set GDM_GO_safrinha --seasons 2019 2026 --out /path/to/folder [--gdd]
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from pltdt_finder.io import load_field_mean_series
from pltdt_finder.safrinha import estimate_safrinha_sowing

_ATTRS_SQL = """
SELECT field_id, src_id, name, attrs->>'MUNI' AS municipio, attrs->>'CD_MUN' AS cd_mun,
       ST_Y(ST_Centroid(geom)) AS lat, ST_X(ST_Centroid(geom)) AS lon
FROM field_parcel WHERE field_set = %s ORDER BY field_id
"""


def field_attrs(field_set: str) -> pd.DataFrame:
    from src.db import load as db_load

    conn = db_load.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(_ATTRS_SQL, (field_set,))
            cols = [c.name for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def estimate_all(series: pd.DataFrame, seasons: list[int], tmean: dict | None = None,
                 **kw) -> pd.DataFrame:
    rows = []
    for fid, s in series.groupby("field_id"):
        for y in seasons:
            e = estimate_safrinha_sowing(s, int(fid), y,
                                         tmean=(tmean or {}).get(int(fid)), **kw)
            rows.append(asdict(e))
    return pd.DataFrame(rows)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--field-set", required=True)
    ap.add_argument("--seasons", type=int, nargs=2, required=True, help="harvest years, inclusive")
    ap.add_argument("--out", required=True)
    ap.add_argument("--gdd", action="store_true", help="thermal-time lag from ERA5 tmean")
    a = ap.parse_args()

    y0, y1 = a.seasons
    start, end = f"{y0 - 1}-10-01", f"{y1}-06-30"
    series = load_field_mean_series(a.field_set, start=start, end=end)
    if series.empty:
        raise SystemExit(f"no NDVI for field set {a.field_set!r}")
    tmean = None
    if a.gdd:
        from pltdt_finder.weather import field_tmean

        tmean = field_tmean(a.field_set, start, end)
    est = estimate_all(series, list(range(y0, y1 + 1)), tmean)
    est = field_attrs(a.field_set).merge(est, on="field_id", how="right")
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    est.to_csv(out / "safrinha_estimates.csv", index=False)
    ok = est[est.confident]
    print(f"{len(est)} field-seasons, {len(ok)} confident")
    print(est.groupby(["municipio", "status"]).size().unstack(fill_value=0).to_string())


if __name__ == "__main__":
    main()
