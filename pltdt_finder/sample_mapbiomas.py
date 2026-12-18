"""Sample soybean fields from MapBiomas inside a set of municipalities, as a field set.

There are no farm polygons for a regional question ("when is safrinha maize sown in Rio
Verde?"), so the fields are drawn: points inside pixels that MapBiomas maps as soybean
(class 39) in at least ``min_years`` of the reference years, kept away from field edges
(the 3x3 MapBiomas neighbourhood must be soybean too), stratified per municipality, at
least ``min_spacing_m`` apart. Each point becomes a ``size_m`` square polygon (60 m =
36 Sentinel-2 pixels) and the set is written as an ordinary WGS84 shapefile, so the NDVI
goes through the same ``s2_ndvi_fields`` DAG as real farms and the sowing estimate
through ``pltdt_finder.safrinha``.

Random points over the soybean mask are area-proportional, which is what a municipality-
level index wants: a sowing-date distribution weighted by planted area.

Runs on the host with the toolkit's Earth Engine project (``GEEClient``)::

    uv run python -m pltdt_finder.sample_mapbiomas \\
        --municipalities /path/municipios_go.geojson --per-muni 60 \\
        --out .localdata/fields/gdm_go/GDM_GO_safrinha.shp

The GeoJSON needs ``CD_MUN`` / ``NM_MUN`` properties and Polygon, MultiPolygon or closed
MultiLineString rings (what ``src/fields/shp.py`` hands back).
"""

from __future__ import annotations

import argparse
import json
import math
import unicodedata
from pathlib import Path

from src.fields.shp_write import write_polygons

MAPBIOMAS_C9 = ("projects/mapbiomas-public/assets/brazil/lulc/collection9/"
                "mapbiomas_collection90_integration_v1")
SOY = 39
COLUMNS = [("ID", "N", 8, 0), ("NAME", "C", 32, 0), ("MUNI", "C", 40, 0),
           ("CD_MUN", "C", 7, 0), ("NSOY", "N", 3, 0), ("LAT", "N", 12, 6),
           ("LON", "N", 12, 6)]
M_PER_DEG = 111_320.0


def square(lon: float, lat: float, size_m: float) -> list[tuple[float, float]]:
    """A ``size_m`` square centred on (lon, lat), as a closed lon/lat ring."""
    h = size_m / 2
    dlat = h / M_PER_DEG
    dlon = h / (M_PER_DEG * math.cos(math.radians(lat)))
    return [(lon - dlon, lat + dlat), (lon + dlon, lat + dlat), (lon + dlon, lat - dlat),
            (lon - dlon, lat - dlat), (lon - dlon, lat + dlat)]


def thin(points: list[dict], min_spacing_m: float) -> list[dict]:
    """Greedy: keep a point only if it is ``min_spacing_m`` from every point kept so far."""
    kept: list[dict] = []
    for p in points:
        ok = True
        for q in kept:
            dy = (p["lat"] - q["lat"]) * M_PER_DEG
            dx = (p["lon"] - q["lon"]) * M_PER_DEG * math.cos(math.radians(p["lat"]))
            if dx * dx + dy * dy < min_spacing_m ** 2:
                ok = False
                break
        if ok:
            kept.append(p)
    return kept


def short(name: str) -> str:
    """``Santa Helena de Goiás`` -> ``SANTA_HELENA_DE_GOIAS`` (ASCII, for ids and names)."""
    a = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return "_".join(a.upper().split())


def _rings(geom: dict) -> list[list[list[float]]]:
    t, c = geom["type"], geom["coordinates"]
    if t == "Polygon":
        return c
    if t == "MultiPolygon":
        return [r for poly in c for r in poly]
    if t == "MultiLineString":
        return c
    raise ValueError(f"unsupported geometry {t}")


def soy_mask(ee, asset: str, years: list[int], min_years: int):
    img = ee.Image(asset)
    stack = ee.Image.cat([img.select(f"classification_{y}").eq(SOY) for y in years])
    n = stack.reduce(ee.Reducer.sum()).rename("nsoy")
    stable = n.gte(min_years)
    interior = stable.focalMin(radius=1, kernelType="square", units="pixels")
    return n.addBands(interior.rename("soy")).updateMask(interior)


def sample_points(ee, mask, muni: dict, n: int, seed: int) -> list[dict]:
    rings = [ee.Geometry.LinearRing(r) for r in _rings(muni["geometry"])]
    region = ee.Geometry.Polygon([r.coordinates() for r in rings]) if len(rings) == 1 \
        else ee.Geometry.MultiPolygon([[r.coordinates()] for r in rings])
    fc = mask.stratifiedSample(numPoints=n, classBand="soy", region=region, scale=30,
                               seed=seed, geometries=True, classValues=[1], classPoints=[n])
    out = []
    for f in fc.getInfo()["features"]:
        lon, lat = f["geometry"]["coordinates"]
        out.append({"lon": lon, "lat": lat, "nsoy": int(f["properties"]["nsoy"])})
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--municipalities", required=True, help="GeoJSON with CD_MUN / NM_MUN")
    ap.add_argument("--out", required=True, help="output .shp path")
    ap.add_argument("--per-muni", type=int, default=60)
    ap.add_argument("--oversample", type=float, default=4.0,
                    help="points drawn per point kept, to survive the spacing filter")
    ap.add_argument("--min-spacing-m", type=float, default=800)
    ap.add_argument("--size-m", type=float, default=60)
    ap.add_argument("--asset", default=MAPBIOMAS_C9)
    ap.add_argument("--years", type=int, nargs=2, default=[2016, 2023],
                    help="MapBiomas reference years, inclusive")
    ap.add_argument("--min-years", type=int, default=7)
    ap.add_argument("--seed", type=int, default=2026)
    a = ap.parse_args()

    import ee

    from src.gee.client import GEEClient

    GEEClient()
    years = list(range(a.years[0], a.years[1] + 1))
    mask = soy_mask(ee, a.asset, years, a.min_years)
    munis = json.loads(Path(a.municipalities).read_text())["features"]

    shapes, records, fid = [], [], 1
    for m in munis:
        props = m["properties"]
        pts = sample_points(ee, mask, m, int(a.per_muni * a.oversample), a.seed)
        kept = thin(pts, a.min_spacing_m)[: a.per_muni]
        print(f"{props['NM_MUN']}: {len(pts)} drawn, {len(kept)} kept", flush=True)
        for k, p in enumerate(kept, start=1):
            shapes.append([square(p["lon"], p["lat"], a.size_m)])
            records.append({"ID": fid, "NAME": f"{short(props['NM_MUN'])[:24]}_{k:03d}",
                            "MUNI": props["NM_MUN"], "CD_MUN": props["CD_MUN"],
                            "NSOY": p["nsoy"], "LAT": p["lat"], "LON": p["lon"]})
            fid += 1
    path = write_polygons(a.out, shapes, records, COLUMNS)
    Path(path).with_suffix(".json").write_text(json.dumps(
        {"asset": a.asset, "years": years, "min_years": a.min_years, "per_muni": a.per_muni,
         "min_spacing_m": a.min_spacing_m, "size_m": a.size_m, "seed": a.seed,
         "n_fields": len(records)}, indent=1))
    print(f"wrote {len(records)} fields to {path}")


if __name__ == "__main__":
    main()
