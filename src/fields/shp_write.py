"""Minimal polygon shapefile writer — the counterpart of ``shp.read_polygons``.

Same trade as the reader: no GDAL in the Airflow image. Writes ``.shp``, ``.shx``, ``.dbf``
(dBase III, ``C`` and ``N`` columns only) and a WGS84 ``.prj``, which is everything
``load.load_fields`` reads. Used to stage sampled fields (e.g. ``pltdt_finder.sample_mapbiomas``)
as an ordinary field set, so they go through the same ``s2_ndvi_fields`` DAG as real farms.
"""

from __future__ import annotations

import datetime as dt
import struct
from pathlib import Path

Ring = list[tuple[float, float]]

_FILE_CODE = 9994
_VERSION = 1000
_POLYGON = 5
WGS84_PRJ = (
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,'
    '298.257223563]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]'
)


def _bbox(rings: list[Ring]) -> tuple[float, float, float, float]:
    xs = [x for r in rings for x, _ in r]
    ys = [y for r in rings for _, y in r]
    return min(xs), min(ys), max(xs), max(ys)


def _close(ring: Ring) -> Ring:
    return ring if ring[0] == ring[-1] else [*ring, ring[0]]


def _clockwise(ring: Ring) -> Ring:
    """ESRI outer rings are clockwise; flip a counter-clockwise one."""
    area2 = sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(ring, ring[1:]))
    return ring[::-1] if area2 > 0 else ring


def _record(rings: list[Ring]) -> bytes:
    pts = [p for r in rings for p in r]
    parts, k = [], 0
    for r in rings:
        parts.append(k)
        k += len(r)
    body = struct.pack("<i4d2i", _POLYGON, *_bbox(rings), len(rings), len(pts))
    body += struct.pack(f"<{len(parts)}i", *parts)
    body += struct.pack(f"<{2 * len(pts)}d", *[c for p in pts for c in p])
    return body


def _header(file_words: int, bbox) -> bytes:
    return (struct.pack(">i5ii", _FILE_CODE, 0, 0, 0, 0, 0, file_words)
            + struct.pack("<ii", _VERSION, _POLYGON)
            + struct.pack("<4d", *bbox) + struct.pack("<4d", 0, 0, 0, 0))


def _dbf(records: list[dict], columns: list[tuple[str, str, int, int]]) -> bytes:
    """``columns``: (name, 'C'|'N', length, decimals)."""
    today = dt.date.today()
    rec_len = 1 + sum(c[2] for c in columns)
    hdr_len = 32 + 32 * len(columns) + 1
    out = bytearray(struct.pack("<B3BIHH20x", 3, today.year - 1900, today.month, today.day,
                                len(records), hdr_len, rec_len))
    for name, typ, length, dec in columns:
        if len(name) > 10:
            raise ValueError(f"DBF column name {name!r} is longer than 10 characters")
        out += struct.pack("<11sc4xBB14x", name.encode("ascii"), typ.encode(), length, dec)
    out += b"\x0d"
    for rec in records:
        out += b" "
        for name, typ, length, dec in columns:
            v = rec.get(name)
            if typ == "N":
                s = "" if v is None else (f"{v:.{dec}f}" if dec else str(int(v)))
                cell = s.rjust(length).encode("ascii")
            else:
                cell = ("" if v is None else str(v)).encode("latin-1", "replace").ljust(length)
            if len(cell) > length:
                raise ValueError(f"value {v!r} does not fit DBF column {name} ({length})")
            out += cell
    out += b"\x1a"
    return bytes(out)


def write_polygons(path: str | Path, shapes: list[list[Ring]], records: list[dict],
                   columns: list[tuple[str, str, int, int]]) -> Path:
    """Write ``path`` (.shp) plus .shx/.dbf/.prj. ``shapes[i]`` pairs with ``records[i]``."""
    if len(shapes) != len(records):
        raise ValueError("one attribute record per shape")
    path = Path(path).with_suffix(".shp")
    path.parent.mkdir(parents=True, exist_ok=True)
    shapes = [[_clockwise(_close(r)) for r in rings] for rings in shapes]
    all_rings = [r for s in shapes for r in s]
    bbox = _bbox(all_rings)

    shp_body, shx_body, offset = bytearray(), bytearray(), 50          # 16-bit words
    for i, rings in enumerate(shapes, start=1):
        content = _record(rings)
        words = len(content) // 2
        shp_body += struct.pack(">ii", i, words) + content
        shx_body += struct.pack(">ii", offset, words)
        offset += 4 + words
    path.write_bytes(_header(50 + len(shp_body) // 2, bbox) + shp_body)
    path.with_suffix(".shx").write_bytes(_header(50 + len(shx_body) // 2, bbox) + shx_body)
    path.with_suffix(".dbf").write_bytes(_dbf(records, columns))
    path.with_suffix(".prj").write_text(WGS84_PRJ)
    return path
