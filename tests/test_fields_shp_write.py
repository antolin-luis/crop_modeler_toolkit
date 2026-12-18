"""Round trip: what ``shp_write.write_polygons`` writes, ``shp`` / ``dbf`` read back."""

from __future__ import annotations

import pandas as pd

from src.fields import shp
from src.fields.load import build_rows
from src.fields.shp_write import write_polygons
from src.grid import dbf

COLS = [("ID", "N", 8, 0), ("NAME", "C", 40, 0), ("MUNI", "C", 40, 0), ("PSOY", "N", 6, 3)]


def test_round_trip(tmp_path):
    sq = [(-50.0, -17.0), (-49.999, -17.0), (-49.999, -17.001), (-50.0, -17.001)]
    sq2 = [(x + 0.01, y) for x, y in sq]
    recs = [{"ID": 1, "NAME": "a", "MUNI": "Rio Verde", "PSOY": 0.875},
            {"ID": 2, "NAME": "b", "MUNI": "Acreúna", "PSOY": 1.0}]
    p = write_polygons(tmp_path / "f.shp", [[sq], [sq2]], recs, COLS)
    shp.check_prj(p)
    shapes = shp.read_polygons(p)
    assert [s.index for s in shapes] == [0, 1]
    assert len(shapes[0].rings[0]) == 5                       # closed
    assert {round(x, 6) for x, _ in shapes[1].rings[0]} == {-49.99, -49.989}
    with dbf.open_table(p) as (header, fh):
        attrs = pd.concat(list(dbf.iter_chunks(fh, header)), ignore_index=True)
    assert header.n_records == 2
    assert list(attrs["MUNI"].str.strip()) == ["Rio Verde", "Acreúna"]
    assert list(attrs["PSOY"]) == [0.875, 1.0]
    rows = build_rows(attrs, shapes, "ID", "NAME")
    assert list(rows.src_id) == ["1", "2"]
    assert rows.wkt[0].startswith("MULTILINESTRING((")
