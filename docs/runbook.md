# Runbook — from empty machine to queryable climate data

End-to-end operating guide for roadmap Steps 1–4: bring the stack up, build the grid,
download bronze, transform to silver, then inspect the result in DBeaver or from Python.

Per-step design rationale lives in the step docs (`docs/step2_grid_build.md`,
`step3_bronze_download.md`, `step3b_bronze_download_gee.md`, `step4_silver_transform.md`);
the authoritative spec is [PLANNING.md](../PLANNING.md). This document is the *how to run
it* companion — it assumes the design and tells you which buttons to press.

---

## 0. Prerequisites

| Need | Why |
|---|---|
| Docker + Docker Compose | runs PostGIS and Airflow |
| [uv](https://docs.astral.sh/uv/) | Python deps and host-side scripts (never pip/poetry) |
| A CDS account **or** a GEE project | one bronze backend is enough — see below |
| ~1 GB disk per (region-year × 7 vars) | bronze Parquet; Uruguay 47 yr ≈ 343 MB |

**Which bronze backend?** Both write identical Parquet and are interchangeable
(verified: identical `child_id` sets and values to float32 precision).

- **CDS** — no cloud setup, but slow: a MARS-tape queue, ~17 min for one variable-year
  over a small extent. Fine for a few years; painful for a 47-year backfill.
- **GEE** — aggregates hourly→daily server-side and is dramatically faster, but needs a
  one-off Google Cloud + GCS setup (`docs/gee_setup.md`). ~2.45 EECU-h per LatAm-year of
  all 7 variables, inside the free noncommercial quota.

### Configure

```bash
cp .env.example .env
```

Edit at minimum `POSTGRES_PASSWORD`, and `CDS_KEY` (format `uid:api-key`) if using CDS.
`.env` is git-ignored and is the single place configuration lives (PLANNING.md §13).
For GEE also set `GEE_PROJECT`, `GEE_SERVICE_ACCOUNT_FILE`, `GEE_GCS_BUCKET`, and
`GEE_TZ_ASSET` (the per-cell timezone zones — build it once, §6 of the GEE guide) — follow
`docs/gee_setup.md` first.

```bash
uv sync                        # Python deps
uv run pytest tests/ -q        # everything offline; expect all green
uv run ruff check src tests
```

---

## 1. Bring up the stack

```bash
docker compose up -d           # first run also builds the Airflow image (slow, arm64-native)
docker compose ps              # postgres healthy; airflow-init exited 0; scheduler + webserver up
```

This starts:

| Service | Purpose | Address |
|---|---|---|
| `postgres` | PostGIS 16 — silver layer **and** Airflow's own metadata DB | `localhost:5432` |
| `airflow-webserver` | UI | <http://localhost:8080> (`admin` / `admin`) |
| `airflow-scheduler` | runs the DAGs | — |
| `airflow-init` | one-shot: DB migrate, admin user, creates `cds_pool` and `gee_pool` | exits 0 |

Confirm all five DAGs parse with no import errors:

```bash
docker compose run --rm airflow-scheduler airflow dags list
# grid_build, download_bronze, download_bronze_gee, transform_silver, update
```

> On a Raspberry Pi target, `./.localdata` is bind-mounted to `/data` in the containers.
> On the real hardware point that at the SSD mount instead.

---

## 2. The grid (Step 2) — usually nothing to do

`era5_land_base_grid` is the global static grid: 1,038,240 cells, one row per 0.25° cell,
with `lat`/`lon`/`is_land`/`elevation`/`t_zone`/`geom` (`t_zone` = per-cell standard UTC
offset in minutes, the local-day definition, §5.3). It ships as a seed
(`seeds/era5_land_base_grid.sql.gz`) and **restores automatically on a fresh Postgres
volume** — `./seeds` is mounted into `/docker-entrypoint-initdb.d`, which Postgres runs
exactly once at initdb.

### Verify it (do this before the first silver load)

```sql
SELECT count(*), count(elevation), count(t_zone) FROM era5_land_base_grid;  -- 1038240 x3
SELECT parent_id FROM era5_land_base_grid WHERE child_id = 'EU9K';   -- expect 0XKE
```

That second query is a **block-size check**, and it matters. `parent_id` is a pure function
of `child_id` *given* the block size `b`, and `b` is immutable for the life of the database
(§6.3). Everything here uses `b = 4`. If the query returns anything other than `0XKE`, the
table was built with a different `b` than bronze, the silver join finds no cells, and
**every `et0` silently loads as NULL**.

Repair by restoring the shipped seed (the authoritative artifact):

```bash
docker exec -i crop_modeler_toolkit-postgres-1 \
  psql -U era5 -d era5 -c 'DROP TABLE era5_land_base_grid CASCADE;'
zcat seeds/era5_land_base_grid.sql.gz | \
  docker exec -i crop_modeler_toolkit-postgres-1 psql -U era5 -d era5
```

Only a maintainer regenerating the seed needs the `grid_build` DAG; it requires the two
static `.nc` inputs and is not part of normal operation.

### 2.1 Soil profiles (Step 6) — optional, one-off

Only if you want DSSAT soil profiles alongside the weather. `soil_profile_points` holds
1,984,797 global 5 arc-min points, each carrying a DSSAT `ID_SOIL`, and `soil_era5_map`
pairs every 0.25° cell with the profile nearest its centre. Independent of bronze and
silver — it needs nothing but the grid above.

The source archive must live under `$DATA_DIR/bronze/static/`; that directory is owned by
the `airflow` uid, so copy it in through the container rather than with `cp`:

```bash
docker compose cp Point5m_SoilGrids-for-DSSAT-10km_v1.shp.zip \
  airflow-scheduler:/data/bronze/static/
```

Then trigger `soil_grid_build` (default params, nothing to pass). Roughly 100 s end to end
on a Pi 5. The `validate` task prints the load report; `orphan_points` must be 0.

```sql
SELECT count(*) FROM soil_profile_points;                        -- 1984797
SELECT count(DISTINCT child_id) FROM soil_era5_map;              -- 236764

-- the join it exists for: a weather cell and its DSSAT soil profile
SELECT m.child_id, m.soil_id, g.lat, g.lon
FROM soil_era5_map m JOIN era5_land_base_grid g USING (child_id)
WHERE m.is_nearest AND g.is_land LIMIT 10;
```

`soil_id` is a profile ID (`ISO2` + zero-padded `CELL5M`), not a filename — it goes in a
FILEX's `ID_SOIL`. The `.SOL` files themselves are not ingested; see
`docs/step6_soil_intake.md`.

#### Coordinates in, `soil_id` out

The `soil_grid_build` DAG installs these functions itself (its `install_helpers` task), so
after a successful run they are already there — nothing to import. If you drop or edit one,
clear and rerun that single task, or import `src/db/soil_helpers.sql` by hand (same
procedure as `sql/wth_helpers.sql`, §5).

```sql
SELECT * FROM soil_id_at(-34.9, -56.2);          -- UY06472845, dist_km 0
SELECT * FROM soil_id_at(-34.95, -56.05);        -- offshore: nearest, dist_km 6.91
SELECT * FROM soil_profile_at(-34.95, -56.05);   -- exact only: 0 rows

-- weather and soil for one site in one query
SELECT s.soil_id, g.lat, g.lon, g.elevation, g.t_zone
FROM soil_id_at(-34.9, -56.2) s JOIN era5_land_base_grid g USING (child_id);
```

From Python or the shell:

```python
from src.db.soil_query import profile_at, profiles_at
profile_at(-34.9, -56.2).soil_id            # 'UY06472845'
profiles_at([(-34.9, -56.2), (-10.2, -48.3)])   # whole batch, one query
```

```bash
docker compose exec airflow-scheduler python -m src.db.soil_query --lat -34.9 --lon -56.2
```

The lookup is a primary-key read (the 5 arc-min cell id is arithmetic from the
coordinates), so it costs one row. The layer is land-only: a coordinate on water misses its
cell and falls back to the nearest profile within `max_km` (default 25), reporting
`dist_km` so you can tell an exact hit from a substitute. Pass `nearest=False` /
`soil_profile_at` if you would rather get nothing than a neighbour.

---

## 3. Bronze download (Step 3)

One Parquet per variable per year under `/data/bronze/<var>/<var>_<year>.parquet`, holding
**raw ERA5 values** (Kelvin, metres, J/m²) — conversions are Step 4's job.

Both DAGs share these parameters:

| Param | Meaning |
|---|---|
| `extent` | `[S, W, N, E]` in −180/180, snapped to 0.25° |
| `start_year` / `end_year` | inclusive |
| `variables` | subset of the 7: `tmax tmin precip srad wind_u wind_v tdew` |

**Timezone differs by backend:**

- **GEE (`download_bronze_gee`) has no `timezone` param.** The local-day 24 h window is
  **per-cell**: it derives one reduction zone per UTC offset present in the extent from the
  tz-polygon asset (`GEE_TZ_ASSET`), which matches each cell's `era5_land_base_grid.t_zone`
  (§5.3). A multi-country extent is therefore correct in one run. (One-time setup:
  `scripts/build_tz_asset.py` → see step 3b doc.)
- **CDS (`download_bronze`) keeps a single `timezone`** applied to the whole extent —
  correct only for a single-timezone extent; split a multi-tz extent into one run per zone.

GEE adds `land_only` (default `True`, clips to land via LSIB), `chunk_days`
(default 30 — lower it if the Pi runs short on memory), and the chunking params:

| Param | Default | Meaning |
|---|---|---|
| `chunk_parents` | `400` | Parents per export chunk — 400 is a 20°×20° block. `0` exports the whole extent in one task. Must be a perfect square. |
| `max_attempts` | `2` | EE restarts tolerated before the export is abandoned |
| `skip_over_ceiling` | `true` | Fail the plan rather than submit an export the grid predicts will be restarted |

See §3.1 below before running anything larger than a country.

### Trigger it

> **GEE prerequisite:** `GEE_TZ_ASSET` must be set and the timezone asset built once —
> `download_bronze_gee` raises `GEE_TZ_ASSET is unset` otherwise. See `docs/gee_setup.md` §6.

In the UI: DAG → **Trigger DAG w/ config** → paste the JSON. Or from the CLI:

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger download_bronze_gee \
  -c '{"extent":[-35,-58,-30,-53],"start_year":2020,"end_year":2020}'
```

For the CDS backend use `download_bronze` and add `"timezone":"UTC-03:00"`.

> **Always pass an extent.** The default is the whole globe. A global backfill is not
> what you want as a first run.

CDS tasks are mapped one per `(year, variable)`; GEE tasks one per `(year, variable, chunk)`.
Both bind to a pool so neither service gets hammered — `cds_pool` at **2**, `gee_pool` at
**4** (measured: four in-flight exports are a net 2.64× over serial; 8 buys only 3.10× for
double the load, and EE throttles to ~4.4 running regardless).

Both DAGs are **idempotent** via a shared manifest — a `(variable, year)` completed by
*either* backend is skipped on re-run, and a chunked run skips per chunk.

### Check the result

```bash
ls -la .localdata/bronze/tmax/
uv run python -c "
import pandas as pd; d = pd.read_parquet('.localdata/bronze/tmax/tmax_2020.parquet')
print(d.shape); print(d.head()); print(d.date.nunique(), 'days,', d.child_id.nunique(), 'cells')"
```

Expect `child_id, parent_id, date, value`, one row per cell per day, values in Kelvin
(~250–320 for `tmax`). A land-clipped Uruguay year is 412 cells × 366 days = 150,792 rows.

### 3.1 Chunked backfill (extents bigger than a country)

**One export of a whole year over a continental extent does not complete.** EE restarts the
task (`attempt` 2, 3) until something cancels it — measured twice over Brazil, the second
time under an attempt cap that cut the loss at 55 minutes. The predictor is
`land_cells × zones`: every export at or below **58,554** completed on the first attempt; the
whole-Brazil extent at ~90,748 never did. Both terms come from `era5_land_base_grid`, so the
plan refuses a doomed export before EE is called.

`chunk_parents=400` (the default) splits the extent into 20°×20° blocks, one export each,
4.9× under that ceiling. Ocean-only blocks are dropped.

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger download_bronze_gee \
  -c '{"extent":[-34,-74,5.5,-34.75],"start_year":2020,"end_year":2020,
       "chunk_parents":400,"data_root":"/data/br"}'
```

**Trigger in year windows.** Airflow refuses to expand a mapped task beyond
`core.max_map_length` (default 1024). Brazil at 400 parents is 8 chunks, so a full
1950–2026 × 7-variable backfill is 4,312 tasks — the `plan` task fails naming the window
that would fit (18 years, at 56 tasks per year). Windowing is what you want anyway:
**778 EECU-h for Brazil alone is 78% of one month's Contributor quota**, so the backfill has
to be spread across months regardless.

**Reading the result.** Each chunk writes `<var>/<var>_<year>__<chunk_id>.parquet` and one
record in `<bronze>/_gee_metrics.jsonl`. The field to watch is `attempts`:

```bash
uv run python -c "
import json
for line in open('.localdata/br/bronze/_gee_metrics.jsonl'):
    r = json.loads(line)
    if (r.get('attempts') or 1) > 1 or r.get('error'):
        print(r['chunk_id'], r.get('attempts'), r.get('n_zones'), r.get('error'))"
```

`attempts=1` everywhere is a healthy run. Anything higher means that chunk is at the edge of
what one EE task can do.

**When a chunk trips the ceiling.** The `plan` task fails naming the worst chunk and its
`cell_zones`. Drop `chunk_parents` to the next size down for that extent — **225, then
100** — and re-trigger. Do not raise `max_attempts`, and do not use the probe's `--force`:
both just spend more quota arriving at the same failure. The ceiling is also
**band-count-specific** (measured at 366 daily bands), so a future 16-band GFS or 36-band
NDVI export needs its own probe run, not this number.

**The chunk boxes overhang the extent, on purpose.** Chunks are canonical grid blocks, not
clipped to the request — that is what keeps `chunk_id` a pure function of position so a later,
differently-shaped run can skip work already done. A chunked backfill therefore covers
slightly more ground than `extent` asked for, and those extra land cells reach silver. Not a
bug: they are grid-aligned, land-only, and upserted like any other cell.

**Resuming.** Interrupt and re-trigger the same conf: chunks already marked short-circuit on
the manifest with no export submitted. The `rollup` task closes a `(variable, year)` in the
manifest once all of its chunks are marked, and logs which are still missing otherwise.

**Resizing the pool on an already-running stack.** `airflow pools set` overwrites, so
`airflow-init` does resize `gee_pool` 2 → 4 — but only when it re-runs. A stack that is
already up keeps the old size until then. To apply it without a restart:

```bash
docker compose run --rm airflow-scheduler airflow pools set gee_pool 4 "GEE export cap"
```

Or Admin → Pools in the UI.

### 3.2 Small extents: packed exports (automatic)

An export costs about the same whatever its area, because the expensive part is reading a
year of hourly ERA5. The measured median is 110 EECU-s per export at 4 cells, and 113 at
9,968 cells. Each export also waits in EE's queue (median 71–181 s). For a farm-sized
extent, one task per `(variable, year)` therefore spends most of its time on overhead:
1950–2026 is 539 exports, about 8 hours even for 4 cells.

With `chunk_parents: 0` and `pack_variables: true` (the default), the plan packs up to
`pack_max_variables` (default 3) variables into one export per year: 7 variables become 3
exports, so 231 for 1950–2026. Packing only applies when
`land_cells × zones × group_size <= 58,554`, the measured cell ceiling with the band count
scaled up. A large country falls back to one task per variable automatically. The plan
log prints the decision:

```
pack_variables: 4 land cells x 1 zones x 3 variables = 12 vs ceiling 58554 -> 3 export(s) per year [['tmax', 'tmin', 'precip'], ['srad', 'wind_u'], ['wind_v', 'tdew']]
```

The bronze files and manifest marks are exactly what the per-variable path writes, so
`transform_silver` needs no change. A packed export also costs less EECU than the same
variables exported separately. Measured on 2025: 0.050 EECU-h for 3 variables, against
~0.09 exported separately.

**Why the cap is 3.** EE limits how much work one task can do. On 2025 (4 cells), 3
variables × 365 days ran on the first attempt, while 4 and 7 were restarted about 13
minutes into each attempt until aborted. A group that EE keeps restarting past `max_attempts`
(default 2, the same tolerance the per-variable path gets) is split in half inside the same
task, down to one variable if needed. A single restart is not enough to trigger a split:
EE occasionally restarts exports that are not too big. A cap that is too high therefore
costs some restarts, not a failed task. Lower `pack_max_variables` rather than raising it.

---

## 4. Silver transform (Step 4)

Merges the 7 bronze Parquets wide, converts units, derives `wind` / `rh` / `et0`, runs QA,
and upserts into `wth_base`. Entirely offline — no CDS, no GEE, no quota.

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger transform_silver -c '{"start_year":2020,"end_year":2020}'
```

| Param | Default | Notes |
|---|---|---|
| `start_year` / `end_year` | 2020 | one mapped task per year |
| `variables` | all 7 | must match what bronze holds |
| `parent_batch_size` | 8 | parents per commit — the memory lever; lower it if RAM is tight |
| `preliminary_months` | 3 | ERA5T rolling window (§11.3) |
| `final_cutoff` | `""` | ISO date; blank = derive from `preliminary_months` |

A year with no bronze files is skipped with a log line, not a failure. Re-running a year is
safe: the upsert replaces the same `(parent_id, child_id, date)` rows and bumps
`ingested_at`.

---

### Backfilling the rest of the years

Bronze already on disk needs no re-download — the transform is a local, offline job. To
load every year you have:

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger transform_silver -c '{"start_year":1980,"end_year":2026}'
```

That maps one task per year (47 tasks). The DAG pins `max_active_tasks=3`, so at most
three run at once — deliberately, see below. A year takes ~9 s, so the whole backfill is
about 3 minutes.

**Three knobs, only one of which you tune at runtime:**

| Knob | Where | Controls | Measured on the Pi 5 |
|---|---|---|---|
| `silver_pool` slots | **Admin → Pools** (live, no restart) | how many **year tasks** run at once | ~220 MB RSS per task, mostly the fixed pandas/pyarrow import cost |
| `max_active_tasks` | DAG attribute, code only | same thing, as a backstop if the pool is deleted | — |
| `parent_batch_size` | trigger config (`params`) | how much data **one task** holds at a time | 5.4 MB per batch for Uruguay at the default 8 |

Note the split: `params` are per-run inputs and show up in *Trigger DAG w/ config*;
`max_active_tasks` is a DAG attribute and does **not**. That is why concurrency is bound to
a pool — pool slots are the only one of the three you can change from the UI while a
backfill is running.

For a small extent, task concurrency is the only thing that matters: Airflow's default of
16 concurrent tasks is ~5–7 GB and will thrash an 8 GB Pi into a hard freeze. Lowering
`parent_batch_size` would not have saved you — it governs the 5 MB, not the 220 MB.

`parent_batch_size` becomes the real lever at continental scale: LatAm is ~30,000 cells,
so one batch is ~130× the Uruguay figure — hundreds of MB per task. Lower it to 2–4 there.

Also check your swap: an 8 GB Pi shipping with a 200 MB swap file has no headroom to page
out under pressure, so a memory spike freezes the machine instead of cleanly failing one
task. 2 GB (`/etc/dphys-swapfile`, `CONF_SWAPSIZE=2048`) is a saner floor.

Re-running a year that is already loaded is **safe and expected**: the upsert replaces the
same `(parent_id, child_id, date)` rows and bumps `ingested_at`. There is no need to clear
anything first.

> **A repaired cell-day is also never re-quarantined.** The same re-transform recomputes
> the failing `et0` from the same corrupt bronze, so `record_failures` would file 638
> cell-days that are sitting in `wth_base`, repaired and untouched by that run — a
> quarantine entry contradicting the row it points at. It purges those on the way in
> (`wth_base.imputed > 0`); the unrepaired-source debt stays visible in `wth_data_issues`
> as `refetch_pending`, which is where it belongs.
>
> **Repaired values are the one exception, and they are protected.** Bronze stays corrupt
> after a field repair (§4b) — only silver was fixed — so a plain overwrite would put the
> bad value back and clear the flag, silently. `upsert_wide` guards each column with its own
> `wth_base.imputed` bit, so a re-transform of 1981/1987/1998 leaves the repaired columns
> and their flags alone and rewrites everything else. When a clean re-fetch finally arrives,
> clear the flag first — that is the deliberate act that lets real data land:
>
> ```python
> from src.db import issues
> issues.clear_imputed(conn, "tmin", date(1987, 1, 26), parents=[...])  # then re-transform
> ```

### Adding a new region (e.g. Honduras) — read this first

Bronze files are keyed `<variable>_<year>.parquet` with **no region in the name**, and the
download manifest records `variable:year` with **no extent**. Two consequences:

1. **A new-region download over years you already have is silently skipped.** The manifest
   says `tmax:2020` is done, so the DAG returns the existing file and downloads nothing.
2. **If you force it, the new region overwrites the old.** The writer does
   `os.replace(tmp, out_path)` — a whole-file replace, never an append. Honduras data would
   destroy the Uruguay data in that file.

So the answer to "append or overwrite?" is: *neither by default — it no-ops; and overwrite
if you defeat the manifest.* Keep each region in its **own bronze root**, selected per run
by the `data_root` param — no `.env` edit, no container restart:

```bash
# Honduras -> /data/hn (i.e. ./.localdata/hn/bronze); Uruguay stays on the default /data.
# No timezone param on GEE — Honduras cells get UTC-6 from their grid t_zone automatically.
docker compose run --rm airflow-scheduler airflow dags trigger download_bronze_gee \
  -c '{"extent":[12.9,-89.4,16.6,-83.1],"start_year":1980,"end_year":2026,"data_root":"/data/hn"}'

docker compose run --rm airflow-scheduler airflow dags trigger transform_silver \
  -c '{"start_year":1980,"end_year":2026,"data_root":"/data/hn"}'
```

`data_root` defaults to blank, which means "use the env `DATA_DIR`" — so every Uruguay
command you already run is unchanged. Each root carries its own `bronze/` tree and its own
manifest, so regions never collide or silently skip each other.

**The download and transform of one region must pass the *same* `data_root`.** The
transform reads whatever root you give it; point it at the wrong one and it reports "no
bronze parquet" for years it cannot see. Finish a region end-to-end with a consistent
`data_root` before moving on.

**Silver needs no such separation.** `wth_base` is global and keyed by cell, so both
regions coexist in one table and one query API — Honduras cells simply land in their own
`parent_id` partitions.

**Local-day offset is per cell, on the grid.** `date` in `wth_base` is a *local* calendar
day, and the offset that defined it (Honduras UTC−6, Uruguay UTC−3) lives on
`era5_land_base_grid.t_zone` — assigned once from the political tz shapefile at seed time and
applied at GEE reduction. No transform param, no separate table: GEE reduces each cell over
its own 24 h window, and `fetch_series` returns the offset as a column via a grid join. A
mixed-region database is unambiguous with **nothing to pass** — a single multi-country run is
already correct.

```sql
-- which offsets are present, and how many cells each
SELECT t_zone, count(*) FROM era5_land_base_grid WHERE is_land GROUP BY 1 ORDER BY 1;
```

> **Still open.** The manifest key is `variable:year` with no region, so a *new* extent over
> years you already downloaded is skipped as "done". `data_root` sidesteps it by giving each
> region its own manifest file — keep using separate roots until region is baked into the
> key itself.

---

## 4b. Field QA scan and repair (Step 4b)

Row-level QA (`qa.CHECKS`) validates one row against physics. It cannot see a field that is
*uniformly* wrong: on 1987-01-26 every cell in the archive carried the identical `tmin`, and
every value was individually plausible. `qa_scan` finds that class of defect; `repair_silver`
fixes it. Both are offline — no CDS, no GEE, no quota.

**Detection is automatic, and so is the first repair.** `transform_silver` runs the scan as
its own task (`field_qa_scan`), records findings, and then — via `collect_repairs` →
`auto_repair` — triggers `repair_silver` for any issue still at status `detected`:

```
plan → field_qa_scan (per year) → transform (per year) → collect_repairs → auto_repair
```

The scan is first (it reads bronze); the repair is last (it rewrites `wth_base` rows that
do not exist until the year is loaded). Two guards keep this from running away:

- **Only `detected` fires.** `refetch_pending`, `imputed`, `accepted_source_defect` and
  `false_positive` are decisions already made, so the same incident is never re-repaired —
  otherwise every transform would re-estimate an estimate from its own output.
- **`auto_repair: false`** turns it off entirely; **`auto_repair_dry_run: true`** fires the
  repair DAG in dry-run mode, which logs the diff and writes nothing.

> **This is a deliberate departure from D5**, which argued repair must always be a human
> decision — silent imputation is how an upstream defect stops being visible. What keeps it
> honest here: every filled value carries its `imputed` bit and a `wth_imputation_log` row
> with the original, the issue lands on `refetch_pending` rather than resolved, and the
> repair still runs as its own DAG run with its own logs. The defect stays on the books;
> only the first response is automatic.

### Step 1 — scan

Also applies the new DDL (`wth_base.imputed`, `wth_data_issues`, `wth_imputation_log`) via
`ensure_schema`, so there is no separate migration step. The `ALTER TABLE` is metadata-only
on PG 16 — instant, even at 172M rows.

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger qa_scan
```

| Param | Default | Notes |
|---|---|---|
| `start_year` / `end_year` | 1981 / 2026 | one mapped task per **variable**, each covering the range |
| `variables` | all 7 | from the download contract — CHIRPS under `bronze/` is out of scope |
| `record` | `true` | `false` = log findings without touching the registry |

Takes ~40 min over the full archive (973 files, two columns each). Then read the registry:

```sql
SELECT issue_id, variable, date, detector, cells, status,
       detail->>'min' AS min_value
FROM wth_data_issues ORDER BY variable, date;
```

Expected on the current archive — **exactly three**, no more:

| variable | date | cells | value |
|---|---|---|---|
| `precip` | 1998-05-19 | 412 | 19.0 mm |
| `tmin` | 1981-08-11 | 412 | −7.71 °C |
| `tmin` | 1987-01-26 | 9,842 | −5.49 °C |

A fourth `precip` row means the magnitude gate regressed; a CHIRPS row means the variable
scoping did.

> **The scan reads bronze, so it cannot see every silver defect.** 341 of silver's 10,183
> cells have no bronze source (they predate the LatAm backfill and come from the legacy
> archive). A defect confined to those cells — as `tmin` 1987-01-25 turned out to be — never
> appears in a `qa_scan` result and has to be registered by hand against `wth_base`. Check
> for that class with a query over silver, not with the scan:
>
> ```sql
> SELECT date, tmin, count(*) FROM wth_base
> WHERE date BETWEEN '1987-01-20' AND '1987-01-31'
> GROUP BY 1,2 HAVING count(*) > 100 ORDER BY 3 DESC;
> ```

### Step 2 — dry run

`dry_run` is the default, so this writes nothing. It prints the before/after diff per batch.

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger repair_silver -c '{"issue_id": 3}'
```

Read the `apply` task log and check the `new_value` column looks like weather — for
1987-01-26 the flanking days sit at 21–22 °C, so anything near −5 means the repair did not
take.

| Param | Default | Notes |
|---|---|---|
| `issue_id` | `""` | from `wth_data_issues`; or give `variable` + `date` instead |
| `method` | `auto` | walks that variable's ladder (`repair.LADDER`) |
| `seed` | 0 | analog-day draw — the same seed reproduces the same donor day |
| `dry_run` | `true` | **set `false` to actually write** |
| `recompute_only` | `false` | skip the ladder, only re-derive `rh`/`et0` for cell-days already repaired — for issues repaired before the recompute existed. A plain re-run cannot do it: the ladder scopes a `constant_field` incident by its corrupt value, which is exactly what the repair removed, so it finds no targets. The parent list comes from `wth_imputation_log` instead |
| `parent_batch_size` | 64 | parents per batch. Do not raise it much further — the write is a partition-pruned `UPDATE`, and a batch spanning too many parents starts to look like a table scan to the planner |

### Step 3 — apply

```bash
docker compose run --rm airflow-scheduler \
  airflow dags trigger repair_silver -c '{"issue_id": 3, "dry_run": false}'
```

Per issue this writes the repaired values **one column at a time** (never `upsert_wide`,
which would null out the other seven variables), sets the `imputed` bit, writes a
`wth_imputation_log` row holding the **original** value, reinstates that date's quarantined
cell-days from `wth_qa_failures`, re-derives `rh` and `et0`, and moves the registry row to
`refetch_pending`.

**`rh` and `et0` are recomputed, not left alone.** Tetens takes `(tmax+tmin)/2`, so a
corrupt −5.49 °C `tmin` deflates `es(tmean)` and *inflates* `rh` — some of it clipping at
100 — and drags `et0` with it. Repairing `tmin` without re-deriving them leaves a row whose
temperature is right and whose humidity and evaporative demand still describe the defect,
which is the hardest kind of wrong to notice. The recompute runs in the same transaction,
goes through `merge.add_derived` (the same code path the transform uses), sets bits 64/128,
and logs each value as `derived_from(<variable>)`. It is skipped for `precip`, which feeds
neither formula.

**The registry lands on `refetch_pending`, not `imputed`.** Every rung implemented today is
an estimate, and `imputed` counts as resolved — the issue would vanish from
`issues.fetch_open()` and the owed re-fetch would survive only as a log line. Reserve
`imputed` for a repair with nothing outstanding. Standing check for open debt:

```sql
SELECT issue_id, variable, date, status, resolution FROM wth_data_issues
WHERE status NOT IN ('refetched','imputed','accepted_source_defect','false_positive');
```

Repeat for the second `tmin` issue. **Leave the `precip` one for last and decide it by
inspection** — 19 mm uniform is clearly wrong, but whether the real day was wet or dry needs
a source this project has not wired yet (CHIRPS, on the `chirps-fine-grid` branch). Mark it
`accepted_source_defect` rather than guessing:

```sql
UPDATE wth_data_issues SET status = 'accepted_source_defect',
       resolution = 'no independent source available; left as-is', resolved_at = now()
WHERE issue_id = 1;
```

### Verify

```sql
-- distinct values back in the flanking-day range, not 1
SELECT date, count(*) rows, count(DISTINCT tmin) distinct_tmin, min(tmin)
FROM wth_base WHERE date IN ('1987-01-25','1987-01-26','1987-01-27',
                             '1981-08-10','1981-08-11','1981-08-12')
GROUP BY date ORDER BY date;

-- 1987 back to its full calendar: 10,183 x 365 = 3,716,795
SELECT count(*) FROM wth_base WHERE date >= '1987-01-01' AND date < '1988-01-01';

-- every repair reversible: original value retained
SELECT variable, date, method, count(*), min(original_value), min(new_value)
FROM wth_imputation_log GROUP BY 1,2,3;

-- no repaired input left with a derived column that still describes the defect:
-- every tmin-repaired cell-day must also carry the rh (64) and et0 (128) bits
SELECT date, count(*) FILTER (WHERE imputed & 2 > 0) tmin_repaired,
       count(*) FILTER (WHERE imputed & 2 > 0 AND imputed & 192 <> 192) missing_derived
FROM wth_base WHERE date IN ('1987-01-25','1987-01-26','1981-08-11')
GROUP BY date ORDER BY date;
```

`missing_derived` must be 0 on every row.

Before the repair those dates show `distinct_tmin` of 340 and 7,895 with a `min` near −5.49
/ −7.71, and 1987 holds 3,716,075 rows (720 short). After, no cell on either date has
`tmin < 0`.

### Quarantined rows a later fix makes valid

A row-level check that turns out to be too strict leaves a permanent hole: the rows sit in
`wth_qa_failures` and never reach `wth_base`. 2010-07-18 was the case — 4 cells rejected by
`et0<0` when FAO-56 legitimately returns a small negative ET0 under saturation (rh 100,
srad ~0.58 MJ, wind ~7 m/s). `et0.snap_negative_et0` fixed it going forward only. Reinstate
the old rows with the same clamp; **do not** set an `imputed` bit — the value is a physical
zero, not an estimate, and the bit would freeze the row against any later re-transform.

```sql
BEGIN;
INSERT INTO wth_base (parent_id, child_id, date, tmax, tmin, precip, srad, wind, tdew,
                      rh, et0, is_preliminary, imputed)
SELECT parent_id, child_id, date, tmax, tmin, precip, srad, wind, tdew, rh,
       CASE WHEN et0 < 0 AND et0 >= -0.1 THEN 0 ELSE et0 END, FALSE, 0
FROM wth_qa_failures WHERE date = DATE '2010-07-18' AND reason = 'et0<0'
ON CONFLICT (parent_id, child_id, date) DO NOTHING;
DELETE FROM wth_qa_failures WHERE date = DATE '2010-07-18' AND reason = 'et0<0';
COMMIT;
```

Record it in the registry as `false_positive` with the original values in `detail` — the
quarantine row is the only copy, and the `DELETE` is what makes it the last one. The check
was wrong, the source was not, so `accepted_source_defect` would misfile it.

> **These repairs are estimates, not fixes.** No date-scoped download exists in either
> backend yet (the CDS splitter floors at one month, GEE exports whole years), so the true
> first rung — re-fetch from an independent source — is not available. That is why the
> original value is logged: when sub-year re-fetch lands with the `update` DAG (Step 5),
> every imputation here can be replaced with real data.

---

## 4c. Field polygons: weather + Sentinel-2 NDVI per pixel

For a set of farm fields (a polygon shapefile), the database holds two things: the weather of
the ERA5 cells under the fields (ordinary silver), and an NDVI time series for every 10 m
Sentinel-2 pixel inside them (`s2_ndvi_obs`, which has no bronze layer). The worked example
is `Weizen_LG_E2026`: 20 winter-wheat fields, ~411 ha, near Köthen, DE.

**Stage the shapefile under `.localdata/`.** The containers see only `$DATA_DIR`:

```bash
mkdir -p .localdata/fields/weizen && cp /path/to/Weizen_LG_E2026.* .localdata/fields/weizen/
```

### Weather for a small extent

A field bbox usually holds no ERA5 cell **centre**, and the planner selects cells by centre.
So widen the extent until it covers the centres of every cell the fields touch, without
spilling into further cells. Use a dedicated `data_root`, and set `chunk_parents: 0` (one
export per var-year; the default of 400 exports a whole 20°×20° block):

```bash
docker compose exec airflow-scheduler airflow dags trigger download_bronze_gee -c \
  '{"extent":[51.40,11.65,51.85,12.10],"start_year":1950,"end_year":2026,
    "chunk_parents":0,"data_root":"de_weizen"}'
```

Cost scales with years × vars, not with area. A tiny extent is about 0.03 EECU-h per
export, so 1950–2026 is about 16 EECU-h. `transform_silver` is kicked automatically. CHIRPS
v2 stops at 50°N; above that, use only `chirps_v3_rnl` (60S–60N).

### NDVI per pixel — `s2_ndvi_fields`

```bash
docker compose exec airflow-scheduler airflow dags trigger s2_ndvi_fields -c \
  '{"shapefile":"fields/weizen/Weizen_LG_E2026.shp","start_date":"2017-03-28"}'
```

| Param | Default | |
|---|---|---|
| `shapefile` | `fields/weizen/Weizen_LG_E2026.shp` | relative to `$DATA_DIR`; WGS84 lon/lat |
| `field_set` | file stem | one shapefile = one set; reloads upsert by id |
| `id_column` / `name_column` | `ID` / `NAME` | DBF columns |
| `start_date` / `end_date` | `2017-03-28` / today | inclusive; L2A starts 2017-03-28 |
| `cs_threshold` | `0.6` | Cloud Score+ `cs_cdf` floor; obs below it are not stored |
| `force` | `false` | re-extract windows already done |

- **Mapping:** one mapped `extract` task per (field, calendar year), on `ee_interactive_pool`
  (3 slots). That pool is separate from `gee_pool`, so NDVI does not wait behind an ERA5 backfill.
- **Cost:** each task makes one synchronous `computePixels` call (no GCS), ~15 s per field-year.
- **Reruns:** they skip done windows. The current year's window ends on the day it ran, so a
  rerun on a later day re-pulls it.
- **Changed fields:** a field whose geometry changed in the shapefile loses its pixels and
  NDVI, and is re-laid out.

```sql
-- per-field coverage
SELECT f.src_id, f.name, count(DISTINCT p.pixel_id) px, count(o.*) obs,
       min(o.date), max(o.date)
FROM field_parcel f JOIN s2_pixel p USING (field_id)
LEFT JOIN s2_ndvi_obs o USING (pixel_id)
WHERE f.field_set = 'Weizen_LG_E2026' GROUP BY 1, 2 ORDER BY 1;

-- which ERA5 cells feed each field's weather
SELECT f.src_id, g.child_id FROM field_parcel f
JOIN era5_land_base_grid g ON ST_Intersects(g.geom, f.geom);
```

From Python: `pltdt_finder.io.load_pixel_series(...)` / `load_field_mean_series(...)`.

### Safrinha sowing dates without farm polygons (Brazil)

For a regional question (when is second-season maize sown in a municipality?), the fields
are drawn from MapBiomas instead of supplied:

```bash
# 1. sample stable-soybean squares per municipality (host, toolkit EE project)
uv run python -m pltdt_finder.sample_mapbiomas --municipalities municipios.geojson \
    --per-muni 60 --out .localdata/fields/gdm_go/GDM_GO_safrinha.shp

# 2. NDVI for every pixel (same DAG as real farms); Brazilian L2A is dense from late 2018.
#    One run maps at most max_map_length (1024) field-year windows, so 500 fields go in
#    two-calendar-year pieces, one run after the other:
docker compose exec airflow-scheduler airflow dags trigger s2_ndvi_fields -c \
  '{"shapefile":"fields/gdm_go/GDM_GO_safrinha.shp","start_date":"2018-10-01","end_date":"2019-12-31"}'
# ... then 2020-01-01..2021-12-31, 2022..2023, 2024..2025, 2026-01-01..2026-07-31

# 3. one sowing estimate per field and harvest year (add --gdd once ERA5 silver covers the fields)
POSTGRES_HOST=localhost uv run python -m pltdt_finder.safrinha_run \
    --field-set GDM_GO_safrinha --seasons 2019 2026 --out /path/to/folder
```

- **Sampling:** points in pixels mapped as soybean (class 39) in at least 7 of 2016–2023
  (MapBiomas collection 9), whose 3×3 neighbourhood is soybean too, at least 800 m apart,
  so each 60 m square (36 S2 pixels) sits inside one field. Area-proportional by
  construction.
- **Heuristic** (`pltdt_finder/safrinha.py`): soy peak → senescence → stubble trough →
  maize green-up, with the sowing date floored at the senescence date. The green-up is
  read off the rising limb (logistic, 0.145/day) rather than taken as the first clear
  image above the stubble: with January–March clouds the first clear image comes ~8 days
  after the real crossing on average (2019, south-west Goiás), which would bias every
  sowing date late. The lag is thermal
  time with base 10 °C under `--gdd`. Field-seasons without a maize-sized second peak are
  `no_second_crop`. A clear-sky gap longer than 25 days over the trough makes an estimate
  not `confident` (January–March is the rainy season).
- **Cost:** 9 municipalities × 60 fields × 9 calendar years ≈ 4,900 extract tasks, about
  6–7 h on the 3-slot `ee_interactive_pool`.

---

## 5. Inspect it in DBeaver

### Connect

**Database → New Database Connection → PostgreSQL**:

| Field | Value |
|---|---|
| Host | `localhost` (or the Pi's IP / hostname when connecting remotely) |
| Port | `5432` (`POSTGRES_PORT` in `.env`) |
| Database | `era5` |
| Username | `era5` |
| Password | whatever you set as `POSTGRES_PASSWORD` |

Then **Test Connection** → **Finish**. If DBeaver offers to download the PostgreSQL
driver, accept.

> **Expect clutter.** Airflow stores its own metadata in this same database, so `public`
> holds ~40 `dag*` / `task*` / `ab_*` tables alongside ours. The ones that matter are
> `era5_land_base_grid` (carries per-cell `t_zone`), `wth_base`, `wth_qa_failures`, and the
> `wth_0XXX` partitions.
>
> **Do not expose port 5432 to the internet** — the password is whatever you typed in
> `.env` and there is no TLS in front of it. Keep it on the LAN or behind a tunnel.

### Verification queries

**Did silver load?**

```sql
SELECT count(*)            AS rows,
       count(DISTINCT child_id) AS cells,
       min(date), max(date)
FROM wth_base;
-- Uruguay 2020 only: 150792 | 412 | 2020-01-01 | 2020-12-31
```

**Are the values physically sane?** (silver units: °C, mm/day, MJ/m²/day, m/s, %, mm/day)

```sql
SELECT round(min(tmax)::numeric,2) AS tmax_min, round(max(tmax)::numeric,2) AS tmax_max,
       round(min(precip)::numeric,2) AS precip_min, round(max(precip)::numeric,2) AS precip_max,
       round(min(rh)::numeric,2) AS rh_min, round(max(rh)::numeric,2) AS rh_max,
       round(min(et0)::numeric,2) AS et0_min, round(max(et0)::numeric,2) AS et0_max
FROM wth_base;
-- Uruguay: tmax ~ -5..45, precip >= 0, rh 0..100, et0 ~ 0..12
```

**Did anything fail QA?** Empty is the expected answer.

```sql
SELECT reason, count(*) FROM wth_qa_failures GROUP BY reason ORDER BY 2 DESC;
```

**Is `et0` actually populated?** All-NULL here means the block-size mismatch from §2.

```sql
SELECT count(*) AS total, count(et0) AS with_et0, count(rh) AS with_rh FROM wth_base;
```

**Did partitioning work?** One partition per `parent_id` touched.

```sql
SELECT count(*) FROM pg_tables WHERE tablename LIKE 'wth\_0%';   -- Uruguay 2020: 33
```

**ERA5T provenance** — recent data is preliminary until final ERA5 replaces it (§11.3):

```sql
SELECT is_preliminary, count(*), min(date), max(date) FROM wth_base GROUP BY 1;
```

**One cell's time series** — the point of the whole pipeline. Montevideo ≈ (−34.9, −56.2)
snaps to the cell centred on (−35.0, −56.25):

```sql
SELECT date, tmax, tmin, precip, srad, wind, rh, et0
FROM wth_base
WHERE parent_id = '0YYF' AND child_id = 'FGHR'
ORDER BY date;
```

Get the two codes for any coordinate without guessing:

```bash
uv run python -c "from src.db.query import locate; print(locate(-34.9, -56.2))"
```

Always filter on `parent_id` first — it is the partition key, so it lets Postgres skip
every other partition.

**Map view.** `era5_land_base_grid.geom` is a real PostGIS polygon column: run
`SELECT child_id, geom FROM era5_land_base_grid WHERE parent_id = '0YYF';`, click the
**Spatial/Value** tab in DBeaver's result grid, and the cells render on a basemap.

---

## 6. Read it from Python

```python
from src.db.query import fetch_series

df = fetch_series(-34.9, -56.2, "2020-01-01", "2020-12-31")   # Montevideo
print(df.head())
```

A date-indexed DataFrame in silver units. The cell is resolved arithmetically — no spatial
index, no join — so a single-cell fetch is milliseconds.

Running on the **host** (outside Docker) needs two overrides, because `.env` is written for
the container's point of view:

```bash
POSTGRES_HOST=localhost DATA_DIR=.localdata uv run python your_script.py
```

---

## 7. Troubleshooting

| Symptom | Cause & fix |
|---|---|
| Every `et0` is NULL | Grid block-size mismatch — run the `EU9K → 0XKE` check in §2 and restore the seed. |
| `PermissionError` writing `/data/bronze/...` | Containers run as uid 50000; the host bind-mount is uid 1000. `chmod 777 .localdata` (single-user Pi). |
| Host script can't read `.localdata/bronze/_manifest.json` | Same ownership split — the manifest is mode 0600 uid 50000. Read it from inside a container. |
| `PermissionError` on the GEE service-account key | Containers run **uid 50000, gid 0**, so the key must be group-readable by root — **not** world-readable. `sudo chgrp 0 <key> && chmod 640 <key>`. Avoid `chmod o+r`: it exposes the private key to every local user, and `chmod 600` locks the container out (the failure mode this row exists for). |
| `Temporary failure in name resolution` inside a task (CDS/GEE/GCS unreachable, host is fine) | The stack came up **before** the network did, so Docker baked an empty upstream into its embedded resolver. Confirm with `docker exec <scheduler> cat /etc/resolv.conf` — `NO EXTERNAL NAMESERVERS DEFINED` is the tell. Fix: `docker compose restart` once the host resolves (`getent hosts oauth2.googleapis.com`). Recurs after any boot where Wi-Fi association is slow; a fixed `dns:` entry in `docker-compose.yml` prevents it. |
| DAG re-runs with the *old* config | **Clear** replays a run with its original conf. Use **Trigger DAG w/ config** for new params. |
| A backfill is running away | `docker compose restart airflow-scheduler` kills in-flight LocalExecutor subprocesses. Submitted GEE exports continue server-side regardless. |
| `airflow dags test` "passes" but nothing ran | It does not execute `.expand()` dynamically-mapped tasks. Use `airflow dags trigger` plus a running scheduler. |
| Pi freezes during a multi-year transform | Too many concurrent year tasks, not batch size. The DAG pins `max_active_tasks=3`; if you raised it, put it back. Check swap is ≥2 GB. |
| Pi runs out of memory inside one task | Lower `parent_batch_size` (matters at continental scale); in GEE download, lower `chunk_days`. |
| Import errors after editing `src/` | `./src` is bind-mounted, so edits are live — but the scheduler caches parsed DAGs briefly. `docker compose restart airflow-scheduler`. |

---

## What is not built yet

- **Step 5** — the `update` DAG (daily append + rolling ERA5T re-fetch flipping
  `is_preliminary` to FALSE) is still a stub.
- **Step 6** — gold DSSAT `.WTH` materialization, including the `TAV`/`AMP`/`ELEV` header.
- **Step 7** — the global-grid viewer / extent-selection frontend.
