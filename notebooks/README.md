# Notebooks

## Run order and the shared warehouse

The four demos form a series and share one Iceberg warehouse, `test/warehouse-notebook/`, whose JDBC catalog is the SQLite file `test/warehouse-notebook/catalog.db`. Run them in order, one at a time, because SQLite allows only one writer at once:

1. `01_setup_demo.ipynb` deletes and recreates the warehouse, loads the NSI sample, and commits it as version `nsi-sample-v1`.
2. `02_versioning_demo.ipynb` starts from `nsi-sample-v1` and leaves `main` at `nsi-sample-v7`.
3. `03_multi_source_demo.ipynb` starts from `nsi-sample-v7` and adds the other sources, ending at `milliman-r2`.
4. `04_multi_geometry_demo.ipynb` starts from `milliman-r2`, attaches LOD0 footprints and LOD1 3D block models to NSI buildings in Rockwall County, and ends at `rockwall-lod-r2`.

Every inventory, NSI included, is loaded through a YAML source spec onto one canonical, source-agnostic building schema (data model 1.0, [ADR-universal-building-schema](../docs/decisions/ADR-universal-building-schema.md)). NSI's spec is [`test/data/sources/nsi-2022-public.yaml`](../test/data/sources/nsi-2022-public.yaml); its NSI-only fields (population, FIRM context, ...) live in the `source_attributes` sidecar. 01 recreates the warehouse, so a warehouse from before 1.0 is never reused.

Each of 02, 03, and 04 checks first that `main` is exactly at the version it expects, and stops with a message naming the notebook to run if not. To run the series again, start over from 01. Every notebook keeps its own inputs and exports in its own folder under `test/` (all gitignored).

## `01_setup_demo.ipynb`

End-to-end demo of the ingest workflow: boot Apache Sedona + Iceberg (Spark 4.1, Iceberg v3 tables with native geometry), load the NSI parquet through its spec (`ingest_source.load_source`) into the canonical `rqm.inventory.buildings`, its computation points into `rqm.inventory.geometries`, and its NSI-only fields into the `source_attributes` sidecar, assert the ADR invariants (including the hashed `building_id` and the `unreferenced_columns` release-drift guard), run a few analytical queries on the canonical columns and on the sidecar (population, FIRM zones), export a flat analysis-ready table (parquet + CSV, WGS84 lat/lon) for the structures inside a watershed polygon, and export the version through the bundled `inland-consequences` export profile. The watershed is `test/data/watershed/trinity.geojson` (HUC4 1203, Trinity River, TX); the export keeps only NSI points strictly inside it via a Sedona broadcast spatial join (`ST_Contains`). Point `WATERSHED_PATH` / `WATERSHED_CRS` in the setup cell at another GeoJSON file to subset a different area. The load is committed as version `nsi-sample-v1`, which `02_versioning_demo.ipynb` builds on.

Run inside the devcontainer (`rqm-base` env). The input is `test/data/nsi.parquet`. The notebook resets the shared warehouse `test/warehouse-notebook/` and writes its exports to `test/exports-notebook/`. It runs in about a minute.

## `02_versioning_demo.ipynb`

Walkthrough of inventory versioning ([ADR-versioning](../docs/decisions/ADR-versioning.md)) on the 45,622-structure sample `test/data/nsi.parquet`. It covers:

- starting from `nsi-sample-v1`, the sample as committed by `01_setup_demo.ipynb`;
- generating a modified copy with `versioning.make_modified_nsi` (40 removed, 120 attribute corrections, 30 moved points, 15 new structures) and loading it through the NSI spec as `nsi-sample-v2`;
- querying both versions with `VERSION AS OF`, diffing them (with a map of what changed), and tracing one building's history (who, when, why);
- a calibration branch (selected through the FIRM zone in the sidecar) merged by fast-forward, a buyout-scenario branch merged three-way alongside a revaluation on `main`, and a conflicting edit that is refused and then resolved;
- exports pinned to a version by a `_rqm_version.json` manifest, with the sidecar rows beside the data, re-exported identically after the inventory has moved on;
- `check_consistency` over every version.

It runs in about three and a half minutes and leaves `main` at `nsi-sample-v7`. The inventory lives in the shared warehouse; the notebook's own inputs and exports are recreated on each run under `test/versioning-notebook/` (`inputs/`, `exports/`). The committed copy was executed with `jupyter nbconvert --to notebook --execute --inplace notebooks/02_versioning_demo.ipynb`, right after 01.

## `03_multi_source_demo.ipynb`

Walkthrough of multi-source inventories ([ADR-multi-source](../docs/decisions/ADR-multi-source.md), RQM-04), using synthetic sources that `tools/synthetic_sources.py` derives from `test/data/nsi.parquet`. The sources are:

- a county assessor roll: GeoPackage parcel polygons in EPSG:2276 with land-use codes, first-floor elevation in inches, text foundation types, and `PARCEL_ID` ids;
- a field survey: CSV with lon / lat and a sparse mapping;
- a planned development: parquet with WKB points;
- a commercial insurance portfolio (Milliman-shaped): parquet with lon / lat and underwriting fields that have no `buildings` column.

Their mapping specs are in [`test/data/sources/`](../test/data/sources/). The notebook covers:

- validating the specs, NSI's included, and a rejected one;
- loading the assessor and the survey as versions `assessor-r1` and `survey-2025`, beside the NSI inventory that 02 left at `nsi-sample-v7`, then inspecting the `sources` registry and the version lineage;
- querying one field schema across sources: occupancy mix, exposed value, footprints vs. points, maps, and why summing across sources double counts;
- a scoped reload of the assessor's second release (`assessor-r2`) whose diff touches only assessor rows;
- loading the project inventory on a `riverbend` branch (`riverbend-plan`) and fast-forward merging it (`riverbend-merged`);
- a pinned export filtered to NSI + assessor, with its manifest;
- sidecar attributes and lineage ([ADR-source-sidecar-attributes](../docs/decisions/ADR-source-sidecar-attributes.md)): loading the portfolio (`milliman-r1`) with its underwriting fields in `source_attributes`, querying them, tracing `building_cost` back to its source column and spec, and reloading release 2 with a changed spec (`milliman-r2`);
- `check_consistency` over every version.

It runs in about four minutes. The inventory lives in the shared warehouse; the notebook's own inputs and exports are recreated on each run under `test/multi-source-notebook/` (`inputs/`, `exports/`). The committed copy was executed with `jupyter nbconvert --to notebook --execute --inplace notebooks/03_multi_source_demo.ipynb`, right after 01 and 02.

## `04_multi_geometry_demo.ipynb`

Walkthrough of the geometry model of data model 1.0 ([ADR-universal-building-schema](../docs/decisions/ADR-universal-building-schema.md) §3–§5, RQM-01) on `test/data/rockwall_nsi_flood_building_versions/`: a zipped FileGDB with 50 NSI buildings in the Rockwall County 1% annual-chance floodplain, their LOD0 footprints and LOD1 MultiPatch block models, and two synthetic revision sets. It covers:

- attaching the footprints (`role = 'footprint'`, `lod = 0`) and the block models (`role = 'envelope_3d'`, `lod = 1`, stored as `MULTIPOLYGON Z`) to the NSI buildings with the geometry-only spec [`rockwall-lod.yaml`](../test/data/sources/rockwall-lod.yaml) (`attach_to: NSI`). One of the 50 was removed by 02's buyout scenario, so the strict spec refuses the load and a copy with `on_unmatched: skip` attaches the other 49, committed as `rockwall-lod-r1`, with the `geometry:<role>:lod<n>` change-log tokens, a 2D map, and a 3D plot;
- building a second release (10 re-digitized footprints, 10 new heights) as a GeoPackage plus spec in `inputs/`, loading it as `rockwall-lod-r2`, and verifying the diff: shifted buildings change both representations, height revisions only their 3D envelope (their re-exported LOD0 outlines differ from the originals by at most 0.1 mm, so release 2 keeps the original outlines);
- comparing the block models' heights with the survey's `BLDHEIGHT` and NSI's `building_height`;
- exports through the `inland-consequences` profile and through a custom profile that writes the LOD1 block models as WKT, with their manifests;
- `check_consistency` over every version of the series.

It runs in about three minutes and leaves `main` at `rockwall-lod-r2`, the end of the series. The inventory lives in the shared warehouse; the notebook's own inputs and exports are recreated on each run under `test/multi-geometry-notebook/` (`inputs/`, `exports/`). The committed copy was executed with `jupyter nbconvert --to notebook --execute --inplace notebooks/04_multi_geometry_demo.ipynb`, right after 01, 02, and 03.
