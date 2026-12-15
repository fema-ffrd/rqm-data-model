# Test data

## `nsi.parquet`

A single-region extract of the FEMA National Structure Inventory (NSI), used
as the fixture for `test/test_nsi_ingest.py` and the demo notebooks. It is
loaded through the user-style spec `sources/nsi-2022-public.yaml`.

- **Rows:** 45,622 structures
- **Columns:** 46 (all NSI v2 fields plus the WKB geometry `shape`)
- **CRS:** EPSG:3857 (Web Mercator)
- **Size:** ~5.1 MB

Every column in this file is read by the NSI spec — into a canonical
`buildings` column, the sidecar, or the geometry — except `x` / `y`, which
the schema derives from `shape`. The coverage test
(`test_nsi_spec_reads_every_parquet_column`) fails if the parquet grows a
column the spec does not read, and every load reports such columns
(`unreferenced_columns`) — the drift signal for any source. GeoParquet 1.1
covering columns (e.g. the `shape_bbox` struct GDAL writes into the
nationwide release) are derived from `shape`, declared in the file's `geo`
metadata, and not reported.

Source: NSI public distribution (https://www.hec.usace.army.mil/confluence/nsi).

## `watershed/trinity.shp`

USGS WBD HUC4 1203 (Trinity River, TX) watershed boundary: one polygon,
NAD83 geographic (EPSG:4269). `notebooks/01_setup_demo.ipynb` uses it to spatially
subset the analysis-ready export to the NSI points inside the watershed.

## `sources/`

YAML source mapping specs (ADR-multi-source, ADR-universal-building-schema):

- `nsi-2022-public.yaml`: `NSI`, the NSI 2022 public layout of `nsi.parquet`
  (NSI-only fields kept in the sidecar);
- `rockwall-lod.yaml`: `ROCKWALL-LOD`, a geometry-only spec (`attach_to: NSI`)
  attaching the LOD0 footprints and LOD1 MultiPatch block models of
  `rockwall_nsi_flood_building_versions/` to NSI buildings by `FD_ID`;

and for the synthetic inventories that `tools/synthetic_sources.py` derives
from `nsi.parquet`:

- `county-assessor.yaml`: `COUNTY-ASSESSOR`, GeoPackage parcel polygons in EPSG:2276;
- `field-survey-2025.yaml`: `FIELD-SURVEY-2025`, CSV with lon / lat;
- `project-riverbend.yaml`: `PROJECT-RIVERBEND`, parquet with WKB points in EPSG:3857;
- `milliman-2026q1.yaml`: `MILLIMAN-2026Q1`, parquet with lon / lat and a `sidecar:` block that keeps the portfolio's underwriting fields in `source_attributes` (ADR-source-sidecar-attributes).

They are used by `test/test_sources.py`, `test/test_multi_source.py`,
`test/test_multi_geometry.py`, and the demo notebooks. No spec is built in.
