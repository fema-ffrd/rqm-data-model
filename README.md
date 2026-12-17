# Risk Quantification Methodology (RQM) Data Model

> **Universal Building Schema (data model 1.0).** A source-agnostic building inventory: every inventory — the National Structure Inventory, assessor rolls, field surveys, commercial portfolios, footprint and 3D-model collections — is normalized onto one canonical building schema through a user-provided YAML spec. It keeps first-class multiple geometries (points, 2D footprints, and 3D envelopes with a level of detail), versioned inventories (named versions, diffs, project branches, and pinned exports), per-source sidecar attributes and lineage, and export profiles for consuming tools.

**Version:** 1.0.0 &nbsp;|&nbsp; **License:** [MIT](LICENSE) &nbsp;|&nbsp; **Companion:** `fema-ffrd/inland-consequences`

## Overview

The model is a flat, canonical `buildings` table — named after the inland-consequences Base Buildings target fields (`occupancy_type`, `first_floor_height`, `foundation_type`, `building_cost`, …), in US customary units — plus a `geometries` table that keeps geometry as its own class, so an NSI point, a USA Structures footprint, and an LOD1 block model of the same building coexist without a schema break. No source is privileged: NSI is loaded through a spec like any other, so a new NSI release with renamed fields needs a new spec, not a schema change ([ADR-universal-building-schema](docs/decisions/ADR-universal-building-schema.md)).

A prior exploration on `feature/hybrid_data_model` built the full RQM wish list — 35 tables across seven domains covering attribute uncertainty, components, hazard links, depth-damage functions, loss realizations, provenance, bitemporal versioning, and export contracts. That exploration is preserved for reference at [data-dictionary/data-dictionary-full.yaml](data-dictionary/data-dictionary-full.yaml) and [diagrams/rqm-erd-full.mmd](diagrams/rqm-erd-full.mmd). The decisions behind the narrowing — and a concrete re-entry point for each deferred concept — are documented in [docs/decisions/ADR-nsi-minimal.md](docs/decisions/ADR-nsi-minimal.md).

### Design goals

1. **Source-agnostic, nothing dropped.** Every inventory maps onto one canonical schema through its own YAML spec ([ADR-universal-building-schema](docs/decisions/ADR-universal-building-schema.md)); source fields with no canonical column are kept in a per-source sidecar, and input columns a spec does not read are reported.
2. **Loadable and queryable.** The schema runs under Apache Sedona on PySpark against Apache Iceberg storage. An ingest script and a pytest smoke-test suite exercise the schema end-to-end against a real sample.
3. **First-class multi-geometry.** `geometries` is its own table: points, footprints, and 3D envelopes (MULTIPOLYGON Z, CityGML-style `lod`), from the building's own source or attached by geometry-only specs.
4. **Versioned inventories** ([ADR-versioning](docs/decisions/ADR-versioning.md)). Loading a modified dataset creates a new named version instead of overwriting the old one. Any version can be queried, diffed, branched for a project, merged back, and pinned in an export.
5. **Multi-source inventories** ([ADR-multi-source](docs/decisions/ADR-multi-source.md), RQM-04). National, local, commercial, and project inventories load side by side. Each source keeps its native ids and maps onto the canonical schema through one YAML spec.
6. **Calculation-ready exports** (RQM-06). Export profiles map the canonical columns onto a tool's layout (`inland-consequences`, `nsi-2022`, or your own).

## Storage + engine

| Tier | Technology | Role |
|---|---|---|
| **Lakehouse** | Apache Iceberg (format-version 3) | Versioned storage (snapshots, tags, branches) for the `inventory` namespace; native `GEOMETRY` columns |
| **Catalog** | Iceberg JDBC catalog, SQLite file `<warehouse>/catalog.db` by default | Atomic commits without a server; point `uri` at Postgres for a shared multi-user catalog; Hadoop, REST, and Glue also work |
| **Query engine** | Apache Sedona 1.9 on PySpark 4.1 | SQL, `ST_*` geometry functions, batch ingest |

Primary and foreign keys are logical (Iceberg does not enforce them). The ingest script and the smoke tests enforce the invariants listed in the ADR.

![RQM System Architecture — Iceberg & PostGIS](diagrams/rqm-architecture.png)

## Data model

Six inventory tables plus two versioning tables, all in the Iceberg namespace `inventory` (`rqm.inventory.<table>`). See [data-dictionary/data-dictionary.md](data-dictionary/data-dictionary.md) for the generated field reference and [diagrams/rqm-erd.mmd](diagrams/rqm-erd.mmd) for the column-level ERD.

![RQM Data Model 1.0 — Architecture & Data-Flow Overview](diagrams/rqm-data-model.png)

| Table | Purpose | Rows per load |
|---|---|---|
| `buildings` | One row per structure per source on the canonical schema: classification, dimensions, elevations, valuation, location, plus `source_ref` / `source_record_id` | one per structure in the source |
| `geometries` | First-class geometry registry: points, footprints, and 3D envelopes, each with a level of detail | one `role='point'` row per structure; polygon sources add a `role='footprint'` row, 3D sources a `role='envelope_3d'` row, `geometries:` entries and geometry-only specs more |
| `sources` | Registry of loaded inventories: `source_ref`, name, kind, spec hash, sidecar schema | one per source (upserted) |
| `source_specs` | Immutable registry of every mapping spec used, as canonical JSON keyed by its SHA-256 | one per distinct spec |
| `source_attributes` | Source fields with no canonical column (e.g. NSI population and FIRM fields), carried through from the spec's `sidecar:` block (`MAP<STRING, STRING>`) | at most one per structure of a source with a sidecar |
| `building_lineage` | Which version and which exact spec produced each building | one per structure |
| `inventory_versions` | Version registry: name (= Iceberg tag), parent, branch, source loaded, editor, reason, source hash, snapshot ids, change counts | one per committed version |
| `inventory_changes` | Per-building change log of each version relative to its parent | one per building added / removed / modified |

### How the pieces fit together

- **`buildings`** is the flat, canonical inventory. Its columns are grouped into classification (`occupancy_type`, `damage_category`, `general_building_type`, `foundation_type`), dimensions (`number_stories`, `area`, `footprint_area`, `building_height`, `year_built`), elevations (`ground_elevation`, `first_floor_height`, `vertical_datum`), valuation (`building_cost`, `content_cost`, `inventory_cost`, `vehicle_cost`, `value_basis`, `value_year`), and location (`census_block`, `county_fips`, `state_fips`, address, and `longitude` / `latitude`, always derived from the computation point). `building_id` is the primary key: a negative hash of `(source_ref, source_record_id)` for every source, so ids are stable across re-ingests, releases, and spec changes. The table is partitioned by `state_fips` and sorted by `census_block`.
- **`geometries`** carries one row per `(source, building, representation, level of detail, alternate)`. Every building has exactly one `role='point'`, `purpose='computation'`, `is_selected_for_export=true` row (`crs='EPSG:3857'`, native Iceberg v3 `GEOMETRY(3857)`). Polygon sources add a `role='footprint'` (`lod` 0) row and 3D sources a `role='envelope_3d'` (`lod` 1–3) row of MULTIPOLYGON Z surfaces (ESRI MultiPatch / TIN layers are converted by GDAL). A spec's `geometries:` list adds further representations, and a geometry-only spec (`attach_to: NSI`) attaches, e.g., LOD0 footprints and LOD1 block models to NSI buildings by `fd_id`. `geometry_id` is the xxhash64 of the natural key `(source_ref, building_id, role, purpose, lod, alt_group_key)`. Sedona queries read `geom` via `ST_GeomFromWKB(spark_st_asbinary(geom))` (`sedona_geom_sql()` in `tools/ingest_nsi.py`).
- **Versions** ([ADR-versioning](docs/decisions/ADR-versioning.md)). Loads are full-replacement `MERGE` upserts, so a modified dataset updates only the rows that changed, and merge-on-read writes keep the storage cost to those rows. Committing a load or an edit creates a named **version**: an Iceberg tag of that name on `buildings`, `geometries`, `source_attributes`, and `building_lineage`, a row in `inventory_versions` (who, when, why, source file), and per-building rows in `inventory_changes`. Every version stays queryable with `VERSION AS OF '<version>'`, and the change log also names non-computation geometry changes (`geometry:envelope_3d:lod1`). Project inventories are Iceberg **branches**. They merge back by fast-forward, or by a building-level three-way merge that refuses conflicting edits. `export_version` writes a version plus a `_rqm_version.json` manifest that pins its snapshots.
- **Sources** ([ADR-multi-source](docs/decisions/ADR-multi-source.md)). Every row carries the `source_ref` of the inventory it came from, registered in `sources`. A load is a `MERGE` that fully replaces only its own source's rows, so NSI, an assessor roll, and a field survey coexist. The same structure can appear once per source, so aggregates should select sources explicitly.
- **Sidecar attributes and lineage** ([ADR-source-sidecar-attributes](docs/decisions/ADR-source-sidecar-attributes.md)). A spec's `sidecar:` block keeps source fields that have no canonical column (e.g. a portfolio's premium, or NSI's population and FIRM fields) in `source_attributes`, keyed by `building_id`. `building_lineage` records, per building, the version and the spec (by its canonical hash, stored in `source_specs`) of the last load that changed it — a reload rewrites only the lineage of buildings it changed — so `tools/sidecar.py` `source_of(building_id, 'building_cost')` answers which source column produced a value from the warehouse alone.
- **Enums** for `occupancy_type`, `damage_category`, `general_building_type`, `foundation_type`, `vertical_datum`, `value_basis`, `geometry_role`, and `geometry_purpose` are inlined in the YAML rather than normalized into lookup tables. The most granular codes are stored; coarser tool vocabularies (e.g. inland SLAB / SHALLOW / BASEMENT / PILE foundations) are applied by export profiles. A lookup table adds nothing until per-code metadata (RSMeans rates, fragility curves) is actually needed, and adding one later is additive.
- **Export profiles** (`tools/profiles/`). The mirror image of a spec: `export_version(..., profile='inland-consequences')` writes the inland-consequences Base Buildings fields; `profile='nsi-2022'` rebuilds the NSI layout from canonical columns plus the NSI sidecar.

### Deferred concepts (re-entry map)

Each deferred concept has a concrete re-entry point on this schema so reintroducing it is additive, not a rewrite. See [ADR-nsi-minimal §Deferrals](docs/decisions/ADR-nsi-minimal.md#deferrals-and-re-entry-map) for the full table; the short form:

- **Attribute uncertainty** → `uncertainty_ref` with `consumer_type='buildings'`.
- **Components + connections** → FK on `buildings.building_id`.
- **Hazard links + events** → FK on `buildings.building_id`; events standalone.
- **DDF library + DDF uncertainty** → keyed on `occupancy_type` + `foundation_type` enums.
- **Loss realizations** → Iceberg table keyed on `building_id` + `event_id` + `realization_id`.
- **Provenance registry (PROV-O)** → partly resolved by [ADR-multi-source](docs/decisions/ADR-multi-source.md) (`sources` registry plus `buildings.source_ref`) and [ADR-source-sidecar-attributes](docs/decisions/ADR-source-sidecar-attributes.md) (per-building spec and version lineage); per-value provenance and restricted sources remain deferred ([ADR-restricted-sources](docs/decisions/ADR-restricted-sources.md), proposed).
- **Bitemporal identity + branching** → resolved by [ADR-versioning](docs/decisions/ADR-versioning.md) (Iceberg tags and branches plus a version registry); valid time is still deferred.
- **Export contracts** → separate `exports` domain.
- **3D geometry roles** → resolved by [ADR-universal-building-schema](docs/decisions/ADR-universal-building-schema.md) (`envelope_3d`, `lod`); **component-level geometry** → add optional `component_id` FK.

## Repository structure

```
rqm-data-model/
├── data-dictionary/
│   ├── data-dictionary.yaml       # single source of truth (universal building schema)
│   ├── data-dictionary.md         # generated — do not edit by hand
│   ├── data-dictionary-full.yaml  # archived hybrid exploration (reference only)
│   ├── data-dictionary-full.md    # archived generated output
│   ├── preview_dict.py            # validates + renders the Markdown
│   └── requirements.txt           # optional pip deps; devcontainer uses environment.yml
├── diagrams/
│   ├── rqm-architecture.png       # system architecture (Iceberg + PostGIS, 8 core tables)
│   ├── rqm-data-model.png         # data-flow & 8-table schema overview
│   ├── rqm-erd.mmd                # Mermaid ERD (universal building schema)
│   └── rqm-erd-full.mmd           # archived hybrid ERD (reference only)
├── docs/
│   ├── decisions/
│   │   ├── ADR-nsi-minimal.md     # the narrowing from the hybrid exploration
│   │   ├── ADR-universal-building-schema.md  # data model 1.0: canonical schema, 3D, profiles
│   │   ├── ADR-versioning.md      # versions, branches, merges, pinned exports
│   │   ├── ADR-multi-source.md    # side-by-side inventories, YAML source specs
│   │   ├── ADR-source-sidecar-attributes.md  # sidecar fields, lineage, spec registry
│   │   └── ADR-restricted-sources.md  # proposed: restricted-source handling
│   ├── plans/                     # implementation plans
│   ├── user-stories/
│   ├── building-standards-options/
│   └── Risk_Assessment_Maturity_Roadmap - DRAFT.pdf
├── notebooks/
│   ├── 01_setup_demo.ipynb        # NSI ingest through its spec + watershed export demo
│   ├── 02_versioning_demo.ipynb   # versioning walkthrough on the NSI sample
│   ├── 03_multi_source_demo.ipynb # multi-source walkthrough (synthetic sources)
│   └── 04_multi_geometry_demo.ipynb # LOD0 footprints + LOD1 3D block models attached to NSI
├── tools/
│   ├── ingest_nsi.py              # shared Spark / Iceberg / schema infrastructure (historical name)
│   ├── ingest_source.py           # CLI: any inventory (NSI included) via a YAML source spec
│   ├── sources.py                 # source spec parsing + validation
│   ├── profiles.py                # export profile parsing + validation
│   ├── profiles/                  # bundled export profiles (inland-consequences, nsi-2022)
│   ├── synthetic_sources.py       # deterministic demo sources from the NSI sample
│   ├── versioning.py              # versions, diffs, history, branches, merges, exports
│   ├── sidecar.py                 # read helpers: sidecar attributes, lineage, source_of
│   ├── rqm_version.py             # CLI: list / diff / history / branch / export / sources / specs / check
│   ├── schema.sql                 # DDL for the rqm.inventory namespace (8 tables)
│   └── requirements.txt           # optional pip deps; devcontainer uses environment.yml
├── test/
│   ├── conftest.py                # session-scoped Spark + ingest fixture
│   ├── test_nsi_ingest.py         # smoke tests (ADR validation rules) on the NSI sample
│   ├── test_multi_geometry.py     # attached LOD0 / 3D geometries, 3D sources, export profiles
│   ├── test_versioning.py         # versions, diffs, branches, merges, exports
│   ├── test_sources.py            # source spec validation (no Spark)
│   ├── test_multi_source.py       # side-by-side loads, scoped reloads, sidecar + lineage, 1.0 guard
│   ├── test_sidecar.py            # sidecar / lineage read helpers
│   ├── test_spark_settings.py     # unit tests for session/catalog/layout config
│   └── data/
│       ├── nsi.parquet            # sample NSI extract (46 cols, ~45k rows)
│       ├── sources/               # source specs (YAML): NSI 2022, Rockwall LOD, synthetic demo sources
│       ├── rockwall_nsi_flood_building_versions/  # zipped FileGDB: LOD0 footprints, LOD1 MultiPatch
│       └── README.md              # provenance of the sample
└── LICENSE
```

## Environment Requirements
- Windows Subsystem for Linux (WSL)

```powershell
wsl --install
```
- DockerDesktop: https://docs.docker.com/desktop/setup/install/windows-install/
- VSCode: https://code.visualstudio.com/download


## Environment setup

The devcontainer creates the `rqm-base` environment from the repository-root
`environment.yml`. For a manually created environment in a Linux container,
run these commands from the repository root in Bash:

```bash
conda env create -f environment.yml
conda activate rqm-base
```

The following commands assume the `rqm-base` environment is active.

## Regenerating the data dictionary

The YAML is authoritative; the Markdown is generated.

```bash
python data-dictionary/preview_dict.py
```

The generator validates that every table has a primary key and that every FK resolves. Expected output:

```
OK: validated 8 tables, 87 columns. Wrote data-dictionary.md.
```

## Running the ingest and smoke tests

Requires Java 17+ on PATH for PySpark 4.1.

NSI is loaded through its spec like any other source:

```bash
python tools/ingest_source.py --spec test/data/sources/nsi-2022-public.yaml \
    --input test/data/nsi.parquet --warehouse test/warehouse \
    --version nsi-sample-v1 --editor "$USER" --reason "initial load"
pytest test -v
```

The ingest emits (plus a note that the derived `x` / `y` columns are not read):

```
OK: loaded 45622 NSI buildings, 45622 geometries, and 45622 sidecar rows from 45622 input rows into branch 'main' (spec 51810d8fe765).
OK: committed version 'nsi-sample-v1' on 'main' (parent None): +45622 added, -0 removed, ~0 changed.
```

The test suite asserts the seven validation rules from the ADRs: field coverage (the NSI spec reads every NSI column), row-count parity, non-null `occupancy_type`, geometry validity + `EPSG:3857`, selected-geometry uniqueness, every-building-has-a-point, and stable unique `building_id` (the hash of `source_ref` and `fd_id`). It also checks the tables are Iceberg v3 of data model 1.0 with a native geometry column and the default partition/sort layout. A non-asserting diagnostic prints NSI release completeness for `foundation_type`, `building_cost`, and `building_height`.

`test/test_versioning.py` loads a 5,000-structure slice as `v1` and a modified copy as `v2` (`versioning.make_modified_nsi`: removed, edited, moved, and added structures). It then asserts:

- time travel, diffs, the change log, and building history;
- that a reload of identical data rewrites nothing;
- fast-forward and three-way merges, refused conflicts, and identical edits on both sides merging cleanly;
- that a branch reload removes footprints of deleted buildings;
- pinned exports, and detection of incomplete commits.

### Versioning a modified dataset

Load each dataset with a version name. Loading into an existing inventory is a full-replacement `MERGE`: new structures are added, changed ones updated, and missing ones removed from the head. Earlier versions keep everything.

```bash
python tools/ingest_source.py --spec my-specs/nsi-2025.yaml --input nsi_2025.parquet \
    --warehouse test/warehouse --version nsi-2025 --editor jdoe --reason "2025 NSI release"

python tools/rqm_version.py --warehouse test/warehouse list
python tools/rqm_version.py --warehouse test/warehouse diff nsi-sample-v1 nsi-2025
python tools/rqm_version.py --warehouse test/warehouse history -7521638688394794919

# Project branch: create, load or edit, commit, merge back
python tools/rqm_version.py --warehouse test/warehouse branch create calibration --from nsi-2025
python tools/ingest_source.py --spec my-specs/nsi-2025.yaml --input calibrated.parquet \
    --warehouse test/warehouse --branch calibration --version calibration-1 --kind edit \
    --editor jdoe --reason "FFE survey"
python tools/rqm_version.py --warehouse test/warehouse branch merge calibration \
    --version nsi-2025.1 --editor lead --reason "accept calibration"

# Reproducible export pinned to a version, and an integrity check
python tools/rqm_version.py --warehouse test/warehouse export nsi-2025 out/nsi-2025 --where "county_fips = '48397'"
python tools/rqm_version.py --warehouse test/warehouse export nsi-2025 out/inland --profile inland-consequences
python tools/rqm_version.py --warehouse test/warehouse check
```

`test/test_sources.py` checks spec and profile validation without Spark. `test/test_multi_source.py` loads NSI plus synthetic sources side by side, then covers scoped reloads, polygon footprints and CRS transforms, a project branch, source-filtered exports, identity invariants, and the refusal of a pre-1.0 warehouse. `test/test_multi_geometry.py` attaches the Rockwall LOD0 footprints and LOD1 MultiPatch block models to NSI buildings, loads a 3D source, and exports through the bundled profiles.

In SQL, any version is `SELECT … FROM rqm.inventory.buildings VERSION AS OF 'nsi-2025'`. Branch edits go through `rqm.inventory.buildings.branch_<name>`, and `versioning.commit_version(..., branch=<name>)` commits them. [notebooks/02_versioning_demo.ipynb](notebooks/02_versioning_demo.ipynb) walks through the whole workflow on the NSI sample.

### Loading other inventories (multi-source)

Describe the source in a YAML spec. The spec says how to read the file (parquet, GeoParquet, CSV, GeoPackage, or FileGDB), its CRS and geometry kind (point, polygon, or 3D surface), the native id column, and how each canonical column is filled. A column is filled by a rename, a Spark SQL expression, or a code crosswalk, each with an optional default and, for lengths and areas, a source `unit:` that is converted. Fields with no canonical column go in a `sidecar:` block; further geometries in a `geometries:` list. Then load it:

```bash
python tools/synthetic_sources.py --nsi test/data/nsi.parquet --out /data/rqm/synthetic
python tools/ingest_source.py --spec test/data/sources/county-assessor.yaml \
    --input /data/rqm/synthetic/county-assessor-r1.gpkg --warehouse test/warehouse \
    --version assessor-r1 --editor jdoe --reason "county assessor roll"

python tools/rqm_version.py --warehouse test/warehouse sources list
python tools/rqm_version.py --warehouse test/warehouse sources show COUNTY-ASSESSOR
python tools/rqm_version.py --warehouse test/warehouse export assessor-r1 out/nsi-assessor \
    --source NSI --source COUNTY-ASSESSOR
```

- **Validation.** The spec is validated before Spark starts: targets, enum codes in crosswalks, units, `occupancy_type` mapped or defaulted, CRS, geometry kinds and levels of detail. Input columns, id uniqueness, geometry types (3D needs Z), and attach keys are checked before anything is written.
- **Reloads.** Reloading a source replaces only that source's rows. Its `source_ref` names the dataset lineage, so building ids stay stable across releases, even when a release needs a different spec.
- **Geometry-only sources.** A spec with `attach_to: NSI` maps no buildings; its layers attach footprints or 3D models to the NSI buildings whose `fd_id` is in `key` (see `test/data/sources/rockwall-lod.yaml`).
- **Clean break.** Data model 1.0 has no migration: `apply_schema`, which every CLI runs, refuses a warehouse created before 1.0. Recreate it and reload each source through its spec.

[notebooks/03_multi_source_demo.ipynb](notebooks/03_multi_source_demo.ipynb) walks through it with an assessor roll (GeoPackage polygons in EPSG:2276), a field survey (CSV lon / lat), and a project inventory merged from a branch. [notebooks/04_multi_geometry_demo.ipynb](notebooks/04_multi_geometry_demo.ipynb) attaches LOD0 footprints and LOD1 3D block models to NSI buildings and versions their revisions.

### Configuring the Spark session

`tools/ingest_nsi.py` builds the session from `SparkSettings`; defaults run Spark locally against an Iceberg JDBC catalog whose SQLite database is `<warehouse>/catalog.db`. The same knobs are exposed on the CLI so moving to a cluster or a managed catalog is configuration, not code:

```bash
# Local tuning
python tools/ingest_source.py --spec test/data/sources/nsi-2022-public.yaml \
    --input test/data/nsi.parquet --warehouse test/warehouse \
    --master "local[4]" --conf spark.driver.memory=8g

# Table layout overrides (applied when a table is created)
python tools/ingest_source.py --spec test/data/sources/nsi-2022-public.yaml \
    --input test/data/nsi.parquet --warehouse test/warehouse \
    --partition "geometries=bucket(16, building_id)" --write-order "geometries=building_id"
```

For cluster runs, `--master ""` defers to `spark-submit` / the cluster manager. `--catalog-type` + `--catalog-prop KEY=VALUE` select another Iceberg catalog: a shared Postgres JDBC catalog (`--catalog-prop uri=jdbc:postgresql://host/db`, with the Postgres driver added to the Spark packages), `rest` with `uri=...`, `glue`, or the single-writer `hadoop` catalog. `--warehouse` accepts an object-store URI, `--namespace` changes the table namespace, and `--conf` passes any other Spark setting. The `--input` file is still read from the local file system.

Warehouses written before 0.3.0 used the Hadoop catalog with tables at the catalog root. Reload them, or register their tables in the new catalog with `CALL rqm.system.register_table('rqm.inventory.buildings', '<path>/buildings/metadata/vN.metadata.json')`.

## License

Released under the [MIT License](LICENSE).
