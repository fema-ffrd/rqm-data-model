# ADR — Universal Building Schema (data model 1.0)

**ID:** ADR-universal-building-schema
**Status:** Accepted
**Date:** 2026-12-15
**Supersedes in part:** [ADR-nsi-minimal](ADR-nsi-minimal.md) (the NSI field set as the `buildings` schema; rule 7), [ADR-multi-source](ADR-multi-source.md) (§1 NSI native ids, §4 "the NSI field set is the shared schema" and the built-in NSI spec, §5 migration), [ADR-source-sidecar-attributes](ADR-source-sidecar-attributes.md) (§7 NSI lineage backfill)
**Builds on:** [ADR-versioning](ADR-versioning.md), [ADR-multi-source](ADR-multi-source.md), [ADR-source-sidecar-attributes](ADR-source-sidecar-attributes.md)
**Serves user stories:** RQM-01 (point, 2D, and 3D representations), RQM-04 (any inventory, native ids kept), RQM-06 (calculation-ready exports), RQM-07 (traceability), RQM-10 (extensibility)
**Implementation:** `tools/schema.sql`, `tools/sources.py`, `tools/ingest_source.py`, `tools/ingest_nsi.py`, `tools/versioning.py`, `tools/profiles.py`, `tools/profiles/*.yaml`, `tools/sidecar.py`, `tools/rqm_version.py`
**Tests / demo:** `test/test_sources.py`, `test/test_nsi_ingest.py`, `test/test_multi_geometry.py`, `test/test_multi_source.py`, `test/test_versioning.py`, `notebooks/04_multi_geometry_demo.ipynb`; specs `test/data/sources/nsi-2022-public.yaml`, `test/data/sources/rockwall-lod.yaml`

## Context

Up to 0.5 the `buildings` columns *were* the NSI field set (46 columns, including NSI-only ones such as `ornl_*`, `crerank`, and `pop2am*`), and NSI was a privileged source:

- a built-in spec (`tools/sources/nsi.yaml`);
- native ids (`building_id = fd_id`, rule 7);
- a reserved `NSI` source_ref;
- `conform_buildings` defaults that assumed NSI;
- an NSI-only lineage backfill.

Every other inventory mapped onto NSI's column names. That got the three demos working, but it ties the model to one publisher's schema. When NSI itself changes, for example between the 2022 public release (`occtype`, `val_struct`) and the FEMA-enhanced release (`OCCTYPE`, `Hazus_Building_Values`), the result is a schema problem rather than a mapping problem. Geometry was limited to points and 2D footprints. A geometry-only layer, such as LOD1 MultiPatch block models keyed by an NSI `FD_ID`, could not attach to another source's buildings.

The long-term goal is a model agnostic to any building inventory. The companion `fema-ffrd/inland-consequences` already defines source-agnostic target fields for its Base Buildings class (`occupancy_type`, `first_floor_height`, `foundation_type`, `number_stories`, `area`, `building_cost`, …), together with per-source field mappings.

## Decision

**Every inventory, NSI included, is normalized through a user-provided YAML spec onto one canonical, source-agnostic building schema.** No source is built in or privileged. The existing engine is reused unchanged: scoped MERGE loads, sidecar attributes, lineage, and tags / branches / merges. No new tables are added.

### 1. Canonical `buildings` columns

Names follow the inland-consequences / sphere-core target fields. Units are US customary. The schema holds five typed groups:

| Group | Columns |
|---|---|
| Identity (computed) | `building_id`, `source_ref`, `source_record_id`, `ingested_at` |
| Classification | `occupancy_type` (NOT NULL), `damage_category`, `general_building_type`, `foundation_type` |
| Dimensions | `number_stories` (FLOAT, so 1.5 is allowed), `area` (sq ft), `footprint_area` (sq ft), `building_height` (ft), `year_built` |
| Elevations | `ground_elevation` (ft), `first_floor_height` (ft above grade), `vertical_datum` |
| Valuation | `building_cost`, `content_cost`, `inventory_cost`, `vehicle_cost` (USD), `value_basis`, `value_year` |
| Location | `census_block`, `county_fips`, `state_fips`, `street_address`, `city`, `zip_code`, `longitude`, `latitude` |

**Derived columns**
- `longitude` / `latitude` are always derived (WGS84) from the selected computation point. They cannot be mapped.
- When a spec leaves `state_fips` / `county_fips` unmapped, they are derived from `census_block`.

**Physical layout**
- `buildings` is partitioned by `state_fips` and sorted by `census_block`.

**Vocabularies**
- The most granular codes are stored:
  - Hazus occupancy, with qualified codes such as `RES1-1SNB` accepted;
  - `foundation_type` S/C/B/P/F/W/I (W and I are new);
  - `general_building_type` W/M/C/S/MH (NSI's `H` maps to `MH`);
  - `vertical_datum` NAVD88/NGVD29/UNKNOWN;
  - `value_basis` replacement/depreciated/market/assessed/unknown.
- Coarser tool vocabularies, such as the inland SLAB/SHALLOW/BASEMENT/PILE foundation types, are applied by export profiles (§5).

**What is left out of the typed core**
- Population, FIRM context, NSI indices, ORNL estimates, and cross-reference ids (`bid`, `usastrucid`, …) are not core columns.
- A spec keeps them through its `sidecar:` block (`source_attributes`, unchanged).

### 2. Identity: hashed ids for every source

`building_id = xxhash64(source_ref, source_record_id) | sign bit` for every source, NSI included. `source_record_id` is the native id as text; integral ids carry no decimal part, so `127598931`, `"127598931"`, and `127598931.0` all match.

**Removed**
- `id.scheme`;
- the `builtin` flag;
- the reserved `NSI` / `NSI-*` source_refs;
- rule 7's `building_id = fd_id`.

Rule 7 is now uniform: every row's `building_id` is the hash.

**Stability**
- `source_ref` names a dataset lineage. NSI 2022 and a later NSI release load under the same `source_ref` with different specs.
- Ids therefore stay stable across releases and spec changes, and diffs show real changes.

**Geometry source_refs**
- With nothing reserved, a source could be called `NSI-LOD`, so the subcode separator in `geometries.source_ref` is now `:` (`NSI:P`, `NSI:H`).
- `:` is not a `source_ref` character, so geometry scopes of different sources never overlap.

### 3. Spec grammar additions

Specs keep their 0.x shape; only target names change.

**Units**
- Field rules gain an optional `unit:` for the measured columns: length `in`/`ft`/`m`/`cm`, area `sqft`/`m2`.
- The value is converted to the canonical unit before the cast. A `default` is in the canonical unit.

**FileGDB input**
- New `filegdb` input format (`.gdb`, or a `.gdb.zip` that is extracted once).
- Layers are read through pyogrio. MultiPatch, TIN, and PolyhedralSurface layers are converted to `MULTIPOLYGON Z` by GDAL's `ogr2ogr`, since neither pyogrio nor JTS (Sedona) reads those types.

**3D primary geometry**
- `input.geometry` accepts `kind: surface_3d` with `lod` (1–3) and `z_unit` (`m` default, or `ft`).
- Its computation point is `ST_PointOnSurface(ST_Force2D(geom))`.

**Additional representations: `geometries:`**

```yaml
geometries:
  - {column: footprint_wkb, kind: polygon}                 # another column of the input rows
  - {layer: models, kind: surface_3d, lod: 2, key: BLDG_ID} # another layer, joined by native id
```

Each entry has these keys:
- `kind`: `point` | `polygon` | `surface_3d`, stored as role `point` / `footprint` / `envelope_3d`;
- `lod`, `purpose` (default `display`; the computation point always comes from `input.geometry`), `crs`, and `z_unit`;
- `on_unmatched`: `error` by default, or `skip`.

Validation rejects two entries, or an entry and the primary display geometry, that write the same `(role, purpose, lod)`.

**Geometry-only specs (`attach_to`)**
- A spec with `attach_to: <SOURCE>` has no `id`, `fields`, `sidecar`, or `input.geometry`.
- Each `geometries:` entry attaches a representation to the buildings of `<SOURCE>`, matched by `key` against their `source_record_id`.
- These specs register in `sources` / `source_specs`, skip the buildings, sidecar, and lineage MERGEs, and write geometries under their own `source_ref`.
- So a reload fully replaces only their geometries. Reloading the buildings' source never touches them, and removing a building removes them.

```yaml
source_ref: ROCKWALL-LOD
attach_to: NSI
input: {format: filegdb, crs: EPSG:3857}
geometries:
  - {layer: RockwallArea_NSI_1pct_50Buildings_LOD0, kind: polygon, lod: 0, key: FD_ID}
  - {layer: RockwallArea_NSI_1pct_50Buildings_LOD1, kind: surface_3d, lod: 1, key: FD_ID}
```

**Release-drift report**
- `load_source` reports `unreferenced_columns`: input columns the spec does not read, by name or inside an `expr`.
- It replaces the NSI-only drift check. A new release of any source that adds fields is flagged instead of silently dropped.

### 4. Geometry model

**New column and roles**
- `geometries.lod SMALLINT NOT NULL` uses CityGML levels: 0 for points and footprints, 1 for a block, 2 for roof shapes, 3 for detailed models.
- The role enum gains `envelope_3d`, the name ADR-nsi-minimal reserved for re-entry.
- `lod` joins the `geometry_id` natural key: `(source_ref, building_id, role, purpose, lod, alt_group_key)`.

**3D storage**
- 3D geometry is stored natively as `MULTIPOLYGON Z` surfaces, one polygon per face, in the existing `GEOMETRY(3857)` column, with Z in meters (`z_unit` converts). Points keep any Z exactly as the source publishes it (NSI: ground elevation in feet), so the NSI `shape` round-trips byte for byte.
- Verified on Spark 4.1 / Iceberg 1.12: the WKB round-trips byte for byte, and Sedona reads `ST_NDims = 3`.
- 3D faces are not valid 2D polygons, so `ST_IsValid` does not apply to `envelope_3d` rows.
- CityJSON / 3DCityDB exports (RQM-18) can rebuild a MultiSurface from these rows.

**Invariants**
- Rule 3 is extended: `envelope_3d` geometries must be (Multi)Polygon with Z.
- `lod` must fit the role.
- Rules 1 and 2 (one selected computation point per building) are unchanged.

### 5. Export profiles (RQM-06)

A profile is the mirror image of a spec: it maps canonical columns onto a tool's layout at export (`tools/profiles.py`).

```yaml
profile: inland-consequences
geometry: {as: none}                      # wkb | wkt | lonlat | none, any role / purpose / lod
columns:
  id: {from: building_id, type: string}
  foundation_type: {from: foundation_type, map: {S: SLAB, C: SHALLOW, P: SHALLOW, W: SHALLOW, B: BASEMENT, F: BASEMENT, I: PILE}}
  pop2amu65: {sidecar: pop2amu65, type: bigint}
```

**Rule grammar**
- A column rule is exactly one of:
  - `from`: a canonical column;
  - `expr`: Spark SQL over the canonical columns;
  - `sidecar`: a `source_attributes` key.
- Any rule can add `map`, `default`, and `type`.

**Bundled profiles**
- `inland-consequences`.
- `nsi-2022`: the NSI layout, rebuilt from canonical columns plus the NSI spec's sidecar. It is used for back-compatibility and tested to reproduce the NSI sample's values and `shape` bytes.

**Interface**
- `export_version(..., profile=)` and `rqm_version.py export … --profile NAME_OR_PATH`.
- The manifest records `profile` and `profile_sha256`, hashed like specs.
- Without a profile, exports are the canonical columns, as before.

### 6. Versioning

The model is unchanged: tags and branches on the four versioned tables, merges, sidecar and lineage semantics, and the registry.

**Changes**
- **Change log.** `diff_versions` / `inventory_changes` also compare each building's non-computation geometries, keyed by `geometry_id` and compared on WKB, `lod`, and the other compared columns. They record `geometry:<role>:lod<n>` in `changed_columns`, and a geometry-only change counts as `modified`. Without this, an attach load (LOD0 / LOD1) would commit a version with no recorded changes. Three-way merge conflict detection already covered every geometry row.
- **Removed.** The NSI conform defaults: `conform_buildings` now only fills columns missing from an older 1.x tag with NULL. Also removed: `_backfill_nsi_lineage` and the NSI identity check.

### 7. Clean break

Data model 1.0 has no migration code.

- `buildings` and `geometries` carry `TBLPROPERTIES 'rqm.schema-version' = '1.0'`.
- `apply_schema` refuses a warehouse whose `buildings` table lacks that property (`SchemaVersionError`, raised before anything is written). Such warehouses are recreated and every source reloaded through its spec.
- The demo notebooks recreate their shared warehouse in `01_setup_demo.ipynb`.

## Consequences

**Code and CLIs**
- `ingest_nsi.py` keeps its name but only holds the shared Spark, catalog, and schema infrastructure. Its NSI loaders and CLI are gone. `ingest_source.py --spec nsi.yaml --input nsi.parquet` loads NSI and gains `--partition` / `--write-order`. Renaming the module is a possible follow-up.
- NSI queries use canonical names (`occupancy_type`, `building_cost`, `census_block`, …). NSI-only fields are read from `source_attributes`, typed via `sources.sidecar_schema`, or through the `nsi-2022` profile.

**Costs**
- Every NSI building now has a sidecar row of 27 keys. That is below the ~50-key MAP-vs-EAV switch criterion of ADR-source-sidecar-attributes. The reload change predicate (`to_json` of the sorted map entries) runs over every NSI row. If a national reload measures slow, compare a stored hash of the map instead.
- Each commit also diffs the non-computation geometries of the two states.

**Known limitations**
- **Source no-data codes.** Sentinels such as NSI's `bldheight = -1` or `static_bfe = -9999` pass through as values. A spec can null them with an `expr` (e.g. `NULLIF(bldheight, -1)`); generic no-data handling is a follow-up.
- **Geometry lineage.** Geometry rows trace to their spec only through `geometries.source_ref → sources.spec_sha256` (the spec last used). Per-geometry spec lineage is a follow-up (RQM-07).
- **3D Z datum.** The vertical datum of 3D Z values is declared in the spec only; `vertical_datum` covers attribute elevations.
- **Cross-reference ids.** Ids such as UBID `bid` and `usastrucid` sit in the sidecar. They are candidates for typed columns once cross-source matching is designed (ADR-multi-source §7).
- **Attach keys.** Attach keys are matched as normalized text. Keys stored as floats with fractional parts are not supported.

## Alternatives considered

- **Keep NSI's field set and names as the shared schema.** Rejected: it ties every source to one publisher, and NSI's own release drift becomes a schema change.
- **Keep native integer ids for NSI** (or let any spec opt into them). Rejected: two id regimes, a reserved source, and rule 7 special cases. Hashing costs one clean break and makes every source equal.
- **Migrate 0.x warehouses in place.** Rejected: re-keying every NSI building and renaming every column rewrites all history anyway. Recreating the warehouse from specs is simpler and reproducible.
- **A separate `geom_3d BINARY` column for 3D.** The fallback, had the native GEOMETRY column not round-tripped MultiPolygon Z. It did, so one geometry column serves every LOD.
- **Store tool vocabularies directly** (inland SLAB/SHALLOW/…). Rejected: lossy (P, W, and C collapse to SHALLOW). The granular codes are kept, and profiles map them.
- **Valuation or location codes in the sidecar.** Rejected: inland-consequences needs costs on a known basis, and the state partition needs a location code. Both are typed core columns.
- **Separate tables per attribute group** (valuation, population, …). Rejected for now: no group has more than one value per building yet. Re-entry is additive if, for example, several valuation estimates per building are needed.

## Out of scope

- Cross-source matching and conflation (ADR-multi-source §7).
- Building parts and components (RQM-05 / RQM-13); `component_id` on `geometries` remains the re-entry point.
- Deriving LOD1 blocks by extruding footprints by height.
- Restricted-source handling (ADR-restricted-sources, proposed).
