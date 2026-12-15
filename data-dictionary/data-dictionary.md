# Risk Quantification Methodology (RQM) Data Model — Universal Building Schema — Data Dictionary

**Version:** 1.0.0 &nbsp;|&nbsp; **Companion:** `fema-ffrd/inland-consequences` &nbsp;|&nbsp; **Query engine:** Apache Sedona (Spark 4.1)

NSI-minimal edition: a focused, loadable schema for a single National Structure Inventory parquet ingest, with first-class multiple-geometry support (ADR-geometry) preserved so additional footprint sources can be attached beside each NSI point without a schema break. Component decomposition, attribute uncertainty, hazard links, DDFs, loss realizations, export contracts, provenance registry, and valid-time (bitemporal) history are deferred; re-entry points are documented in ADR-nsi-minimal. Inventory versions, branches, and the per-building change log follow ADR-versioning. Other building inventories load side by side with NSI, scoped by `source_ref` and registered in `sources`, per ADR-multi-source. Source fields with no `buildings` column, and the load and spec behind each building, live in `source_attributes`, `building_lineage`, and `source_specs` per ADR-source-sidecar-attributes. The previous full-coverage dictionary is preserved at `data-dictionary-full.yaml`.

## Contents

- **Domain A — Inventory (multi-source structures + first-class geometry)**
  - [`buildings`](#buildings)
  - [`geometries`](#geometries)
  - [`source_attributes`](#source_attributes)
  - [`building_lineage`](#building_lineage)
  - [`sources`](#sources)
  - [`source_specs`](#source_specs)
  - [`inventory_versions`](#inventory_versions)
  - [`inventory_changes`](#inventory_changes)

## Enumerations

- **`occupancy_type`**: `RES1`, `RES2`, `RES3A`, `RES3B`, `RES3C`, `RES3D`, `RES3E`, `RES3F`, `RES4`, `RES5`, `RES6`, `COM1`, `COM2`, `COM3`, `COM4`, `COM5`, `COM6`, `COM7`, `COM8`, `COM9`, `COM10`, `IND1`, `IND2`, `IND3`, `IND4`, `IND5`, `IND6`, `AGR1`, `GOV1`, `GOV2`, `EDU1`, `EDU2`, `REL1`
- **`damage_category`**: `RES`, `COM`, `IND`, `PUB`, `AGR`
- **`general_building_type`**: `W`, `M`, `C`, `S`, `MH`
- **`foundation_type`**: `S`, `C`, `B`, `P`, `F`, `W`, `I`
- **`vertical_datum`**: `NAVD88`, `NGVD29`, `UNKNOWN`
- **`value_basis`**: `replacement`, `depreciated`, `market`, `assessed`, `unknown`
- **`geometry_role`**: `point`, `footprint`, `envelope_3d`
- **`geometry_purpose`**: `computation`, `hazard_sampling`, `display`, `qc`
- **`version_kind`**: `release`, `edit`, `merge`
- **`change_kind`**: `added`, `removed`, `modified`
- **`source_kind`**: `national_inventory`, `local_inventory`, `commercial_inventory`, `project_inventory`, `field_survey`, `remote_sensing`, `other`

## Domain A — Inventory (multi-source structures + first-class geometry)

### `buildings`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per structure per source inventory.

Universal (source-agnostic) building schema (ADR-universal-building-schema). Every inventory, NSI included, maps onto these canonical columns through a user-provided YAML source spec (tools/sources.py): renames, Spark SQL expressions, code crosswalks, unit conversions, defaults. Names follow the inland-consequences / sphere-core target fields; units are US customary. Unmapped columns are NULL; source fields with no column here are carried in source_attributes. Sources sit side by side, scoped by source_ref, so one physical structure can appear once per source — aggregates across sources double count. Geometry lives in the `geometries` table. The primary key `building_id` is a hash of (source_ref, source_record_id) for every source, so ids are stable across re-ingests, releases, and spec changes. Loads MERGE a full replacement of one source into a branch; other sources are untouched, and earlier states stay readable through version tags (ADR-versioning). Physical layout: partitioned by `state_fips`, sorted by `census_block`; merge-on-read writes.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `building_id` | bigint | PK | NOT NULL | Stable primary key (unique, asserted in smoke tests): xxhash64(source_ref, source_record_id) with the sign bit set, so always negative. |
| `source_ref` | varchar(64) | FK → `sources.source_ref` | NOT NULL | Inventory the row came from (NSI, COUNTY-ASSESSOR, ...). Loads replace only their own source's rows. |
| `source_record_id` | varchar(128) |  | NOT NULL | Native id of the structure in its source (RQM-04), as text; integral ids without a decimal part (NSI: the fd_id). Unique per source_ref. |
| `occupancy_type` | varchar(16) |  | NOT NULL | Classification. Hazus occupancy class (enum occupancy_type; e.g. RES1, COM1, qualified RES1-1SNB). |
| `damage_category` | varchar(16) |  |  | Classification. Damage category (enum damage_category; RES, COM, IND, PUB, AGR). |
| `general_building_type` | varchar(8) |  |  | Classification. General construction type (enum general_building_type; W, M, C, S, MH). |
| `foundation_type` | varchar(8) |  |  | Classification. Foundation type (enum foundation_type; S slab, C crawlspace, B basement, P pier, F fill, W solid wall, I pile). |
| `number_stories` | real |  |  | Dimensions. Stories above grade (fractional allowed, e.g. 1.5). |
| `area` | double |  |  | Dimensions. Building floor area, square feet. |
| `footprint_area` | double |  |  | Dimensions. Footprint area, square feet. |
| `building_height` | real |  |  | Dimensions. Building height above grade, feet. |
| `year_built` | smallint |  |  | Dimensions. Year built (or a representative year for the structure). |
| `ground_elevation` | real |  |  | Elevations. Ground elevation at the structure, feet, in vertical_datum. |
| `first_floor_height` | real |  |  | Elevations. First-floor height above adjacent grade, feet. |
| `vertical_datum` | varchar(8) |  |  | Elevations. Vertical datum of ground_elevation (enum vertical_datum). |
| `building_cost` | double |  |  | Valuation. Structure value, USD, on value_basis. |
| `content_cost` | double |  |  | Valuation. Contents value, USD, on value_basis. |
| `inventory_cost` | double |  |  | Valuation. Business inventory value, USD, on value_basis. |
| `vehicle_cost` | double |  |  | Valuation. Vehicle value attributed to the structure, USD. |
| `value_basis` | varchar(16) |  |  | Valuation. Basis of the cost columns (enum value_basis), e.g. depreciated for the public NSI, replacement for insurance schedules. |
| `value_year` | smallint |  |  | Valuation. Price year of the cost columns. |
| `census_block` | varchar(15) |  |  | Location. Census block GEOID (15-digit FIPS) for community-level aggregation. |
| `county_fips` | varchar(5) |  |  | Location. 5-digit county FIPS; derived from census_block when the spec does not map it. |
| `state_fips` | varchar(2) |  |  | Location. 2-digit state FIPS; derived from census_block when the spec does not map it. Partition key. |
| `street_address` | text |  |  | Location. Street address. |
| `city` | text |  |  | Location. City or place name. |
| `zip_code` | varchar(10) |  |  | Location. ZIP code. |
| `longitude` | double |  |  | Location. WGS84 longitude of the selected computation point; always derived at load (not mappable). Denormalized for query convenience. |
| `latitude` | double |  |  | Location. WGS84 latitude of the selected computation point; always derived at load (not mappable). |
| `ingested_at` | timestamp |  | NOT NULL | When this row was last written: its insert, or the last load or edit that changed it. Version history lives in Iceberg snapshots + inventory_versions. |

### `geometries`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per (source, building, representation, level of detail, alternate) geometric record.

First-class geometry registry (ADR-geometry preserved). Each row holds one geometric representation of a building, stored as a native Iceberg v3 GEOMETRY with a column-level CRS of EPSG:3857; input in other CRSs is transformed. Every building has exactly one row with role='point', purpose='computation', is_selected_for_export=true. Polygon sources add a role='footprint' (lod 0), purpose='display' row, and 3D sources a role='envelope_3d' (lod 1-3) row: MULTIPOLYGON Z surfaces, Z in meters (ESRI MultiPatch, TIN, and PolyhedralSurface inputs are converted by GDAL). The computation point of a polygon or 3D source is ST_PointOnSurface of its 2D projection. A spec's `geometries:` list adds further representations (other columns or layers joined by native id), and geometry-only specs (attach_to) attach them to another source's buildings (ADR-universal-building-schema). Logical invariants: exactly one row per (building_id, purpose='computation') has is_selected_for_export=true; lod fits the role; envelope_3d rows have Z — enforced by the ingest and smoke tests (Iceberg does not enforce UNIQUE). Component-level geometry and valid-time history are deferred (ADR-nsi-minimal re-entry map). Versioned together with buildings (same tag per version); a change to any non-computation geometry is recorded in inventory_changes as geometry:<role>:lod<n>. A reload never overwrites is_selected_for_export, deletes only its own source's missing rows, and deletes rows from any source whose building is gone. Physical layout: unpartitioned by default (configurable via TableLayout in tools/ingest_nsi.py); merge-on-read writes.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `geometry_id` | bigint | PK | NOT NULL | Stable primary key: xxhash64 of the natural key (source_ref, building_id, role, purpose, lod, alt_group_key), so a geometry keeps its id across re-ingests and selection changes. The ingest refuses a write whose id collides with a different natural key. |
| `building_id` | bigint | FK → `buildings.building_id` | NOT NULL | Parent structure (logical FK; cascade behavior enforced by the ingest contract). |
| `role` | varchar(16) |  | NOT NULL | Geometry role (enum geometry_role): point | footprint | envelope_3d. |
| `purpose` | varchar(16) |  | NOT NULL | Why this representation exists (enum geometry_purpose): computation | hazard_sampling | display | qc. |
| `lod` | smallint |  | NOT NULL | CityGML-style level of detail: 0 for points and footprints, 1 (block), 2 (roof shapes), or 3 (detailed) for envelope_3d. |
| `is_selected_for_export` | boolean |  | NOT NULL | Exactly one TRUE per (building_id |
| `alt_group_key` | varchar(64) |  |  | Groups competing alternates at the same (building_id |
| `source_ref` | varchar(64) |  |  | Source that wrote the geometry: its sources.source_ref (the building's own source, or a geometry-only source attached to it), or <source_ref>:<subcode> when the spec names a subcode column (NSI:P, NSI:H). Part of the geometry_id natural key. |
| `crs` | varchar(16) |  | NOT NULL | EPSG string for this row's geometry; must equal the geom column CRS (EPSG:3857), so alternates are reprojected on load. |
| `geom` | geometry |  | NOT NULL | Native Iceberg v3 GEOMETRY(EPSG:3857); Point for role='point', Polygon/MultiPolygon for role='footprint', Polygon/MultiPolygon Z (Z in meters) for role='envelope_3d'. Sedona reads it via ST_GeomFromWKB(spark_st_asbinary(geom)). |
| `ingested_at` | timestamp |  | NOT NULL | When this row was last written (insert, or a load that changed its point or CRS). |

### `source_attributes`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** At most one row per building (buildings with at least one sidecar value).

Source-native fields that have no canonical buildings column (e.g. a portfolio's policy term or premium, NSI's population and FIRM fields), carried through verbatim from the spec's `sidecar:` block (ADR-source-sidecar-attributes). Keyed by buildings.building_id and written by the same scoped load as buildings: a reload upserts the source's rows and deletes rows of its buildings that are gone or have no sidecar value left; other sources are never touched. A spec without a sidecar block writes no rows. Versioned and branched with buildings (same tag per version); a commit deletes rows whose building an edit removed. Physical layout: partitioned by source_ref, sorted by building_id; merge-on-read writes.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `building_id` | bigint | PK | NOT NULL | The building (1:1). |
| `source_ref` | varchar(64) | FK → `sources.source_ref` | NOT NULL | Equals buildings.source_ref of the same building. |
| `source_record_id` | text |  |  | Native id of the structure in its source |
| `attributes` | map<varchar, varchar> |  | NOT NULL | Sidecar output key -> CAST(source value AS STRING). A NULL source value leaves the key out (present means the source had a value). Read typed with the declared type in sources.sidecar_schema, e.g. CAST(attributes['premium_usd'] AS DOUBLE). |
| `ingested_at` | timestamp |  | NOT NULL | When the row was last written (insert |

### `building_lineage`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per building.

Canonical-field lineage (ADR-source-sidecar-attributes): which load (version) and which exact mapping spec produced each building's buildings columns. Follow spec_sha256 to source_specs and read the spec's `fields` rule for a column (from / expr / map / default) to learn which source column populated it (tools/sidecar.py source_of). Points at the last load that added or changed the building: a reload rewrites only the rows of buildings whose buildings columns it changed (compared against the pre-load snapshot), so a new spec reaches only the buildings whose values it changes; edits do not rewrite it. Versioned and branched with buildings; a commit deletes rows whose building an edit removed. Physical layout: partitioned by source_ref, sorted by building_id; merge-on-read writes.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `building_id` | bigint | PK | NOT NULL | The building (1:1). |
| `source_ref` | varchar(64) | FK → `sources.source_ref` | NOT NULL | Equals buildings.source_ref of the same building. |
| `source_record_id` | text |  |  | Native id of the structure in its source |
| `source_version_name` | varchar(100) | FK → `inventory_versions.version_name` |  | Version of the last load that added or changed the building. A load given its version records it directly; otherwise the next commit on the branch fills it in. |
| `spec_sha256` | varchar(64) | FK → `source_specs.spec_sha256` | NOT NULL | The spec of the last load that added or changed the building; its fields block produced the buildings columns. |
| `ingested_at` | timestamp |  | NOT NULL | When the row was last written. |

### `sources`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per source inventory (dataset lineage).

Registry of the inventories loaded into buildings (ADR-multi-source). A source_ref names a dataset lineage (NSI, COUNTY-ASSESSOR, ...) that stays the same across its releases; releases are told apart by version name and inventory_versions.source_uri. Upserted from the source's YAML mapping spec on every load, on main only (not versioned or branched), and never deleted, so every version's buildings.source_ref values resolve. Geometry-only sources (attach_to) are registered too.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `source_ref` | varchar(64) | PK | NOT NULL | Source identifier; upper-case letters, digits, ".", "_", "-" (starts with a letter or digit). No value is reserved: NSI is a source like any other. |
| `source_name` | varchar(200) |  | NOT NULL | Human-readable name. |
| `source_kind` | varchar(32) |  | NOT NULL | Enum source_kind: national_inventory, local_inventory, commercial_inventory, project_inventory, field_survey, remote_sensing, or other. |
| `description` | text |  |  | Free text. |
| `spec_sha256` | varchar(64) | FK → `source_specs.spec_sha256` |  | Canonical SHA-256 of the mapping spec last used to load the source (ADR-source-sidecar-attributes). |
| `updated_at` | timestamp |  | NOT NULL | When the row was last written. |
| `sidecar_schema` | map<varchar, varchar> |  |  | Sidecar output key -> declared type (string, double, bigint, boolean, timestamp, date) from the spec's sidecar block; NULL if the source carries no sidecar fields. |

### `source_specs`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per distinct mapping spec (by canonical hash).

Immutable registry of every YAML mapping spec a load has used (ADR-source-sidecar-attributes). A spec is identified by spec_sha256, the SHA-256 of its canonical JSON (keys sorted recursively, compact separators), so reformatting the YAML keeps the hash and any semantic change gives a new row. The canonical document itself is stored, so "which source column produced buildings.building_cost for this building?" is answerable from the warehouse alone (building_lineage -> source_specs). Append-only, on main only (not versioned or branched), never deleted. sha2(spec_document, 256) = spec_sha256 is checked by versioning.check_consistency.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `spec_sha256` | varchar(64) | PK | NOT NULL | SHA-256 of spec_document. |
| `source_ref` | varchar(64) | FK → `sources.source_ref` | NOT NULL | Source the spec was authored for. |
| `spec_uri` | text |  |  | Where the authored YAML lived when first registered (repo-relative or absolute path). Informational; spec_document is authoritative. |
| `spec_document` | text |  | NOT NULL | Canonical JSON of the spec (tools/sources.py canonical_document). |
| `registered_at` | timestamp |  | NOT NULL | First time the spec was seen. |

### `inventory_versions`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per named inventory version.

Version registry (ADR-versioning). Each row names an immutable state of the inventory: `version_name` is also an Iceberg tag on `buildings`, `geometries`, `source_attributes`, and `building_lineage` pointing at the recorded snapshots, so the version reads as `SELECT … FROM rqm.inventory.buildings VERSION AS OF '<version_name>'`. Records who committed it, why, from which input, on which branch, its lineage (parent and merged versions), and change counts relative to the parent. Written last when a version is committed, so a version exists only once registered; a tag without a row is an incomplete commit.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `version_name` | varchar(100) | PK | NOT NULL | Version name; also the Iceberg tag name. Letters, digits, ".", "_", "-". |
| `parent_version` | varchar(100) | FK → `inventory_versions.version_name` |  | Version this one was derived from (NULL for a root load). For merges |
| `merged_version` | varchar(100) | FK → `inventory_versions.version_name` |  | For kind=merge: the branch version merged in. |
| `branch` | varchar(100) |  | NOT NULL | Iceberg branch the version was committed on (main or a project branch). |
| `kind` | varchar(16) |  | NOT NULL | Enum version_kind: release, edit, or merge. |
| `source_ref` | varchar(64) | FK → `sources.source_ref` |  | Source a release loaded (ADR-multi-source); NULL for edits and merges. |
| `source_uri` | text |  |  | Input file loaded for the version (NULL for in-place edits and merges). |
| `source_sha256` | varchar(64) |  |  | SHA-256 of the input file. |
| `editor` | varchar(100) |  | NOT NULL | Who committed the version (RQM-16). |
| `reason` | text |  |  | Why the version was committed (RQM-16). |
| `buildings_snapshot_id` | bigint |  | NOT NULL | Iceberg snapshot of buildings tagged with version_name. |
| `geometries_snapshot_id` | bigint |  | NOT NULL | Iceberg snapshot of geometries tagged with version_name. |
| `source_attributes_snapshot_id` | bigint |  |  | Iceberg snapshot of source_attributes tagged with version_name. Versions committed before the table existed point at its empty root snapshot (filled in by the schema migration). |
| `building_lineage_snapshot_id` | bigint |  |  | Iceberg snapshot of building_lineage tagged with version_name (versions older than the table: its empty root snapshot). |
| `n_buildings` | bigint |  | NOT NULL | Buildings in the version. |
| `n_added` | bigint |  | NOT NULL | Buildings added relative to parent_version (all of them for a root version). |
| `n_removed` | bigint |  | NOT NULL | Buildings removed relative to parent_version. |
| `n_changed` | bigint |  | NOT NULL | Buildings whose attributes or geometries changed relative to parent_version. |
| `created_at` | timestamp |  | NOT NULL | When the version was committed (record time). |

### `inventory_changes`
**Storage:** Iceberg (via Apache Sedona) &nbsp;|&nbsp; **Grain:** One row per (version, building) added, removed, or modified relative to the version's parent.

Per-building change log (ADR-versioning), attributed through inventory_versions (editor, reason, created_at). Answers "which versions changed building X, how, and who did it" without scanning table history. Root versions have no rows; every building in them counts as added. Counts per version equal the registry's n_added / n_removed / n_changed.

| Column | Type | Key | Null | Description |
|---|---|---|---|---|
| `version_name` | varchar(100) | PK | NOT NULL | Version that made the change. |
| `building_id` | bigint | PK | NOT NULL | Changed building (logical FK; a removed building is absent from the head but present in earlier versions). |
| `change_kind` | varchar(16) |  | NOT NULL | Enum change_kind: added, removed, or modified. |
| `changed_columns` | varchar[] |  |  | For modified rows: the buildings columns that changed, geom when the selected computation geometry changed, and geometry:<role>:lod<n> for each other geometry of the building that was added, changed, or removed. |
