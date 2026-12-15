-- =============================================================================
-- RQM Universal Building Schema (data model 1.0) — Apache Iceberg v3 DDL
-- (Spark SQL dialect)
-- -----------------------------------------------------------------------------
-- Executed against a Sedona-registered Spark 4.1 session with an Iceberg catalog
-- named `rqm` (configured in tools/ingest_nsi.py / test/conftest.py).
--
-- Tables use Iceberg format-version 3 so `geometries.geom` is a native
-- GEOMETRY column. Partition specs and write orders are not declared here:
-- `apply_schema` appends them at creation from `TableLayout`
-- (DEFAULT_LAYOUTS in tools/ingest_nsi.py).
--
-- Iceberg does not enforce PRIMARY KEY / FOREIGN KEY / NOT NULL in the same
-- way a relational engine does; those are declared here for documentation and
-- enforced by the ingest script + smoke tests. Column names, types, and order
-- mirror data-dictionary/data-dictionary.yaml.
-- =============================================================================
-- Every table lives in the `inventory` namespace of the Iceberg catalog `rqm`
-- (REST catalogs reject tables at the catalog root). `apply_schema` rewrites
-- the `rqm.inventory` prefix to the configured catalog and namespace. The
-- CREATE NAMESPACE is catalog-qualified, so it runs against the Iceberg
-- catalog rather than Spark's session catalog.
--
-- buildings and geometries use merge-on-read row-level writes: a versioned
-- re-ingest (MERGE) or edit records Iceberg v3 deletion vectors instead of
-- rewriting whole data files, so each version stores only what changed.
-- Versions themselves are Iceberg tags; see docs/decisions/ADR-versioning.md.
-- =============================================================================

CREATE NAMESPACE IF NOT EXISTS rqm.inventory;

-- Data model 1.0 (ADR-universal-building-schema) is a clean break:
-- `apply_schema` refuses a warehouse whose buildings table predates it (no
-- 'rqm.schema-version' property); recreate such warehouses. Columns added to
-- an existing 1.x table after its creation are migrated by `apply_schema`
-- (ALTER TABLE ADD COLUMN, in DDL position, nullable): Iceberg cannot add a
-- required column, and Spark 4.1 does not support column defaults, so
-- readers fill missing columns with NULL (`ingest_nsi.conform_buildings`).

-- -----------------------------------------------------------------------------
-- buildings: one row per structure per source inventory, on the universal
-- (source-agnostic) building schema (ADR-universal-building-schema). Every
-- inventory, NSI included, maps onto these columns through a user-provided
-- YAML spec (tools/sources.py); unmapped columns are NULL, and source fields
-- with no column here go to source_attributes. Names follow the
-- inland-consequences / sphere-core target fields; units are US customary
-- (feet, square feet, USD).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.buildings (
    building_id           BIGINT    NOT NULL COMMENT 'Stable PK: xxhash64(source_ref, source_record_id) with the sign bit set (always negative), for every source.',
    source_ref            STRING    NOT NULL COMMENT 'FK -> sources.source_ref: the inventory this row came from.',
    source_record_id      STRING    NOT NULL COMMENT 'Native id of the structure in its source, as a string (integral ids without a decimal part).',
    occupancy_type        STRING    NOT NULL COMMENT 'Hazus occupancy class (enum occupancy_type; qualified codes such as RES1-1SNB allowed).',
    damage_category       STRING             COMMENT 'Damage category (enum damage_category: RES, COM, IND, PUB, AGR).',
    general_building_type STRING             COMMENT 'General construction type (enum general_building_type: W, M, C, S, MH).',
    foundation_type       STRING             COMMENT 'Foundation type (enum foundation_type: S, C, B, P, F, W, I).',
    number_stories        FLOAT              COMMENT 'Number of stories above grade (fractional allowed, e.g. 1.5).',
    area                  DOUBLE             COMMENT 'Building floor area, square feet.',
    footprint_area        DOUBLE             COMMENT 'Footprint area, square feet.',
    building_height       FLOAT              COMMENT 'Building height above grade, feet.',
    year_built            SMALLINT           COMMENT 'Year built (or a representative year for the structure).',
    ground_elevation      FLOAT              COMMENT 'Ground elevation at the structure, feet, in vertical_datum.',
    first_floor_height    FLOAT              COMMENT 'First-floor height above adjacent grade, feet.',
    vertical_datum        STRING             COMMENT 'Vertical datum of ground_elevation (enum vertical_datum: NAVD88, NGVD29, UNKNOWN).',
    building_cost         DOUBLE             COMMENT 'Structure value, USD (basis: value_basis).',
    content_cost          DOUBLE             COMMENT 'Contents value, USD (basis: value_basis).',
    inventory_cost        DOUBLE             COMMENT 'Business inventory value, USD (basis: value_basis).',
    vehicle_cost          DOUBLE             COMMENT 'Vehicle value attributed to the structure, USD.',
    value_basis           STRING             COMMENT 'Valuation basis of the cost columns (enum value_basis: replacement, depreciated, market, assessed, unknown).',
    value_year            SMALLINT           COMMENT 'Price year of the cost columns.',
    census_block          STRING             COMMENT 'Census block GEOID (15-digit FIPS).',
    county_fips           STRING             COMMENT '5-digit county FIPS; derived from census_block when unmapped.',
    state_fips            STRING             COMMENT '2-digit state FIPS; derived from census_block when unmapped. Partition key.',
    street_address        STRING             COMMENT 'Street address.',
    city                  STRING             COMMENT 'City or place name.',
    zip_code              STRING             COMMENT 'ZIP code.',
    longitude             DOUBLE             COMMENT 'WGS84 longitude of the selected computation point (always derived at load).',
    latitude              DOUBLE             COMMENT 'WGS84 latitude of the selected computation point (always derived at load).',
    ingested_at           TIMESTAMP NOT NULL COMMENT 'When this row was last written (insert, or update by a load that changed it).'
) USING iceberg
TBLPROPERTIES (
    'format-version'     = '3',
    'rqm.schema-version' = '1.0',
    'write.delete.mode'  = 'merge-on-read',
    'write.update.mode'  = 'merge-on-read',
    'write.merge.mode'   = 'merge-on-read'
);

-- -----------------------------------------------------------------------------
-- geometries: first-class geometry. One row per (source, building,
-- representation, level of detail, alternate). Every building has one
-- role='point', purpose='computation' row; polygon sources add a
-- role='footprint' row (lod 0), 3D sources a role='envelope_3d' row (lod
-- 1-3, MULTIPOLYGON Z surfaces), and geometry-only specs attach further
-- representations to buildings of another source.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.geometries (
    geometry_id            BIGINT    NOT NULL COMMENT 'Stable PK: xxhash64 of (source_ref, building_id, role, purpose, lod, alt_group_key); same id on every re-ingest.',
    building_id            BIGINT    NOT NULL COMMENT 'FK -> buildings.building_id (logical).',
    role                   STRING    NOT NULL COMMENT 'point | footprint | envelope_3d (enum geometry_role).',
    purpose                STRING    NOT NULL COMMENT 'computation | hazard_sampling | display | qc.',
    lod                    SMALLINT  NOT NULL COMMENT 'CityGML-style level of detail: 0 for points and footprints, 1-3 for envelope_3d.',
    is_selected_for_export BOOLEAN   NOT NULL COMMENT 'Exactly one TRUE per (building_id, purpose=computation).',
    alt_group_key          STRING             COMMENT 'Groups alternates at the same (building_id, role).',
    source_ref             STRING             COMMENT 'Source that wrote the geometry: its sources.source_ref, or <source_ref>:<subcode> when the spec names a subcode column.',
    crs                    STRING    NOT NULL COMMENT 'EPSG string for the geometry in this row; must equal the geom column CRS (EPSG:3857).',
    geom                   GEOMETRY(3857) NOT NULL COMMENT 'Native Iceberg v3 geometry, EPSG:3857 (envelope_3d Z in meters; point Z kept as the source publishes it). Sedona reads via ST_GeomFromWKB(spark_st_asbinary(geom)); writes via spark_st_setsrid(spark_st_geomfromwkb(wkb), 3857).',
    ingested_at            TIMESTAMP NOT NULL COMMENT 'When this row was last written (insert, or update by a load that changed it).'
) USING iceberg
TBLPROPERTIES (
    'format-version'     = '3',
    'rqm.schema-version' = '1.0',
    'write.delete.mode'  = 'merge-on-read',
    'write.update.mode'  = 'merge-on-read',
    'write.merge.mode'   = 'merge-on-read'
);

-- -----------------------------------------------------------------------------
-- source_attributes: source-native fields with no buildings column, carried
-- through verbatim from the spec's `sidecar:` block
-- (ADR-source-sidecar-attributes). At most one row per building, keyed like
-- buildings and written by the same scoped load; versioned (tagged and
-- branched) with buildings.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.source_attributes (
    building_id      BIGINT    NOT NULL COMMENT 'PK; FK -> buildings.building_id (1:1, at most one sidecar row per building).',
    source_ref       STRING    NOT NULL COMMENT 'FK -> sources.source_ref; equals buildings.source_ref of the same building.',
    source_record_id STRING             COMMENT 'Native id of the structure in its source, denormalized from buildings.',
    attributes       MAP<STRING, STRING> NOT NULL COMMENT 'Sidecar output key -> CAST(source value AS STRING); keys whose source value is NULL are omitted. Declared types: sources.sidecar_schema.',
    ingested_at      TIMESTAMP NOT NULL COMMENT 'When this row was last written.'
) USING iceberg
TBLPROPERTIES (
    'format-version'    = '3',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode'  = 'merge-on-read'
);

-- -----------------------------------------------------------------------------
-- building_lineage: which load and which exact spec produced each building's
-- buildings columns (ADR-source-sidecar-attributes). One row per building,
-- naming the last load that added or changed it: a reload rewrites only the
-- rows of buildings whose values it changed. Versioned with buildings.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.building_lineage (
    building_id         BIGINT    NOT NULL COMMENT 'PK; FK -> buildings.building_id (1:1).',
    source_ref          STRING    NOT NULL COMMENT 'FK -> sources.source_ref; equals buildings.source_ref of the same building.',
    source_record_id    STRING             COMMENT 'Native id of the structure in its source, denormalized from buildings.',
    source_version_name STRING             COMMENT 'FK -> inventory_versions.version_name: the version of the last load that added or changed this building. NULL until the load is committed (commit_version fills it in).',
    spec_sha256         STRING    NOT NULL COMMENT 'FK -> source_specs.spec_sha256: the spec of the last load that added or changed this building (its fields block produced the buildings columns).',
    ingested_at         TIMESTAMP NOT NULL COMMENT 'When this row was last written.'
) USING iceberg
TBLPROPERTIES (
    'format-version'    = '3',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode'  = 'merge-on-read'
);

-- -----------------------------------------------------------------------------
-- sources: registry of the inventories loaded into buildings (ADR-multi-source).
-- Upserted from the source's YAML spec on every load, on main only (never
-- branched), and never deleted, so every version's source_ref values resolve.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.sources (
    source_ref   STRING    NOT NULL COMMENT 'PK; matches buildings.source_ref. Upper-case letters, digits, ".", "_", "-"; names a dataset lineage, stable across releases.',
    source_name  STRING    NOT NULL COMMENT 'Human-readable name.',
    source_kind  STRING    NOT NULL COMMENT 'Enum source_kind: national_inventory | local_inventory | commercial_inventory | project_inventory | field_survey | remote_sensing | other.',
    description  STRING             COMMENT 'Free text.',
    spec_sha256  STRING             COMMENT 'FK -> source_specs.spec_sha256: canonical SHA-256 of the YAML mapping spec last used to load the source.',
    updated_at   TIMESTAMP NOT NULL COMMENT 'When this row was last written.',
    sidecar_schema MAP<STRING, STRING> COMMENT 'Sidecar output key -> declared type from the spec (source_attributes). NULL if the source has no sidecar.'
) USING iceberg
TBLPROPERTIES ('format-version' = '3');

-- -----------------------------------------------------------------------------
-- source_specs: immutable registry of every mapping spec a load has used
-- (ADR-source-sidecar-attributes). Append-only, on main only (never
-- branched or tagged), and never deleted, so every building_lineage row at
-- any version resolves its spec. sha2(spec_document, 256) = spec_sha256.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.source_specs (
    spec_sha256   STRING    NOT NULL COMMENT 'PK; SHA-256 of spec_document (the canonical JSON of the spec).',
    source_ref    STRING    NOT NULL COMMENT 'FK -> sources.source_ref: the source the spec was authored for.',
    spec_uri      STRING             COMMENT 'Where the authored YAML lived when first registered (repo-relative path or absolute path). Informational; spec_document is authoritative.',
    spec_document STRING    NOT NULL COMMENT 'Canonical JSON of the spec: keys sorted recursively, compact separators (tools/sources.py canonical_document).',
    registered_at TIMESTAMP NOT NULL COMMENT 'First time this spec_sha256 was seen.'
) USING iceberg
TBLPROPERTIES ('format-version' = '3');

-- -----------------------------------------------------------------------------
-- inventory_versions: version registry. One row per named inventory version.
-- The version name is also an Iceberg tag on every versioned table
-- (buildings, geometries, source_attributes, building_lineage) pointing at
-- the recorded snapshots. The row is written last, so a version exists only
-- once it is registered; tags without a row are leftovers of a failed commit.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.inventory_versions (
    version_name           STRING    NOT NULL COMMENT 'PK; also the Iceberg tag name on every versioned table.',
    parent_version         STRING             COMMENT 'Version this one was derived from (NULL for a root load); for merges, the previous version on the target branch.',
    merged_version         STRING             COMMENT 'For kind=merge: the branch version merged in.',
    branch                 STRING    NOT NULL COMMENT 'Iceberg branch the version was committed on (main or a project branch).',
    kind                   STRING    NOT NULL COMMENT 'release | edit | merge (enum version_kind).',
    source_ref             STRING             COMMENT 'FK -> sources.source_ref: the source a release loaded (NULL for edits and merges).',
    source_uri             STRING             COMMENT 'Input file loaded for this version (NULL for in-place edits and merges).',
    source_sha256          STRING             COMMENT 'SHA-256 of the input file.',
    editor                 STRING    NOT NULL COMMENT 'Who committed the version.',
    reason                 STRING             COMMENT 'Why the version was committed.',
    buildings_snapshot_id  BIGINT    NOT NULL COMMENT 'Iceberg snapshot of buildings tagged with version_name.',
    geometries_snapshot_id BIGINT    NOT NULL COMMENT 'Iceberg snapshot of geometries tagged with version_name.',
    source_attributes_snapshot_id BIGINT COMMENT 'Iceberg snapshot of source_attributes tagged with version_name (versions older than the table point at its empty root snapshot).',
    building_lineage_snapshot_id  BIGINT COMMENT 'Iceberg snapshot of building_lineage tagged with version_name (versions older than the table point at its empty root snapshot).',
    n_buildings            BIGINT    NOT NULL COMMENT 'Buildings in the version.',
    n_added                BIGINT    NOT NULL COMMENT 'Buildings added relative to parent_version (all of them for a root).',
    n_removed              BIGINT    NOT NULL COMMENT 'Buildings removed relative to parent_version.',
    n_changed              BIGINT    NOT NULL COMMENT 'Buildings whose attributes or geometries changed relative to parent_version.',
    created_at             TIMESTAMP NOT NULL COMMENT 'When the version was committed (record time).'
) USING iceberg
TBLPROPERTIES ('format-version' = '3');

-- -----------------------------------------------------------------------------
-- inventory_changes: per-building change log. One row per building that a
-- version added, removed, or modified relative to its parent_version. Root
-- versions have no rows (every building in them is new).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS rqm.inventory.inventory_changes (
    version_name    STRING        NOT NULL COMMENT 'FK -> inventory_versions.version_name.',
    building_id     BIGINT        NOT NULL COMMENT 'FK -> buildings.building_id (logical; the row may be gone in later versions).',
    change_kind     STRING        NOT NULL COMMENT 'added | removed | modified (enum change_kind).',
    changed_columns ARRAY<STRING>          COMMENT 'For modified: buildings columns that changed, geom when the selected computation point moved, and geometry:<role>:lod<n> when another geometry of the building was added, changed, or removed.'
) USING iceberg
TBLPROPERTIES ('format-version' = '3');
