"""Source mapping specs: how a building inventory maps onto the universal
building schema (ADR-universal-building-schema, ADR-multi-source).

Every inventory -- the National Structure Inventory, a county assessor roll,
a field survey, a commercial portfolio, a footprint or 3D-model collection --
is loaded side by side into `buildings`, scoped by its `source_ref`, through
one user-provided declarative YAML spec. No source is built in or privileged:
a new NSI release whose columns were renamed needs a new spec, not a schema
change. A spec says how to read the source's file and how its columns, codes,
units, CRS, ids, and geometries map onto the canonical columns:

    source_ref: COUNTY-ASSESSOR          # dataset lineage, stable across releases
    source_name: Example County Assessor Parcels
    source_kind: local_inventory         # enum source_kind
    description: ...
    input:
      format: gpkg                       # parquet | geoparquet | csv | gpkg | filegdb
      layer: parcels                     # gpkg / filegdb only
      crs: EPSG:2276
      geometry: {kind: polygon, column: geom}  # point (column or lon + lat) |
                                               # polygon | surface_3d
    id: {column: PARCEL_ID}
    fields:                              # target buildings column -> rule
      occupancy_type: {from: LANDUSE, map: {A1: RES1, F1: COM1}, default: RES1}
      building_cost: {expr: "IMPR_VAL * 1.0"}    # Spark SQL expression
      first_floor_height: {from: FFE_IN, unit: in}   # converted to feet
      number_stories: STORIES                    # shorthand for {from: STORIES}

A field rule is exactly one of `from` (rename), `expr` (Spark SQL
expression over the input columns), or `from` + `map` (code crosswalk),
optionally with a `default` that replaces NULL (a rule with only a
`default` is a constant) and, for the length and area columns of
`CANONICAL_UNITS`, a `unit` the value is converted from (the `default` is
in the canonical unit). Values are cast to the `buildings` column type;
unmapped columns are NULL. `longitude` / `latitude` are always derived from
the computation point, and `state_fips` / `county_fips`, when unmapped, from
`census_block`. `expr` is executed by Spark SQL, so a spec is trusted
configuration, like code.

Source-native fields that have no `buildings` column are carried through
verbatim into `source_attributes` (one `MAP<STRING, STRING>` row per
building; ADR-source-sidecar-attributes) with an optional `sidecar:` block:

    sidecar:
      fields:                            # output key -> rule
        policy_term: {from: POLICY_TERM}
        premium_usd: {from: PREMIUM, type: double}   # type is documentation
        deductible_pct: DEDUCTIBLE_PCT               # shorthand for {from: ...}

A sidecar rule is a plain passthrough: `from` plus an optional `type`
(one of `SIDECAR_TYPES`, default `string`). Sidecar keys may not collide
with a `buildings` column.

Further representations of the same buildings come from a `geometries:`
list: other geometry columns of the input rows, or other layers of a
GeoPackage / FileGDB joined by `key` to the building's native id:

    geometries:
      - {layer: footprints, kind: polygon, key: BLDG_ID}         # footprint, lod 0
      - {layer: models, kind: surface_3d, lod: 2, key: BLDG_ID}  # envelope_3d

A *geometry-only* spec has no `id`, `fields`, `sidecar`, or
`input.geometry`; it names another source with `attach_to`, and each of its
`geometries:` entries attaches representations to that source's buildings
by `key` (matched against their `source_record_id`):

    source_ref: ROCKWALL-LOD
    attach_to: NSI
    input: {format: filegdb, crs: EPSG:3857}
    geometries:
      - {layer: Buildings_LOD1, kind: surface_3d, lod: 1, key: FD_ID}

`surface_3d` geometries (MultiPatch, TIN, PolyhedralSurface, or
MultiPolygon Z) are stored as MULTIPOLYGON Z surfaces with Z in meters
(`z_unit: ft` converts). `parse_spec` / `load_spec` validate a spec in pure
Python, before Spark starts; `ingest_source` checks the input columns, ids,
and keys at load time.

Every spec is identified by `spec_sha256`, the SHA-256 of its canonical
JSON document (`canonical_document`): cosmetic YAML changes (key order,
whitespace, comments, quoting) keep the hash; any semantic change gives a
new one. The canonical document is what `source_specs` stores.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

HERE = Path(__file__).resolve().parent

SOURCE_REF_RE = re.compile(r"^[A-Z0-9][A-Z0-9_.-]{0,63}$")
EPSG_RE = re.compile(r"^EPSG:[1-9][0-9]{3,5}$")
# Separates a source_ref from a subcode in geometries.source_ref
# (`NSI:P`); not a source_ref character, so scopes never overlap.
SUBCODE_SEPARATOR = ":"

# Enum source_kind (data-dictionary.yaml).
SOURCE_KINDS: tuple[str, ...] = (
    "national_inventory",
    "local_inventory",
    "commercial_inventory",
    "project_inventory",
    "field_survey",
    "remote_sensing",
    "other",
)
INPUT_FORMATS: tuple[str, ...] = ("parquet", "geoparquet", "csv", "gpkg", "filegdb")
# Formats holding several named layers.
CONTAINER_FORMATS: tuple[str, ...] = ("gpkg", "filegdb")
GEOMETRY_KINDS: tuple[str, ...] = ("point", "polygon", "surface_3d")
# Enum geometry_role, and the role each geometry kind is stored as.
GEOMETRY_ROLES: tuple[str, ...] = ("point", "footprint", "envelope_3d")
KIND_ROLES: Mapping[str, str] = {
    "point": "point",
    "polygon": "footprint",
    "surface_3d": "envelope_3d",
}
# Enum geometry_purpose. Only the primary geometry yields the computation
# point; `geometries:` entries carry the other purposes.
GEOMETRY_PURPOSES: tuple[str, ...] = ("computation", "hazard_sampling", "display", "qc")
# Levels of detail (CityGML-style) allowed per role, and the default.
ROLE_LODS: Mapping[str, tuple[int, ...]] = {
    "point": (0,),
    "footprint": (0,),
    "envelope_3d": (1, 2, 3),
}
Z_UNITS: Mapping[str, float] = {"m": 1.0, "ft": 0.3048}  # factor to meters
ON_UNMATCHED: tuple[str, ...] = ("error", "skip")

# Enums of the coded buildings columns (data-dictionary.yaml `enums:`).
OCCUPANCY_TYPE_CODES: tuple[str, ...] = (
    "RES1", "RES2", "RES3A", "RES3B", "RES3C", "RES3D", "RES3E", "RES3F",
    "RES4", "RES5", "RES6",
    "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "COM10",
    "IND1", "IND2", "IND3", "IND4", "IND5", "IND6",
    "AGR1", "GOV1", "GOV2", "EDU1", "EDU2", "REL1",
)  # fmt: skip
DAMAGE_CATEGORY_CODES: tuple[str, ...] = ("RES", "COM", "IND", "PUB", "AGR")
GENERAL_BUILDING_TYPE_CODES: tuple[str, ...] = ("W", "M", "C", "S", "MH")
FOUNDATION_TYPE_CODES: tuple[str, ...] = ("S", "C", "B", "P", "F", "W", "I")
VERTICAL_DATUM_CODES: tuple[str, ...] = ("NAVD88", "NGVD29", "UNKNOWN")
VALUE_BASIS_CODES: tuple[str, ...] = (
    "replacement", "depreciated", "market", "assessed", "unknown",
)  # fmt: skip
ENUM_FIELDS: Mapping[str, tuple[str, ...]] = {
    "occupancy_type": OCCUPANCY_TYPE_CODES,
    "damage_category": DAMAGE_CATEGORY_CODES,
    "general_building_type": GENERAL_BUILDING_TYPE_CODES,
    "foundation_type": FOUNDATION_TYPE_CODES,
    "vertical_datum": VERTICAL_DATUM_CODES,
    "value_basis": VALUE_BASIS_CODES,
}
# Hazus occupancies qualified with stories and basement, e.g. RES1-1SNB.
_OCCUPANCY_QUALIFIED_RE = re.compile(r"^([A-Z0-9]+)-[A-Z0-9]+$")

# Target type of every mappable buildings column (ingest_nsi.BUILDINGS_CAST
# without the derived longitude / latitude); the computed columns cannot be
# mapped.
MAPPABLE_FIELDS: Mapping[str, str] = {
    "occupancy_type": "string", "damage_category": "string",
    "general_building_type": "string", "foundation_type": "string",
    "number_stories": "float", "area": "double", "footprint_area": "double",
    "building_height": "float", "year_built": "smallint",
    "ground_elevation": "float", "first_floor_height": "float",
    "vertical_datum": "string",
    "building_cost": "double", "content_cost": "double",
    "inventory_cost": "double", "vehicle_cost": "double",
    "value_basis": "string", "value_year": "smallint",
    "census_block": "string", "county_fips": "string", "state_fips": "string",
    "street_address": "string", "city": "string", "zip_code": "string",
}  # fmt: skip
# buildings columns a load computes rather than maps.
COMPUTED_FIELDS: tuple[str, ...] = (
    "building_id", "source_ref", "source_record_id", "longitude", "latitude",
    "ingested_at",
)  # fmt: skip
# Mappable columns derived from census_block when a spec does not map them:
# column -> number of leading GEOID digits.
DERIVED_FROM_CENSUS_BLOCK: Mapping[str, int] = {"state_fips": 2, "county_fips": 5}

# Canonical unit of each measured column, and the source units a rule's
# `unit:` may declare (factor converting one source unit to the canonical
# unit).
CANONICAL_UNITS: Mapping[str, str] = {
    "area": "sqft",
    "footprint_area": "sqft",
    "building_height": "ft",
    "ground_elevation": "ft",
    "first_floor_height": "ft",
}
UNIT_FACTORS: Mapping[str, Mapping[str, float]] = {
    "ft": {"ft": 1.0, "in": 1 / 12, "m": 1 / 0.3048, "cm": 1 / 30.48},
    "sqft": {"sqft": 1.0, "m2": 1 / 0.09290304},
}

# Declared types of sidecar values (documentation; values are stored as text).
SIDECAR_TYPES: tuple[str, ...] = (
    "string", "double", "bigint", "boolean", "timestamp", "date",
)  # fmt: skip
SIDECAR_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


class SpecError(ValueError):
    """A source spec is invalid; `problems` lists every issue found."""

    def __init__(self, problems: list[str], where: str = "source spec") -> None:
        self.problems = list(problems)
        super().__init__(
            f"{where} is invalid:\n" + "\n".join(f"  - {p}" for p in self.problems)
        )


@dataclass(frozen=True)
class FieldRule:
    """How one `buildings` column is computed from the input row."""

    target: str
    source: str | None = None  # YAML `from`
    expr: str | None = None
    mapping: Mapping[str, Any] | None = None  # YAML `map`; keys are strings
    default: Any = None
    unit: str | None = None  # source unit; converted to CANONICAL_UNITS[target]

    @property
    def input_columns(self) -> tuple[str, ...]:
        """Input columns the rule reads by name (not those inside `expr`)."""
        return (self.source,) if self.source else ()

    @property
    def unit_factor(self) -> float:
        """Factor converting the source unit to the canonical unit (1 if none)."""
        if self.unit is None:
            return 1.0
        return UNIT_FACTORS[CANONICAL_UNITS[self.target]][self.unit]


@dataclass(frozen=True)
class GeometrySpec:
    """Where the structure (primary) geometry comes from."""

    kind: str  # point | polygon | surface_3d
    column: str | None = None
    lon: str | None = None
    lat: str | None = None
    # Input column whose value suffixes geometries.source_ref
    # (`<source_ref>:<value>`, e.g. NSI:P); None means plain `<source_ref>`.
    subcode: str | None = None
    lod: int = 0  # 0 for points and footprints; 1-3 for surface_3d
    z_unit: str = "m"

    @property
    def role(self) -> str:
        return KIND_ROLES[self.kind]

    @property
    def input_columns(self) -> tuple[str, ...]:
        cols = (self.column,) if self.column else (self.lon, self.lat)
        return tuple(c for c in (*cols, self.subcode) if c)


@dataclass(frozen=True)
class GeometryLayerSpec:
    """One `geometries:` entry: a further representation of the buildings."""

    kind: str
    role: str
    lod: int
    purpose: str = "display"
    layer: str | None = None  # another layer of a gpkg / filegdb input
    column: str | None = None  # None: the layer's own geometry column
    key: str | None = None  # column holding the building's native id
    crs: str | None = None  # None: input.crs
    z_unit: str = "m"
    on_unmatched: str = "error"

    @property
    def label(self) -> str:
        """`<role>:lod<n>`: how the geometry is named in diffs."""
        return f"{self.role}:lod{self.lod}"


@dataclass(frozen=True)
class InputSpec:
    format: str
    crs: str
    geometry: GeometrySpec | None  # None for geometry-only specs
    layer: str | None = None
    options: Mapping[str, str] = field(default_factory=dict)  # Spark reader options


@dataclass(frozen=True)
class IdSpec:
    column: str


@dataclass(frozen=True)
class SidecarRule:
    """One source-native field carried through into `source_attributes`."""

    key: str  # output key in source_attributes.attributes
    source: str  # YAML `from`: the input column
    type: str = "string"  # declared type (documentation)


@dataclass(frozen=True)
class SourceSpec:
    """A validated source mapping spec (see the module docstring)."""

    source_ref: str
    source_name: str
    source_kind: str
    description: str | None
    input: InputSpec
    id: IdSpec | None  # None for geometry-only specs
    fields: tuple[FieldRule, ...]
    sidecar: tuple[SidecarRule, ...] = ()
    geometries: tuple[GeometryLayerSpec, ...] = ()
    attach_to: str | None = None  # geometry-only specs: the buildings' source
    # SHA-256 of `document`, the canonical JSON of the spec (§ module doc).
    sha256: str = ""
    document: str = ""
    path: Path | None = None

    @property
    def is_geometry_only(self) -> bool:
        """True for specs that only attach geometries to another source."""
        return self.attach_to is not None

    @property
    def rules(self) -> dict[str, FieldRule]:
        return {rule.target: rule for rule in self.fields}

    @property
    def sidecar_schema(self) -> dict[str, str] | None:
        """Sidecar output key -> declared type, or None without a sidecar."""
        return {r.key: r.type for r in self.sidecar} or None

    @property
    def spec_uri(self) -> str | None:
        """Where the authored YAML lives: repo-relative inside the repository,
        else the absolute path (None for specs parsed from data)."""
        if self.path is None:
            return None
        path = self.path.resolve()
        try:
            return path.relative_to(HERE.parent).as_posix()
        except ValueError:
            return str(path)

    @property
    def input_columns(self) -> set[str]:
        """Columns of the primary input rows the spec reads by name (checked
        at load time); `geometries:` entries without a `layer` read their
        column from the same rows."""
        if self.is_geometry_only:
            return set()
        cols = {self.id.column, *self.input.geometry.input_columns}
        for rule in self.fields:
            cols.update(rule.input_columns)
        cols.update(rule.source for rule in self.sidecar)
        cols.update(g.column for g in self.geometries if g.layer is None and g.column)
        return cols

    @property
    def geometry_source_refs(self) -> str:
        """Human-readable pattern of the geometries.source_ref values it writes."""
        g = self.input.geometry
        if g is not None and g.subcode:
            return f"{self.source_ref}{SUBCODE_SEPARATOR}<{g.subcode}>"
        return self.source_ref


# ---------------------------------------------------------------------------
# Parsing and validation
# ---------------------------------------------------------------------------

_TOP_KEYS = {
    "source_ref", "source_name", "source_kind", "description", "input", "id",
    "fields", "sidecar", "geometries", "attach_to",
}  # fmt: skip
_INPUT_KEYS = {"format", "layer", "crs", "geometry", "options"}
_GEOMETRY_KEYS = {"kind", "column", "lon", "lat", "subcode", "lod", "z_unit"}
_LAYER_KEYS = {
    "layer", "kind", "column", "role", "lod", "purpose", "key", "crs", "z_unit",
    "on_unmatched",
}  # fmt: skip
_ID_KEYS = {"column"}
_RULE_KEYS = {"from", "expr", "map", "default", "unit"}
_SIDECAR_KEYS = {"fields"}
_SIDECAR_RULE_KEYS = {"from", "type"}


# ---------------------------------------------------------------------------
# Canonical form and hash
# ---------------------------------------------------------------------------


def _canonical(value: Any) -> Any:
    """`value` as plain JSON data: string map keys, lists for sequences."""
    if isinstance(value, Mapping):
        return {str(k): _canonical(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_canonical(v) for v in value]
    if isinstance(value, _dt.date | _dt.datetime):
        return value.isoformat()
    return value


def canonical_document(data: Any) -> str:
    """Canonical JSON of a parsed spec: keys sorted recursively, compact
    separators, UTF-8 text, no trailing newline. `spec_sha256` is the
    SHA-256 of these bytes, so reordering keys or reformatting the YAML keeps
    the hash, and any changed value changes it.
    """
    return json.dumps(
        _canonical(data), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def spec_sha256(document: str) -> str:
    """SHA-256 (hex) of a canonical spec document."""
    return hashlib.sha256(document.encode("utf-8")).hexdigest()


def valid_code(target: str, code: Any) -> bool:
    """True if `code` is a valid value of the enum column `target`."""
    codes = ENUM_FIELDS[target]
    if not isinstance(code, str):
        return False
    if code in codes:
        return True
    qualified = _OCCUPANCY_QUALIFIED_RE.match(code)
    return (
        target == "occupancy_type" and bool(qualified) and qualified.group(1) in codes
    )


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _check_value(target: str, value: Any, what: str, problems: list[str]) -> None:
    """Check a literal (map value or default) against the target column."""
    if value is None:
        return
    if target in ENUM_FIELDS:
        if not valid_code(target, value):
            problems.append(
                f"fields.{target}: {what} {value!r} is not a valid {target} code "
                f"(enum {target}: {', '.join(ENUM_FIELDS[target])})"
            )
    elif MAPPABLE_FIELDS[target] == "string":
        if not isinstance(value, str | int):
            problems.append(f"fields.{target}: {what} {value!r} must be a string")
    elif not _is_number(value):
        problems.append(f"fields.{target}: {what} {value!r} must be a number")


def _str(value: Any) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _unknown_keys(
    data: Mapping, allowed: set[str], where: str, problems: list[str]
) -> None:
    for key in sorted(set(map(str, data)) - allowed):
        problems.append(
            f"{where}: unknown key {key!r} (allowed: {', '.join(sorted(allowed))})"
        )


def _parse_rule(target: str, raw: Any, problems: list[str]) -> FieldRule | None:
    where = f"fields.{target}"
    if isinstance(raw, str):
        raw = {"from": raw}
    if not isinstance(raw, Mapping):
        problems.append(f"{where}: expected a column name or a mapping, got {raw!r}")
        return None
    _unknown_keys(raw, _RULE_KEYS, where, problems)
    source, expr, mapping = raw.get("from"), raw.get("expr"), raw.get("map")
    default, unit = raw.get("default"), raw.get("unit")
    if source is not None and _str(source) is None:
        problems.append(f"{where}: 'from' must be a column name")
    if expr is not None and _str(expr) is None:
        problems.append(f"{where}: 'expr' must be a non-empty Spark SQL expression")
    if source is not None and expr is not None:
        problems.append(f"{where}: use exactly one of 'from' or 'expr'")
    if mapping is not None:
        if source is None:
            problems.append(f"{where}: 'map' needs 'from' (the input code column)")
        if not isinstance(mapping, Mapping) or not mapping:
            problems.append(f"{where}: 'map' must be a non-empty mapping of codes")
            mapping = None
    if source is None and expr is None and default is None:
        problems.append(f"{where}: needs 'from', 'expr', or 'default'")
    if unit is not None:
        canonical = CANONICAL_UNITS.get(target)
        if canonical is None:
            problems.append(
                f"{where}: 'unit' only applies to the measured columns "
                f"({', '.join(CANONICAL_UNITS)})"
            )
            unit = None
        elif unit not in UNIT_FACTORS[canonical]:
            problems.append(
                f"{where}: unit {unit!r} is not one of "
                f"{', '.join(UNIT_FACTORS[canonical])} (canonical: {canonical})"
            )
            unit = None
        elif mapping is not None:
            problems.append(f"{where}: 'unit' cannot be combined with 'map'")
            unit = None
    if mapping is not None:
        mapping = {str(k): v for k, v in mapping.items()}
        for value in mapping.values():
            _check_value(target, value, "map value", problems)
    _check_value(target, default, "default", problems)
    return FieldRule(target, source, expr, mapping, default, unit)


def _parse_lod(raw: Any, role: str, where: str, problems: list[str]) -> int:
    allowed = ROLE_LODS[role]
    if raw is None:
        return allowed[0]
    if not isinstance(raw, int) or isinstance(raw, bool) or raw not in allowed:
        problems.append(
            f"{where}.lod: {raw!r} is not a level of detail of role {role!r} "
            f"({', '.join(map(str, allowed))})"
        )
        return allowed[0]
    return raw


def _parse_z_unit(raw: Any, where: str, problems: list[str]) -> str:
    if raw is None:
        return "m"
    if raw not in Z_UNITS:
        problems.append(f"{where}.z_unit: {raw!r} is not one of {', '.join(Z_UNITS)}")
        return "m"
    return raw


def _parse_geometry(raw: Any, fmt: Any, problems: list[str]) -> GeometrySpec | None:
    where = "input.geometry"
    if not isinstance(raw, Mapping):
        problems.append(
            f"{where}: required mapping {{kind, column}} or {{kind, lon, lat}}"
        )
        return None
    _unknown_keys(raw, _GEOMETRY_KEYS, where, problems)
    kind = raw.get("kind")
    column, lon, lat = raw.get("column"), raw.get("lon"), raw.get("lat")
    subcode = raw.get("subcode")
    if kind not in GEOMETRY_KINDS:
        problems.append(
            f"{where}.kind: {kind!r} is not one of {', '.join(GEOMETRY_KINDS)}"
        )
    has_lonlat = lon is not None or lat is not None
    if column is not None and has_lonlat:
        problems.append(f"{where}: give either 'column' or 'lon' + 'lat', not both")
    elif column is None and not has_lonlat:
        if fmt not in CONTAINER_FORMATS:
            problems.append(
                f"{where}: 'column' (or 'lon' + 'lat' for points) is required"
            )
    elif has_lonlat:
        if _str(lon) is None or _str(lat) is None:
            problems.append(f"{where}: 'lon' and 'lat' must both be column names")
        if kind != "point":
            problems.append(f"{where}: {kind} geometries need a geometry 'column'")
        if fmt in ("geoparquet", *CONTAINER_FORMATS):
            problems.append(f"{where}: {fmt} inputs need a geometry 'column'")
    elif _str(column) is None:
        problems.append(f"{where}.column must be a column name")
    if subcode is not None and _str(subcode) is None:
        problems.append(f"{where}.subcode must be a column name")
    lod = _parse_lod(raw.get("lod"), KIND_ROLES.get(kind, "point"), where, problems)
    z_unit = _parse_z_unit(raw.get("z_unit"), where, problems)
    return GeometrySpec(kind, column, lon, lat, subcode, lod, z_unit)


def _parse_geometry_layers(
    raw: Any,
    fmt: Any,
    primary: GeometrySpec | None,
    geometry_only: bool,
    problems: list[str],
) -> tuple[GeometryLayerSpec, ...]:
    """Parse the `geometries:` list (see the module docstring)."""
    if not isinstance(raw, list) or not raw:
        problems.append("geometries: must be a non-empty list of geometry entries")
        return ()
    taken: dict[tuple[str, str, int], str] = {}
    if primary is not None and primary.kind != "point":
        taken[(primary.role, "display", primary.lod)] = "input.geometry"
    layers: list[GeometryLayerSpec] = []
    for i, entry in enumerate(raw):
        where = f"geometries[{i}]"
        if not isinstance(entry, Mapping):
            problems.append(f"{where}: expected a mapping {{kind, ...}}, got {entry!r}")
            continue
        _unknown_keys(entry, _LAYER_KEYS, where, problems)
        kind = entry.get("kind")
        if kind not in GEOMETRY_KINDS:
            problems.append(
                f"{where}.kind: {kind!r} is not one of {', '.join(GEOMETRY_KINDS)}"
            )
            continue
        role = entry.get("role", KIND_ROLES[kind])
        if role != KIND_ROLES[kind]:
            problems.append(
                f"{where}.role: {kind} geometries are stored as role "
                f"{KIND_ROLES[kind]!r}, not {role!r}"
            )
            role = KIND_ROLES[kind]
        lod = _parse_lod(entry.get("lod"), role, where, problems)
        purpose = entry.get("purpose", "display")
        if purpose not in GEOMETRY_PURPOSES or purpose == "computation":
            problems.append(
                f"{where}.purpose: {purpose!r} is not one of "
                f"{', '.join(p for p in GEOMETRY_PURPOSES if p != 'computation')} "
                "(the computation point comes from input.geometry)"
            )
            purpose = "display"
        layer, column = entry.get("layer"), entry.get("column")
        key, crs = entry.get("key"), entry.get("crs")
        if layer is not None:
            if fmt not in CONTAINER_FORMATS:
                problems.append(f"{where}.layer: only applies to gpkg / filegdb inputs")
            elif _str(layer) is None:
                problems.append(f"{where}.layer must be a layer name")
        elif fmt in CONTAINER_FORMATS and geometry_only:
            problems.append(f"{where}.layer: required for {fmt} inputs")
        if column is not None and _str(column) is None:
            problems.append(f"{where}.column must be a column name")
        elif column is None and fmt not in CONTAINER_FORMATS:
            problems.append(f"{where}.column: required for {fmt} inputs")
        elif column is None and layer is None and not geometry_only:
            problems.append(
                f"{where}.column: required for another geometry of the input rows"
            )
        needs_key = layer is not None or geometry_only
        if needs_key and _str(key) is None:
            problems.append(
                f"{where}.key: required (the column holding the building's native id)"
            )
        elif not needs_key and key is not None:
            problems.append(
                f"{where}.key: only applies to other layers and geometry-only "
                "specs (rows of the input are matched by id.column)"
            )
            key = None
        if crs is not None and (not isinstance(crs, str) or not EPSG_RE.match(crs)):
            problems.append(
                f"{where}.crs: {crs!r} is not an EPSG string such as EPSG:4326"
            )
        z_unit = _parse_z_unit(entry.get("z_unit"), where, problems)
        on_unmatched = entry.get("on_unmatched", "error")
        if on_unmatched not in ON_UNMATCHED:
            problems.append(
                f"{where}.on_unmatched: {on_unmatched!r} is not one of "
                f"{', '.join(ON_UNMATCHED)}"
            )
            on_unmatched = "error"
        slot = (role, purpose, lod)
        if slot in taken:
            problems.append(
                f"{where}: {taken[slot]} already writes the {role} lod {lod} "
                f"{purpose} geometry of each building"
            )
        taken[slot] = where
        layers.append(
            GeometryLayerSpec(
                kind, role, lod, purpose, layer, column, key, crs, z_unit, on_unmatched
            )
        )
    return tuple(layers)


def _parse_sidecar(
    raw: Any, field_targets: set[str], problems: list[str]
) -> tuple[SidecarRule, ...]:
    """Parse the optional `sidecar:` block (see the module docstring)."""
    if not isinstance(raw, Mapping):
        problems.append("sidecar: must be a mapping {fields: {key: rule}}")
        return ()
    _unknown_keys(raw, _SIDECAR_KEYS, "sidecar", problems)
    raw_fields = raw.get("fields")
    if not isinstance(raw_fields, Mapping) or not raw_fields:
        problems.append(
            "sidecar.fields: required non-empty mapping of output key -> rule "
            "(remove the sidecar block to carry no extra fields)"
        )
        return ()
    reserved = {c.lower() for c in (*MAPPABLE_FIELDS, *COMPUTED_FIELDS)}
    rules: list[SidecarRule] = []
    for key, rule in raw_fields.items():
        key = str(key)
        where = f"sidecar.fields.{key}"
        if not SIDECAR_KEY_RE.match(key):
            problems.append(
                f"{where}: key must match {SIDECAR_KEY_RE.pattern} "
                "(letters, digits, '_')"
            )
            continue
        if key in field_targets:
            problems.append(f"{where}: {key!r} is already mapped in fields")
        elif key.lower() in reserved:
            problems.append(
                f"{where}: {key!r} is a buildings column; map it in fields instead"
            )
        if isinstance(rule, str):
            rule = {"from": rule}
        if not isinstance(rule, Mapping):
            problems.append(
                f"{where}: expected a column name or {{from, type}}, got {rule!r}"
            )
            continue
        _unknown_keys(rule, _SIDECAR_RULE_KEYS, where, problems)
        source = _str(rule.get("from"))
        if source is None:
            problems.append(f"{where}: 'from' (the input column) is required")
        dtype = rule.get("type", "string")
        if dtype not in SIDECAR_TYPES:
            problems.append(
                f"{where}: type {dtype!r} is not one of {', '.join(SIDECAR_TYPES)}"
            )
        if source is not None:
            rules.append(SidecarRule(key, source, dtype))
    return tuple(rules)


def _parse_fields(raw_fields: Any, problems: list[str]) -> tuple[FieldRule, ...]:
    rules: list[FieldRule] = []
    if not isinstance(raw_fields, Mapping) or not raw_fields:
        problems.append("fields: required mapping of buildings column -> rule")
        return ()
    for target, raw in raw_fields.items():
        if target not in MAPPABLE_FIELDS:
            computed = ", ".join(COMPUTED_FIELDS)
            problems.append(
                f"fields.{target}: not a mappable buildings column ({computed} "
                "are computed; see ADR-universal-building-schema for the "
                "canonical columns, and use sidecar: for other source fields)"
            )
            continue
        rule = _parse_rule(target, raw, problems)
        if rule is not None:
            rules.append(rule)
    if "occupancy_type" not in raw_fields:
        problems.append(
            "fields.occupancy_type: required (map it or give a default; "
            "ADR-nsi-minimal rule 5)"
        )
    return tuple(rules)


def parse_spec(data: Any, *, path: Path | None = None) -> SourceSpec:
    """Validate a spec given as parsed YAML; raise `SpecError` listing every problem.

    The returned spec carries its canonical document and `sha256`.
    """
    problems: list[str] = []
    where = f"source spec {path}" if path else "source spec"
    if not isinstance(data, Mapping):
        raise SpecError(["the spec must be a YAML mapping"], where)
    _unknown_keys(data, _TOP_KEYS, "spec", problems)

    source_ref = data.get("source_ref")
    if not isinstance(source_ref, str) or not SOURCE_REF_RE.match(source_ref):
        problems.append(
            f"source_ref: {source_ref!r} must match {SOURCE_REF_RE.pattern} "
            "(upper-case letters, digits, '.', '_', '-')"
        )
    source_name = _str(data.get("source_name"))
    if source_name is None:
        problems.append("source_name: required")
    source_kind = data.get("source_kind")
    if source_kind not in SOURCE_KINDS:
        problems.append(
            f"source_kind: {source_kind!r} is not one of {', '.join(SOURCE_KINDS)}"
        )
    description = data.get("description")
    if description is not None and not isinstance(description, str):
        problems.append("description: must be text")

    attach_to = data.get("attach_to")
    geometry_only = attach_to is not None
    if geometry_only:
        if not isinstance(attach_to, str) or not SOURCE_REF_RE.match(attach_to):
            problems.append(f"attach_to: {attach_to!r} is not a source_ref")
        elif attach_to == source_ref:
            problems.append("attach_to: must name another source than source_ref")
        for key in ("id", "fields", "sidecar"):
            if data.get(key) is not None:
                problems.append(
                    f"{key}: geometry-only specs (attach_to) map no buildings; "
                    f"remove {key!r}"
                )
        if data.get("geometries") is None:
            problems.append("geometries: required for geometry-only specs (attach_to)")

    raw_input = data.get("input")
    input_spec = None
    fmt = None
    if not isinstance(raw_input, Mapping):
        problems.append("input: required mapping {format, crs, geometry}")
    else:
        _unknown_keys(raw_input, _INPUT_KEYS, "input", problems)
        fmt, crs = raw_input.get("format"), raw_input.get("crs")
        layer, options = raw_input.get("layer"), raw_input.get("options") or {}
        if fmt not in INPUT_FORMATS:
            problems.append(
                f"input.format: {fmt!r} is not one of {', '.join(INPUT_FORMATS)}"
            )
        if not isinstance(crs, str) or not EPSG_RE.match(crs):
            problems.append(
                f"input.crs: {crs!r} is not an EPSG string such as EPSG:4326"
            )
        if layer is not None and fmt not in CONTAINER_FORMATS:
            problems.append("input.layer: only applies to gpkg / filegdb inputs")
        elif geometry_only and layer is not None:
            problems.append(
                "input.layer: geometry-only specs name a layer per geometries entry"
            )
        elif fmt in CONTAINER_FORMATS and not geometry_only and _str(layer) is None:
            problems.append(f"input.layer: required for {fmt} inputs")
        if not isinstance(options, Mapping):
            problems.append("input.options: must be a mapping of Spark reader options")
            options = {}
        geometry = None
        if geometry_only:
            if raw_input.get("geometry") is not None:
                problems.append(
                    "input.geometry: geometry-only specs (attach_to) take their "
                    "geometries from the geometries list"
                )
        else:
            geometry = _parse_geometry(raw_input.get("geometry"), fmt, problems)
        if geometry is not None or geometry_only:
            input_spec = InputSpec(
                fmt, crs, geometry, layer, {str(k): str(v) for k, v in options.items()}
            )

    id_spec = None
    rules: tuple[FieldRule, ...] = ()
    sidecar: tuple[SidecarRule, ...] = ()
    if not geometry_only:
        raw_id = data.get("id")
        if not isinstance(raw_id, Mapping) or _str(raw_id.get("column")) is None:
            problems.append("id: required mapping {column: <native id column>}")
        else:
            if "scheme" in raw_id:
                problems.append(
                    "id.scheme: removed in data model 1.0; every source gets "
                    "building_id = hash(source_ref, native id) "
                    "(ADR-universal-building-schema)"
                )
            _unknown_keys(raw_id, _ID_KEYS | {"scheme"}, "id", problems)
            id_spec = IdSpec(raw_id["column"])
        raw_fields = data.get("fields")
        rules = _parse_fields(raw_fields, problems)
        if data.get("sidecar") is not None:
            mapped = set(raw_fields) if isinstance(raw_fields, Mapping) else set()
            sidecar = _parse_sidecar(data["sidecar"], set(map(str, mapped)), problems)

    layers: tuple[GeometryLayerSpec, ...] = ()
    if data.get("geometries") is not None:
        primary = input_spec.geometry if input_spec is not None else None
        layers = _parse_geometry_layers(
            data["geometries"], fmt, primary, geometry_only, problems
        )

    if problems:
        raise SpecError(problems, where)
    document = canonical_document(data)
    return SourceSpec(
        source_ref=source_ref,
        source_name=source_name,
        source_kind=source_kind,
        description=description,
        input=input_spec,
        id=id_spec,
        fields=rules,
        sidecar=sidecar,
        geometries=layers,
        attach_to=attach_to,
        sha256=spec_sha256(document),
        document=document,
        path=path,
    )


def load_spec(path: str | Path) -> SourceSpec:
    """Read and validate a YAML spec file (`sha256` is its canonical hash)."""
    path = Path(path)
    raw = path.read_bytes()
    try:
        data = yaml.safe_load(raw)
    except yaml.YAMLError as err:
        raise SpecError([f"not valid YAML: {err}"], f"source spec {path}") from err
    return parse_spec(data, path=path)
