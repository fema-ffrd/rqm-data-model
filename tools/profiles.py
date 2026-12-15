"""Export profiles: how canonical buildings map onto a consuming tool's input
schema (ADR-universal-building-schema, RQM-06).

A profile is the mirror image of a source spec. A spec normalizes a source's
columns onto the universal building schema at ingest; a profile
denormalizes the canonical columns into the layout one tool expects at
export (`versioning.export_version(..., profile=...)`, CLI
`rqm_version.py export ... --profile NAME_OR_PATH`):

    profile: inland-consequences
    description: ...
    geometry: {as: none}             # wkb | wkt | lonlat | none
    columns:                         # output column -> rule
      id: {from: building_id, type: string}
      occupancy_type: occupancy_type             # shorthand for {from: ...}
      foundation_type:
        from: foundation_type
        map: {S: SLAB, C: SHALLOW, B: BASEMENT, I: PILE}
      grnd_elv_m: {expr: "ground_elevation * 0.3048"}
      pop2amu65: {sidecar: pop2amu65, type: double}

A column rule is exactly one of `from` (a canonical `buildings` column),
`expr` (a Spark SQL expression over the canonical columns), or `sidecar` (a
key of the building's `source_attributes`, NULL for sources without it),
optionally with a `map` code crosswalk, a `default` replacing NULL, and a
`type` to cast to. `geometry` selects one geometry per building (default:
the selected computation point) and writes it as WKB or WKT (`column`, default
`geometry`) or as WGS84 `x` / `y` columns (`lonlat`, points only).

Bundled profiles live in `tools/profiles/` and are named by their file stem;
any other profile is given by path. Profiles are hashed like specs
(`sources.canonical_document`), and the export manifest records the hash.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from sources import (
    COMPUTED_FIELDS,
    GEOMETRY_PURPOSES,
    GEOMETRY_ROLES,
    MAPPABLE_FIELDS,
    ROLE_LODS,
    SIDECAR_KEY_RE,
    SpecError,
    _str,
    _unknown_keys,
    canonical_document,
    spec_sha256,
)

HERE = Path(__file__).resolve().parent
PROFILE_DIR = HERE / "profiles"

CANONICAL_COLUMNS: tuple[str, ...] = (*COMPUTED_FIELDS, *MAPPABLE_FIELDS)
OUTPUT_TYPES: tuple[str, ...] = (
    "string", "double", "float", "bigint", "int", "smallint", "boolean", "date",
    "timestamp",
)  # fmt: skip
GEOMETRY_OUTPUTS: tuple[str, ...] = ("wkb", "wkt", "lonlat", "none")
COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")

_TOP_KEYS = {"profile", "description", "geometry", "columns"}
_RULE_KEYS = {"from", "expr", "sidecar", "map", "default", "type"}
_GEOMETRY_KEYS = {"as", "role", "purpose", "lod", "column", "x", "y"}


@dataclass(frozen=True)
class ProfileColumn:
    """One output column of a profile."""

    name: str
    source: str | None = None  # YAML `from`: a canonical buildings column
    expr: str | None = None
    sidecar: str | None = None
    mapping: Mapping[str, Any] | None = None
    default: Any = None
    type: str | None = None


@dataclass(frozen=True)
class GeometryOutput:
    """Which geometry a profile exports, and how."""

    format: str = "none"  # YAML `as`
    role: str = "point"
    purpose: str = "computation"
    lod: int = 0
    column: str = "geometry"
    x: str = "x"
    y: str = "y"

    @property
    def is_computation_point(self) -> bool:
        return (self.role, self.purpose) == ("point", "computation")

    @property
    def output_columns(self) -> tuple[str, ...]:
        if self.format == "none":
            return ()
        return (self.x, self.y) if self.format == "lonlat" else (self.column,)


@dataclass(frozen=True)
class ExportProfile:
    """A validated export profile (see the module docstring)."""

    name: str
    description: str | None
    columns: tuple[ProfileColumn, ...]
    geometry: GeometryOutput
    sha256: str = ""
    document: str = ""
    path: Path | None = None

    @property
    def uses_sidecar(self) -> bool:
        return any(c.sidecar for c in self.columns)


def _parse_column(name: str, raw: Any, problems: list[str]) -> ProfileColumn | None:
    where = f"columns.{name}"
    if not COLUMN_RE.match(name):
        problems.append(f"{where}: output column names must match {COLUMN_RE.pattern}")
    if isinstance(raw, str):
        raw = {"from": raw}
    if not isinstance(raw, Mapping):
        problems.append(f"{where}: expected a column name or a mapping, got {raw!r}")
        return None
    _unknown_keys(raw, _RULE_KEYS, where, problems)
    source, expr, sidecar = raw.get("from"), raw.get("expr"), raw.get("sidecar")
    mapping, default, dtype = raw.get("map"), raw.get("default"), raw.get("type")
    given = [k for k in ("from", "expr", "sidecar") if raw.get(k) is not None]
    if len(given) > 1:
        problems.append(f"{where}: use exactly one of 'from', 'expr', or 'sidecar'")
    if not given and default is None:
        problems.append(f"{where}: needs 'from', 'expr', 'sidecar', or 'default'")
    if source is not None and source not in CANONICAL_COLUMNS:
        problems.append(f"{where}: 'from' {source!r} is not a buildings column")
    if expr is not None and _str(expr) is None:
        problems.append(f"{where}: 'expr' must be a non-empty Spark SQL expression")
    if sidecar is not None and (
        not isinstance(sidecar, str) or not SIDECAR_KEY_RE.match(sidecar)
    ):
        problems.append(f"{where}: 'sidecar' must be a sidecar key")
    if mapping is not None:
        if not isinstance(mapping, Mapping) or not mapping:
            problems.append(f"{where}: 'map' must be a non-empty mapping of codes")
            mapping = None
        elif expr is not None:
            problems.append(f"{where}: 'map' needs 'from' or 'sidecar'")
        else:
            mapping = {str(k): v for k, v in mapping.items()}
    if dtype is not None and dtype not in OUTPUT_TYPES:
        problems.append(
            f"{where}: type {dtype!r} is not one of {', '.join(OUTPUT_TYPES)}"
        )
    return ProfileColumn(name, source, expr, sidecar, mapping, default, dtype)


def _parse_geometry(raw: Any, problems: list[str]) -> GeometryOutput:
    if raw is None:
        return GeometryOutput()
    if not isinstance(raw, Mapping):
        problems.append("geometry: must be a mapping {as, role, purpose, lod, ...}")
        return GeometryOutput()
    _unknown_keys(raw, _GEOMETRY_KEYS, "geometry", problems)
    fmt = raw.get("as", "none")
    if fmt not in GEOMETRY_OUTPUTS:
        problems.append(
            f"geometry.as: {fmt!r} is not one of {', '.join(GEOMETRY_OUTPUTS)}"
        )
        fmt = "none"
    role = raw.get("role", "point")
    if role not in GEOMETRY_ROLES:
        problems.append(
            f"geometry.role: {role!r} is not one of {', '.join(GEOMETRY_ROLES)}"
        )
        role = "point"
    purpose = raw.get("purpose", "computation" if role == "point" else "display")
    if purpose not in GEOMETRY_PURPOSES:
        problems.append(
            f"geometry.purpose: {purpose!r} is not one of {', '.join(GEOMETRY_PURPOSES)}"
        )
    lod = raw.get("lod", ROLE_LODS[role][0])
    if lod not in ROLE_LODS[role]:
        problems.append(f"geometry.lod: {lod!r} is not a level of detail of {role!r}")
    if fmt == "lonlat" and role != "point":
        problems.append("geometry.as: lonlat only applies to role point")
    names = {
        k: raw.get(k, d) for k, d in (("column", "geometry"), ("x", "x"), ("y", "y"))
    }
    for key, value in names.items():
        if not isinstance(value, str) or not COLUMN_RE.match(value):
            problems.append(f"geometry.{key}: {value!r} is not a column name")
    return GeometryOutput(
        fmt, role, purpose, lod, names["column"], names["x"], names["y"]
    )


def parse_profile(data: Any, *, path: Path | None = None) -> ExportProfile:
    """Validate a profile given as parsed YAML; raise `SpecError` listing
    every problem."""
    problems: list[str] = []
    where = f"export profile {path}" if path else "export profile"
    if not isinstance(data, Mapping):
        raise SpecError(["the profile must be a YAML mapping"], where)
    _unknown_keys(data, _TOP_KEYS, "profile", problems)
    name = _str(data.get("profile"))
    if name is None:
        problems.append("profile: required (the profile name)")
    description = data.get("description")
    if description is not None and not isinstance(description, str):
        problems.append("description: must be text")
    geometry = _parse_geometry(data.get("geometry"), problems)
    raw_columns = data.get("columns")
    columns: list[ProfileColumn] = []
    if not isinstance(raw_columns, Mapping) or not raw_columns:
        problems.append("columns: required mapping of output column -> rule")
    else:
        for col_name, raw in raw_columns.items():
            column = _parse_column(str(col_name), raw, problems)
            if column is not None:
                columns.append(column)
    seen: dict[str, str] = {}
    for out in (*(c.name for c in columns), *geometry.output_columns):
        if out.lower() in seen:
            problems.append(f"columns: output column {out!r} is written twice")
        seen[out.lower()] = out
    if problems:
        raise SpecError(problems, where)
    document = canonical_document(data)
    return ExportProfile(
        name=name,
        description=description,
        columns=tuple(columns),
        geometry=geometry,
        sha256=spec_sha256(document),
        document=document,
        path=path,
    )


def bundled_profiles() -> list[str]:
    """Names of the profiles shipped in `tools/profiles/`."""
    return sorted(p.stem for p in PROFILE_DIR.glob("*.yaml"))


def load_profile(name_or_path: str | Path) -> ExportProfile:
    """A bundled profile by name, or a profile YAML file by path."""
    path = Path(name_or_path)
    if not path.suffix and (PROFILE_DIR / f"{path.name}.yaml").exists():
        path = PROFILE_DIR / f"{path.name}.yaml"
    if not path.exists():
        raise FileNotFoundError(
            f"no export profile {str(name_or_path)!r} (bundled: "
            f"{', '.join(bundled_profiles())}; or give a path)"
        )
    try:
        data = yaml.safe_load(path.read_bytes())
    except yaml.YAMLError as err:
        raise SpecError([f"not valid YAML: {err}"], f"export profile {path}") from err
    return parse_profile(data, path=path)
