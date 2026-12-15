"""Source spec and export profile parsing and validation (ADR-multi-source,
ADR-universal-building-schema); no Spark needed."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest
import yaml

TEST_DIR = Path(__file__).resolve().parent
REPO = TEST_DIR.parent
DEMO_SPECS = sorted((TEST_DIR / "data" / "sources").glob("*.yaml"))

from profiles import (  # type: ignore[import-not-found]
    bundled_profiles,
    load_profile,
    parse_profile,
)
from sources import (  # type: ignore[import-not-found]
    ENUM_FIELDS,
    MAPPABLE_FIELDS,
    SOURCE_KINDS,
    SpecError,
    load_spec,
    parse_spec,
    valid_code,
)

VALID = {
    "source_ref": "COUNTY-ASSESSOR",
    "source_name": "Example County Assessor Parcels",
    "source_kind": "local_inventory",
    "input": {
        "format": "gpkg",
        "layer": "parcels",
        "crs": "EPSG:2276",
        "geometry": {"kind": "polygon", "column": "geom"},
    },
    "id": {"column": "PARCEL_ID"},
    "fields": {
        "occupancy_type": {
            "from": "LANDUSE",
            "map": {"A1": "RES1"},
            "default": "RES1",
        },
        "building_cost": {"expr": "IMPR_VAL * 1.0"},
        "first_floor_height": {"from": "FFE_IN", "unit": "in"},
        "foundation_type": {"from": "FOUND", "map": {"SLAB": "S", "CRAWL": "C"}},
        "number_stories": "STORIES",
    },
}


def spec_with(**changes) -> dict:
    """VALID with dotted-path changes; a value of None deletes the key."""
    data = copy.deepcopy(VALID)
    for path, value in changes.items():
        *parents, leaf = path.split("__")
        node = data
        for key in parents:
            node = node[key]
        if value is None:
            node.pop(leaf, None)
        else:
            node[leaf] = value
    return data


def problems(data) -> list[str]:
    with pytest.raises(SpecError) as err:
        parse_spec(data)
    return err.value.problems


def test_valid_spec_parses() -> None:
    spec = parse_spec(VALID)
    assert spec.source_ref == "COUNTY-ASSESSOR"
    assert spec.id.column == "PARCEL_ID" and not spec.is_geometry_only
    assert spec.input.geometry.kind == "polygon"
    rules = spec.rules
    assert rules["number_stories"].source == "STORIES"  # string shorthand = from
    assert rules["occupancy_type"].mapping == {"A1": "RES1"}
    assert rules["building_cost"].expr == "IMPR_VAL * 1.0"
    assert rules["first_floor_height"].unit_factor == pytest.approx(1 / 12)
    assert spec.input_columns == {
        "PARCEL_ID", "geom", "LANDUSE", "FOUND", "STORIES", "FFE_IN"
    }  # fmt: skip


def test_mappable_fields_mirror_the_buildings_columns() -> None:
    """sources.py mirrors the canonical columns without importing PySpark;
    longitude / latitude are derived, never mapped."""
    from ingest_nsi import BUILDINGS_CAST  # type: ignore[import-not-found]

    derived = {"longitude", "latitude"}
    assert dict(MAPPABLE_FIELDS) == {
        k: v for k, v in BUILDINGS_CAST.items() if k not in derived
    }


@pytest.mark.parametrize("path", DEMO_SPECS, ids=lambda p: p.stem)
def test_demo_specs_are_valid(path: Path) -> None:
    assert load_spec(path).path == path


def test_nsi_is_a_spec_like_any_other() -> None:
    """NSI is not built in: its user-style spec has hashed ids like every
    source, and its NSI-only fields go to the sidecar."""
    spec = load_spec(TEST_DIR / "data" / "sources" / "nsi-2022-public.yaml")
    assert (spec.source_ref, spec.id.column) == ("NSI", "fd_id")
    assert spec.rules["general_building_type"].mapping["H"] == "MH"
    assert {"pop2amu65", "firmzone", "crerank"} <= set(spec.sidecar_schema)
    assert spec.geometry_source_refs == "NSI:<source>"


def test_enums_match_the_data_dictionary() -> None:
    dictionary = yaml.safe_load(
        (REPO / "data-dictionary" / "data-dictionary.yaml").read_text()
    )
    enums = dictionary["enums"]
    for name, codes in ENUM_FIELDS.items():
        assert list(codes) == enums[name], name
    assert list(SOURCE_KINDS) == enums["source_kind"]


def test_invalid_crosswalk_code_is_rejected() -> None:
    bad = spec_with(fields__occupancy_type={"from": "LANDUSE", "map": {"A1": "RES9"}})
    [problem] = problems(bad)
    assert "fields.occupancy_type" in problem and "'RES9'" in problem


def test_qualified_occupancy_codes_are_valid() -> None:
    assert valid_code("occupancy_type", "RES1-1SNB")
    assert valid_code("occupancy_type", "COM1")
    assert not valid_code("occupancy_type", "RES9-1SNB")
    assert not valid_code("foundation_type", "S-1")
    assert valid_code("foundation_type", "I")  # pile, absent before 1.0


def test_every_problem_is_reported_at_once() -> None:
    bad = spec_with(
        source_ref="county assessor",
        source_kind="county",
        input__crs="2276",
        input__geometry={"kind": "line", "column": "geom"},
        fields__foundation_type={"from": "FOUND", "map": {"SLAB": "SLAB"}},
        fields__building_id="PARCEL_ID",
        fields__building_cost={"from": "IMPR_VAL", "expr": "IMPR_VAL * 1.0"},
    )
    found = "\n".join(problems(bad))
    for expected in (
        "source_ref:",
        "source_kind:",
        "input.crs:",
        "input.geometry.kind:",
        "fields.foundation_type: map value 'SLAB'",
        "fields.building_id: not a mappable",
        "fields.building_cost: use exactly one of",
    ):
        assert expected in found


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"fields__occupancy_type": None}, "fields.occupancy_type: required"),
        ({"id": {"column": "PARCEL_ID", "scheme": "native"}}, "id.scheme: removed"),
        ({"id": {"scheme": "hash"}}, "id: required"),
        ({"input__layer": None}, "input.layer: required for gpkg"),
        ({"input__format": "shp"}, "input.format:"),
        (
            {"input__geometry": {"kind": "polygon", "lon": "X", "lat": "Y"}},
            "polygon geometries need a geometry 'column'",
        ),
        ({"fields__longitude": "LON"}, "fields.longitude: not a mappable"),
        (
            {"fields__number_stories": {"from": "STORIES", "default": "two"}},
            "must be a number",
        ),
        ({"fields__occupancy_type": {"map": {"A1": "RES1"}}}, "'map' needs 'from'"),
        ({"fields__building_cost": {"expr": "  "}}, "'expr' must be a non-empty"),
        ({"fields__area": {"from": "SQM", "unit": "ft"}}, "unit 'ft' is not one of"),
        ({"fields__building_cost": {"from": "V", "unit": "m"}}, "'unit' only applies"),
        ({"surprise": 1}, "unknown key 'surprise'"),
        ({"fields__number_stories": {"form": "STORIES"}}, "unknown key 'form'"),
        (
            {"geometries": [{"layer": "models", "kind": "surface_3d"}]},
            "geometries[0].key: required",
        ),
        (
            {"geometries": [{"layer": "fp", "kind": "polygon", "key": "ID"}]},
            "input.geometry already writes the footprint lod 0 display",
        ),
        (
            {
                "geometries": [
                    {"layer": "m", "kind": "surface_3d", "key": "ID", "lod": 0}
                ]
            },
            "geometries[0].lod: 0 is not a level of detail",
        ),
        (
            {
                "geometries": [
                    {
                        "layer": "m",
                        "kind": "surface_3d",
                        "key": "ID",
                        "purpose": "computation",
                    }
                ]
            },
            "geometries[0].purpose: 'computation'",
        ),
        (
            {"geometries": [{"kind": "surface_3d", "key": "ID", "column": "g"}]},
            "geometries[0].key: only applies to other layers",
        ),
        (
            {"input__geometry": {"kind": "surface_3d", "lon": "X", "lat": "Y"}},
            "surface_3d geometries need a geometry 'column'",
        ),
    ],
)
def test_spec_validation_rules(changes: dict, expected: str) -> None:
    assert any(expected in p for p in problems(spec_with(**changes))), problems(
        spec_with(**changes)
    )


def test_default_only_rule_is_a_constant() -> None:
    spec = parse_spec(spec_with(fields__occupancy_type={"default": "RES1"}))
    rule = spec.rules["occupancy_type"]
    assert (rule.source, rule.expr, rule.default) == (None, None, "RES1")


def test_csv_lonlat_points_and_numeric_map_keys() -> None:
    spec = parse_spec(
        spec_with(
            input={
                "format": "csv",
                "crs": "EPSG:4326",
                "geometry": {"kind": "point", "lon": "LON", "lat": "LAT"},
            },
            fields__occupancy_type={"from": "USE", "map": {1: "RES1", 2: "COM1"}},
        )
    )
    assert spec.rules["occupancy_type"].mapping == {"1": "RES1", "2": "COM1"}
    assert {"LON", "LAT", "USE"} <= spec.input_columns


def test_load_spec_reports_yaml_errors(tmp_path: Path) -> None:
    path = tmp_path / "broken.yaml"
    path.write_text("source_ref: [unclosed\n")
    with pytest.raises(SpecError, match="not valid YAML"):
        load_spec(path)


def test_spec_hash_ignores_yaml_cosmetics(tmp_path: Path) -> None:
    compact = tmp_path / "compact.yaml"
    compact.write_text(yaml.safe_dump(VALID, sort_keys=True))
    reordered = dict(reversed(list(VALID.items())))
    reordered["fields"] = dict(reversed(list(VALID["fields"].items())))
    pretty = tmp_path / "pretty.yaml"
    pretty.write_text(
        "# a comment\n"
        + yaml.safe_dump(reordered, sort_keys=False, indent=4, width=40)
        + "\n\n"
    )
    a, b = load_spec(compact), load_spec(pretty)
    assert a.sha256 == b.sha256 == parse_spec(VALID).sha256
    assert a.document == b.document
    assert hashlib.sha256(a.document.encode()).hexdigest() == a.sha256
    assert json.loads(a.document) == json.loads(json.dumps(VALID))


@pytest.mark.parametrize(
    "changes",
    [
        {"fields__number_stories": "FLOORS"},
        {"fields__first_floor_height": {"expr": "FFE_IN / 12"}},
        {"fields__occupancy_type": {"from": "LANDUSE", "map": {"A1": "RES2"}}},
        {"description": "now documented"},
        {"sidecar": {"fields": {"zoning": "ZONING"}}},
    ],
)
def test_spec_hash_changes_with_semantics(changes: dict) -> None:
    assert parse_spec(spec_with(**changes)).sha256 != parse_spec(VALID).sha256


def test_sidecar_rule_shapes() -> None:
    spec = parse_spec(
        spec_with(
            sidecar={
                "fields": {
                    "policy_term": {"from": "POLICY_TERM"},
                    "premium_usd": {"from": "PREMIUM", "type": "double"},
                    "deductible_pct": "DEDUCTIBLE_PCT",
                    # The raw code behind a crosswalk can be kept too.
                    "landuse_code": "LANDUSE",
                }
            }
        )
    )
    assert [(r.key, r.source, r.type) for r in spec.sidecar] == [
        ("policy_term", "POLICY_TERM", "string"),
        ("premium_usd", "PREMIUM", "double"),
        ("deductible_pct", "DEDUCTIBLE_PCT", "string"),
        ("landuse_code", "LANDUSE", "string"),
    ]
    assert spec.sidecar_schema == {
        "policy_term": "string",
        "premium_usd": "double",
        "deductible_pct": "string",
        "landuse_code": "string",
    }
    assert {"POLICY_TERM", "PREMIUM", "DEDUCTIBLE_PCT"} <= spec.input_columns
    assert parse_spec(VALID).sidecar == () and parse_spec(VALID).sidecar_schema is None


@pytest.mark.parametrize(
    ("sidecar", "expected"),
    [
        ({"fields": {"number_stories": "FLOORS"}}, "already mapped in fields"),
        ({"fields": {"content_cost": "CONTENTS"}}, "is a buildings column"),
        ({"fields": {"CONTENT_COST": "CONTENTS"}}, "is a buildings column"),
        ({"fields": {"longitude": "LON"}}, "is a buildings column"),
        ({"fields": {"building_id": "PARCEL_ID"}}, "is a buildings column"),
        ({"fields": {"source_ref": "SRC"}}, "is a buildings column"),
        ({"fields": {"source_record_id": "PARCEL_ID"}}, "is a buildings column"),
        ({"fields": {"ingested_at": "TS"}}, "is a buildings column"),
        ({"fields": {"premium": {"from": "P", "type": "money"}}}, "type 'money'"),
        ({"fields": {"premium": {"from": "P", "expr": "P * 2"}}}, "unknown key 'expr'"),
        ({"fields": {"premium": {"from": "P", "map": {"a": 1}}}}, "unknown key 'map'"),
        ({"fields": {"premium": {"from": "P", "default": 0}}}, "unknown key 'default'"),
        ({"fields": {"premium": {"type": "double"}}}, "'from' (the input column)"),
        ({"fields": {"bad key": "P"}}, "key must match"),
        ({"fields": {"premium": 3}}, "expected a column name"),
        ({"fields": {}}, "sidecar.fields: required"),
        ({"columns": {"premium": "P"}}, "unknown key 'columns'"),
        (["premium"], "sidecar: must be a mapping"),
    ],
)
def test_sidecar_validation_rules(sidecar, expected: str) -> None:
    found = problems(spec_with(sidecar=sidecar))
    assert any(expected in p for p in found), found


ATTACH = {
    "source_ref": "FOOTPRINTS-3D",
    "source_name": "Building models",
    "source_kind": "remote_sensing",
    "attach_to": "NSI",
    "input": {"format": "filegdb", "crs": "EPSG:3857"},
    "geometries": [
        {"layer": "LOD0", "kind": "polygon", "key": "FD_ID"},
        {
            "layer": "LOD2",
            "kind": "surface_3d",
            "lod": 2,
            "key": "FD_ID",
            "z_unit": "ft",
        },
    ],
}


def test_geometry_only_spec_parses() -> None:
    spec = parse_spec(ATTACH)
    assert spec.is_geometry_only and spec.attach_to == "NSI"
    assert spec.id is None and spec.fields == () and spec.input.geometry is None
    assert [(g.role, g.lod, g.purpose, g.key) for g in spec.geometries] == [
        ("footprint", 0, "display", "FD_ID"),
        ("envelope_3d", 2, "display", "FD_ID"),
    ]
    assert spec.geometries[1].z_unit == "ft" and spec.input_columns == set()


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"fields": {"occupancy_type": {"default": "RES1"}}}, "remove 'fields'"),
        ({"id": {"column": "FD_ID"}}, "remove 'id'"),
        ({"attach_to": "FOOTPRINTS-3D"}, "attach_to: must name another source"),
        ({"attach_to": "nsi"}, "attach_to: 'nsi' is not a source_ref"),
        ({"geometries": None}, "geometries: required for geometry-only specs"),
        ({"geometries": [{"layer": "LOD0", "kind": "polygon"}]}, "key: required"),
        ({"geometries": [{"kind": "polygon", "key": "FD_ID"}]}, "layer: required"),
        (
            {
                "geometries": [
                    {"layer": "L", "kind": "polygon", "key": "K", "z_unit": "yd"}
                ]
            },
            "z_unit: 'yd'",
        ),
        (
            {
                "geometries": [
                    {
                        "layer": "L",
                        "kind": "polygon",
                        "key": "K",
                        "on_unmatched": "drop",
                    }
                ]
            },
            "on_unmatched: 'drop'",
        ),
        (
            {
                "geometries": [
                    {"layer": "A", "kind": "surface_3d", "key": "K"},
                    {"layer": "B", "kind": "surface_3d", "key": "K"},
                ]
            },
            "geometries[0] already writes the envelope_3d lod 1",
        ),
    ],
)
def test_geometry_only_spec_validation(changes: dict, expected: str) -> None:
    data = {**copy.deepcopy(ATTACH), **changes}
    data = {k: v for k, v in data.items() if v is not None}
    found = problems(data)
    assert any(expected in p for p in found), found


@pytest.mark.parametrize("name", bundled_profiles())
def test_bundled_profiles_are_valid(name: str) -> None:
    profile = load_profile(name)
    assert profile.name == name and len(profile.sha256) == 64


def test_profile_shapes_and_validation() -> None:
    profile = parse_profile(
        {
            "profile": "demo",
            "geometry": {"as": "wkt", "role": "envelope_3d", "lod": 1},
            "columns": {
                "id": {"from": "building_id", "type": "string"},
                "fnd": {"from": "foundation_type", "map": {"S": "SLAB"}},
                "premium": {"sidecar": "premium_usd", "type": "double"},
            },
        }
    )
    assert profile.uses_sidecar
    assert (profile.geometry.purpose, profile.geometry.output_columns) == (
        "display",
        ("geometry",),
    )
    with pytest.raises(SpecError) as err:
        parse_profile(
            {
                "profile": "bad",
                "geometry": {"as": "lonlat", "role": "footprint", "column": "geometry"},
                "columns": {
                    "a": {"from": "occtype"},
                    "b": {"from": "area", "sidecar": "x"},
                    "geometry": "area",
                    "c": {"expr": "area * 2", "map": {"1": "2"}},
                },
            }
        )
    found = "\n".join(err.value.problems)
    for expected in (
        "'from' 'occtype' is not a buildings column",
        "use exactly one of 'from', 'expr', or 'sidecar'",
        "lonlat only applies to role point",
        "'map' needs 'from' or 'sidecar'",
    ):
        assert expected in found


@pytest.mark.parametrize("network", [False, True])
def test_synthetic_assessor_transform_ignores_proj_network(network: bool) -> None:
    """The synthetic assessor footprints use the NAD83 = WGS84 identity
    datum step, like Sedona's ST_Transform, whatever PROJ grids or network
    access are available. With PROJ's own choice, PROJ_NETWORK=ON shifts
    them ~0.45 m and the loaded points no longer land on the NSI points.
    """
    np = pytest.importorskip("numpy")
    pyproj = pytest.importorskip("pyproj")
    from synthetic_sources import (  # type: ignore[import-not-found]
        web_mercator_to_assessor_crs,
    )

    before = pyproj.network.is_network_enabled()
    pyproj.network.set_network_enabled(network)
    try:
        x, y = web_mercator_to_assessor_crs(
            np.array([-10736764.887]), np.array([3882038.146])
        )
    finally:
        pyproj.network.set_network_enabled(before)
    assert (x[0], y[0]) == (
        pytest.approx(2597629.2605, abs=1e-3),
        pytest.approx(7016504.8979, abs=1e-3),
    )
