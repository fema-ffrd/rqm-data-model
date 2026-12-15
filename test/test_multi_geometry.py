"""Multi-geometry and export-profile tests (ADR-universal-building-schema).

An NSI slice that holds the 50 Rockwall buildings is loaded through the NSI
spec as `g1`; the geometry-only spec `rockwall-lod.yaml` then attaches their
LOD0 footprints and LOD1 MultiPatch block models (a zipped FileGDB) as
`g2`. Later tests reload, attach with unmatched keys, load a primary 3D
source, and export through profiles. Tests run in file order and share one
scratch warehouse (`test/warehouse-geometry-pytest`, catalog `rqmg`) in the
session from conftest.py.
"""

from __future__ import annotations

import copy
import shutil
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
import yaml
from conftest import NSI_SPEC

TEST_DIR = Path(__file__).resolve().parent
SPECS = TEST_DIR / "data" / "sources"
ROCKWALL = (
    TEST_DIR
    / "data"
    / "rockwall_nsi_flood_building_versions"
    / "rockwall_nsi_flood_building_versions.gdb.zip"
)
WAREHOUSE = TEST_DIR / "warehouse-geometry-pytest"
CATALOG = "rqmg"
N_OTHER = 200
LOD0 = "RockwallArea_NSI_1pct_50Buildings_LOD0"

pytest.importorskip("pyspark")

from ingest_nsi import (  # type: ignore[import-not-found]
    NAMESPACE,
    SparkSettings,
    apply_schema,
    sedona_geom_sql,
    spark_conf,
    table_name,
)
from ingest_source import container_path, load_source  # type: ignore[import-not-found]
from sources import load_spec, parse_spec  # type: ignore[import-not-found]
from versioning import (  # type: ignore[import-not-found]
    building_ids_for,
    changes_in_version,
    check_consistency,
    check_inventory_invariants,
    commit_version,
    export_version,
    head_snapshots,
)


def t(table: str) -> str:
    return table_name(CATALOG, table, NAMESPACE)


def commit(g, version: str, source_ref: str) -> dict:
    return commit_version(
        g.spark, CATALOG, version, editor="pytest", source_ref=source_ref
    )


def rockwall_fd_ids() -> list[int]:
    import pyogrio

    _, table = pyogrio.read_arrow(
        str(container_path(ROCKWALL)), layer=LOD0, columns=["FD_ID"]
    )
    return sorted(int(v) for v in table["FD_ID"].to_pylist())


@pytest.fixture(scope="module")
def g(spark_session, nsi_parquet: Path, tmp_path_factory):
    spark = spark_session
    if WAREHOUSE.exists():
        shutil.rmtree(WAREHOUSE)
    WAREHOUSE.mkdir(parents=True)
    prefix = f"spark.sql.catalog.{CATALOG}"
    for key, value in spark_conf(
        SparkSettings(warehouse=WAREHOUSE, catalog=CATALOG)
    ).items():
        if key == prefix or key.startswith(f"{prefix}."):
            spark.conf.set(key, value)
    apply_schema(spark, CATALOG)
    work = tmp_path_factory.mktemp("geometry")
    ids = rockwall_fd_ids()
    full = pq.read_table(nsi_parquet)
    rockwall = pc.is_in(full["fd_id"], pa.array(ids))
    rows = pa.concat_tables(
        [full.filter(rockwall), full.filter(pc.invert(rockwall)).slice(0, N_OTHER)]
    )
    nsi = work / "nsi.parquet"
    pq.write_table(rows, nsi)
    ctx = SimpleNamespace(
        spark=spark,
        work=work,
        nsi=nsi,
        nsi_rows=rows,
        fd_ids=ids,
        nsi_spec=load_spec(NSI_SPEC),
        lod_spec=load_spec(SPECS / "rockwall-lod.yaml"),
    )
    load_source(spark, ctx.nsi_spec, nsi, CATALOG, version="g1")
    commit(ctx, "g1", "NSI")
    ctx.lod = load_source(spark, ctx.lod_spec, ROCKWALL, CATALOG, version="g2")
    ctx.g2 = commit(ctx, "g2", "ROCKWALL-LOD")
    return ctx


def test_attach_adds_footprints_and_3d_envelopes(g) -> None:
    assert g.lod["n_buildings"] == 0 and g.lod["n_unmatched"] == 0
    assert g.lod["n_geometries"] == 2 * len(g.fd_ids) == 100
    ids = building_ids_for(g.spark, "NSI", g.fd_ids)
    rows = g.spark.sql(
        f"""
        SELECT role, lod, purpose, is_selected_for_export AS selected,
               COUNT(*) AS n, COUNT(DISTINCT building_id) AS n_buildings,
               MIN(ST_NDims({sedona_geom_sql()})) AS min_dims,
               MIN(ST_ZMin({sedona_geom_sql()})) AS z_min,
               MAX(ST_ZMax({sedona_geom_sql()})) AS z_max,
               COLLECT_SET(ST_GeometryType({sedona_geom_sql()})) AS types
        FROM {t("geometries")} WHERE source_ref = 'ROCKWALL-LOD'
        GROUP BY role, lod, purpose, is_selected_for_export ORDER BY lod
        """
    ).collect()
    footprint, envelope = rows
    assert (footprint.role, footprint.lod, footprint.n) == ("footprint", 0, 50)
    assert (envelope.role, envelope.lod, envelope.n) == ("envelope_3d", 1, 50)
    assert {r.purpose for r in rows} == {"display"} and not any(
        r.selected for r in rows
    )
    assert envelope.min_dims == 3 and envelope.types == ["ST_MultiPolygon"]
    # Absolute elevations in meters (ground elevation plus building height).
    assert 100 < envelope.z_min < envelope.z_max < 250
    attached = {
        r.building_id
        for r in g.spark.sql(
            f"SELECT DISTINCT building_id FROM {t('geometries')} "
            "WHERE source_ref = 'ROCKWALL-LOD'"
        ).collect()
    }
    assert attached == set(ids.values())


def test_attach_is_recorded_as_geometry_changes(g) -> None:
    assert (g.g2["n_added"], g.g2["n_removed"], g.g2["n_changed"]) == (0, 0, 50)
    changes = changes_in_version(g.spark, CATALOG, "g2").collect()
    assert {tuple(r.changed_columns) for r in changes} == {
        ("geometry:envelope_3d:lod1", "geometry:footprint:lod0")
    }
    snapshots = head_snapshots(g.spark, CATALOG)
    assert check_inventory_invariants(g.spark, CATALOG, snapshots) == []


def test_nsi_reload_keeps_attached_geometries(g) -> None:
    """Reloading the buildings' source is scoped to its own geometries; a
    building it removes takes its attached geometries with it."""
    dropped = g.fd_ids[0]
    rows = g.nsi_rows.filter(pc.not_equal(g.nsi_rows["fd_id"], dropped))
    path = g.work / "nsi-minus-one.parquet"
    pq.write_table(rows, path)
    load_source(g.spark, g.nsi_spec, path, CATALOG)
    info = commit(g, "g3", "NSI")
    assert (info["n_removed"], info["n_changed"]) == (1, 0)
    counts = {
        (r.role, r.lod): r.n
        for r in g.spark.sql(
            f"SELECT role, lod, COUNT(*) AS n FROM {t('geometries')} "
            "WHERE source_ref = 'ROCKWALL-LOD' GROUP BY role, lod"
        ).collect()
    }
    assert counts == {("footprint", 0): 49, ("envelope_3d", 1): 49}


def test_unmatched_attach_keys_error_or_skip(g, tmp_path: Path) -> None:
    """The LOD layers still hold the removed building's FD_ID."""
    with pytest.raises(ValueError, match="1 keys in FD_ID match no NSI building"):
        load_source(g.spark, g.lod_spec, ROCKWALL, CATALOG)
    data = yaml.safe_load((SPECS / "rockwall-lod.yaml").read_text())
    for entry in data["geometries"]:
        entry["on_unmatched"] = "skip"
    lenient = parse_spec(data)
    result = load_source(g.spark, lenient, ROCKWALL, CATALOG)
    assert (result["n_unmatched"], result["n_geometries"]) == (2, 98)
    # Nothing changed: the lenient reload writes the same 98 geometries.
    info = commit(g, "g4", "ROCKWALL-LOD")
    assert (info["n_added"], info["n_removed"], info["n_changed"]) == (0, 0, 0)


def test_dropping_a_layer_removes_its_geometries(g) -> None:
    data = yaml.safe_load((SPECS / "rockwall-lod.yaml").read_text())
    data["geometries"] = [
        {**e, "on_unmatched": "skip"} for e in data["geometries"] if e["lod"] == 0
    ]
    load_source(g.spark, parse_spec(data), ROCKWALL, CATALOG)
    info = commit(g, "g5", "ROCKWALL-LOD")
    assert info["n_changed"] == 49
    changes = changes_in_version(g.spark, CATALOG, "g5").collect()
    assert {tuple(r.changed_columns) for r in changes} == {
        ("geometry:envelope_3d:lod1",)
    }


def _cube_wkb(x: float, y: float, size: float, top: float) -> bytes:
    import shapely

    corners = [(x, y), (x + size, y), (x + size, y + size), (x, y + size)]
    faces = [
        [(cx, cy, 0.0) for cx, cy in corners],
        [(cx, cy, top) for cx, cy in corners],
    ]
    for (ax, ay), (bx, by) in zip(corners, corners[1:] + corners[:1]):
        faces.append([(ax, ay, 0.0), (bx, by, 0.0), (bx, by, top), (ax, ay, top)])
    return shapely.to_wkb(
        shapely.MultiPolygon([shapely.Polygon(f) for f in faces]),
        flavor="iso",
        output_dimension=3,
    )


MODELS = {
    "source_ref": "CITY-MODELS",
    "source_name": "City 3D models",
    "source_kind": "remote_sensing",
    "input": {
        "format": "parquet",
        "crs": "EPSG:3857",
        "geometry": {"kind": "surface_3d", "column": "model", "lod": 2, "z_unit": "ft"},
    },
    "id": {"column": "MODEL_ID"},
    "fields": {"occupancy_type": {"default": "RES1"}, "building_height": "HEIGHT_FT"},
}


def test_primary_3d_source_gets_a_computation_point(g, tmp_path: Path) -> None:
    """A source whose only geometry is 3D: the envelope is stored with Z in
    meters (z_unit ft), and the computation point is the point on surface
    of its 2D projection, inside the footprint."""
    x0, y0 = -10724000.0, 3890000.0
    table = pa.table(
        {
            "MODEL_ID": [1.0, 2.0],  # float ids are normalized to "1", "2"
            "HEIGHT_FT": [10.0, 20.0],
            "model": [_cube_wkb(x0, y0, 10, 10.0), _cube_wkb(x0 + 50, y0, 10, 20.0)],
        }
    )
    path = tmp_path / "models.parquet"
    pq.write_table(table, path)
    result = load_source(g.spark, parse_spec(MODELS), path, CATALOG)
    assert (result["n_buildings"], result["n_geometries"]) == (2, 4)
    rows = g.spark.sql(
        f"""
        SELECT b.source_record_id AS rid, g.role, g.lod,
               ST_ZMax({sedona_geom_sql("g.geom")}) AS z_max,
               CASE WHEN g.role = 'point' THEN ST_X({sedona_geom_sql("g.geom")}) END AS x
        FROM {t("geometries")} g JOIN {t("buildings")} b USING (building_id)
        WHERE b.source_ref = 'CITY-MODELS' ORDER BY rid, g.role
        """
    ).collect()
    by_role = {(r.rid, r.role): r for r in rows}
    assert set(by_role) == {
        ("1", "envelope_3d"), ("1", "point"), ("2", "envelope_3d"), ("2", "point")
    }  # fmt: skip
    assert by_role[("1", "envelope_3d")].lod == 2
    assert by_role[("2", "envelope_3d")].z_max == pytest.approx(20 * 0.3048)
    assert x0 < by_role[("1", "point")].x < x0 + 10


def test_flat_surfaces_are_refused_as_3d(g, tmp_path: Path) -> None:
    import shapely

    table = pa.table(
        {
            "MODEL_ID": ["flat"],
            "HEIGHT_FT": [5.0],
            "model": [shapely.to_wkb(shapely.box(0, 0, 10, 10))],
        }
    )
    path = tmp_path / "flat.parquet"
    pq.write_table(table, path)
    spec = copy.deepcopy(MODELS)
    spec["source_ref"] = "FLAT-MODELS"
    with pytest.raises(ValueError, match="ST_MultiPolygon with Z"):
        load_source(g.spark, parse_spec(spec), path, CATALOG)


def test_consistency_with_3d_and_attached_geometries(g) -> None:
    commit(g, "g6", "CITY-MODELS")
    assert check_consistency(g.spark, CATALOG) == []


def test_inland_consequences_profile(g, tmp_path: Path) -> None:
    manifest = export_version(
        g.spark,
        CATALOG,
        "g1",
        tmp_path / "inland",
        profile="inland-consequences",
        include_lineage=False,
    )
    assert manifest["profile"] == "inland-consequences"
    assert len(manifest["profile_sha256"]) == 64
    out = pq.read_table(tmp_path / "inland").to_pandas()
    assert list(out.columns)[:4] == [
        "id",
        "source_ref",
        "source_record_id",
        "occupancy_type",
    ]
    assert "geometry" not in out.columns and len(out) == manifest["row_count"]
    raw = g.nsi_rows.to_pandas().set_index("fd_id")
    inland = {
        "S": "SLAB",
        "C": "SHALLOW",
        "P": "SHALLOW",
        "W": "SHALLOW",
        "B": "BASEMENT",
    }
    for row in out.itertuples():
        src = raw.loc[int(row.source_record_id)]
        assert row.foundation_type == inland[src.found_type]
        assert row.building_cost == pytest.approx(src.val_struct)


def test_nsi_profile_rebuilds_the_nsi_layout(g, tmp_path: Path) -> None:
    """canonical columns + sidecar -> the NSI 2022 layout, matching the input."""
    export_version(
        g.spark,
        CATALOG,
        "g1",
        tmp_path / "nsi",
        profile="nsi-2022",
        include_lineage=False,
    )
    out = pq.read_table(tmp_path / "nsi")
    raw = g.nsi_rows
    assert set(out.column_names) == set(raw.column_names)
    ordered = out.sort_by("fd_id").select(raw.column_names)
    expected = raw.sort_by("fd_id")
    for column in (
        "fd_id", "occtype", "bldgtype", "found_type", "val_struct", "cbfips",
        "firmzone", "pop2amu65", "crerank", "shape",
    ):  # fmt: skip
        assert ordered[column].to_pylist() == expected[column].to_pylist(), column


def test_profile_exports_3d_geometry(g, tmp_path: Path) -> None:
    profile = tmp_path / "models.yaml"
    profile.write_text(
        yaml.safe_dump(
            {
                "profile": "models",
                "geometry": {"as": "wkt", "role": "envelope_3d", "lod": 1},
                "columns": {"id": "source_record_id"},
            }
        )
    )
    export_version(
        g.spark,
        CATALOG,
        "g2",
        tmp_path / "out",
        sources=["NSI"],
        profile=profile,
        include_lineage=False,
    )
    out = pq.read_table(tmp_path / "out").to_pandas().dropna()
    assert len(out) == 50
    assert all(w.startswith("MULTIPOLYGON Z") for w in out["geometry"])
