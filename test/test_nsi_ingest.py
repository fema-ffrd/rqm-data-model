"""Smoke tests for the NSI sample loaded through its user-style spec
(`test/data/sources/nsi-2022-public.yaml`; ADR-universal-building-schema).

Asserts the seven validation rules from ADR-nsi-minimal and the five smoke
queries from the implementation plan. The session-scoped `ingested_spark`
fixture in conftest.py handles the slow Spark boot + initial load.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import NSI_SPEC

# Building pinned by the id tests: NSI fd_id 120262564.
PINNED_BUILDING_ID = -7521638688394794919

# NSI publishes x / y as WGS84 lon / lat of `shape`; the schema derives
# longitude / latitude from the computation point instead of mapping them.
DERIVED_NSI_COLUMNS = {"x", "y"}


def test_nsi_spec_reads_every_parquet_column(nsi_parquet: Path) -> None:
    """Every NSI parquet column is read by the NSI spec (into a canonical
    column, the sidecar, or the geometry), except the derived x / y, and
    every column the spec names is present. Guards against NSI release drift
    silently dropping fields: a new release with other columns needs its own
    spec.
    """
    from sources import load_spec  # type: ignore[import-not-found]

    spec = load_spec(NSI_SPEC)
    parquet_cols = {f.name for f in pq.ParquetFile(str(nsi_parquet)).schema_arrow}
    assert parquet_cols - spec.input_columns == DERIVED_NSI_COLUMNS
    assert spec.input_columns <= parquet_cols


def _write_geoparquet(path: Path, extra_columns: dict, covering: dict | None) -> Path:
    import json

    import pyarrow as pa

    geo_column: dict = {"encoding": "WKB", "geometry_types": ["Point"]}
    if covering is not None:
        geo_column["covering"] = covering
    table = pa.table({"fd_id": [1], "shape": [b"\x00"], **extra_columns})
    geo = {
        "version": "1.1.0",
        "primary_column": "shape",
        "columns": {"shape": geo_column},
    }
    table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, path)
    return path


def test_unreferenced_columns_ignore_geoparquet_covering(
    spark_session, tmp_path: Path
) -> None:
    """Release drift (a column the spec does not read) is reported, but
    GDAL's GeoParquet 1.1 `shape_bbox` covering is derived, not drift."""
    from ingest_nsi import geoparquet_covering_columns  # type: ignore[import-not-found]
    from ingest_source import unreferenced_columns  # type: ignore[import-not-found]
    from sources import parse_spec  # type: ignore[import-not-found]

    spec = parse_spec(
        {
            "source_ref": "NSI",
            "source_name": "NSI",
            "source_kind": "national_inventory",
            "input": {
                "format": "parquet",
                "crs": "EPSG:3857",
                "geometry": {"kind": "point", "column": "shape"},
            },
            "id": {"column": "fd_id"},
            "fields": {"occupancy_type": {"default": "RES1"}},
        }
    )
    bbox = {"xmin": 0.0, "ymin": 0.0, "xmax": 1.0, "ymax": 1.0}
    covering = {"bbox": {k: ["shape_bbox", k] for k in bbox}}
    covered = _write_geoparquet(
        tmp_path / "covered.parquet", {"shape_bbox": [bbox]}, covering
    )
    assert geoparquet_covering_columns(pq.read_schema(covered)) == {"shape_bbox"}
    assert unreferenced_columns(spark_session, spec, covered) == []
    drift = _write_geoparquet(
        tmp_path / "drift.parquet",
        {"shape_bbox": [{"xmin": 0.0}], "new_field": [1]},
        covering=None,
    )
    assert unreferenced_columns(spark_session, spec, drift) == [
        "new_field",
        "shape_bbox",
    ]


def test_buildings_row_count_matches_parquet(nsi_parquet: Path, ingested_spark) -> None:
    """Smoke query 1: buildings row count equals parquet row count."""
    spark, cat = ingested_spark
    n_rows_parquet = pq.ParquetFile(str(nsi_parquet)).metadata.num_rows
    n_rows_buildings = spark.table(f"{cat}.buildings").count()
    assert n_rows_buildings == n_rows_parquet


def test_counts_by_occupancy_have_no_null_occupancy(ingested_spark) -> None:
    """Smoke query 2: counts GROUP BY occupancy_type — no NULL occupancy_type."""
    spark, cat = ingested_spark
    counts = spark.sql(
        f"SELECT occupancy_type, COUNT(*) AS n FROM {cat}.buildings "
        "GROUP BY occupancy_type ORDER BY n DESC"
    ).collect()
    assert counts, "expected at least one occupancy_type group"
    assert all(row["occupancy_type"] is not None for row in counts)


def test_geometry_validity_and_srid(ingested_spark) -> None:
    """Smoke query 3: all geometries are valid and in EPSG:3857.

    `geom` is a native GEOMETRY(3857) column; Sedona validates it after the
    `spark_st_asbinary` bridge. Both the column SRID and the `crs` column
    must agree on EPSG:3857.
    """
    from ingest_nsi import sedona_geom_sql  # type: ignore[import-not-found]

    spark, cat = ingested_spark
    invalid = spark.sql(
        f"""
        SELECT COUNT(*) AS n_invalid
        FROM {cat}.geometries
        WHERE NOT ST_IsValid({sedona_geom_sql()})
           OR spark_st_srid(geom) != 3857
           OR crs != 'EPSG:3857'
        """
    ).collect()[0]["n_invalid"]
    assert invalid == 0, f"{invalid} geometries failed validity / CRS check"


def test_tables_are_iceberg_v3_with_native_geometry(ingested_spark) -> None:
    """Both tables are Iceberg format-version 3 of data model 1.0 and `geom`
    is a native GEOMETRY(3857) column (not WKB BINARY).
    """
    spark, cat = ingested_spark
    for table in ("buildings", "geometries"):
        props = {
            r.key: r.value
            for r in spark.sql(f"SHOW TBLPROPERTIES {cat}.{table}").collect()
        }
        assert props.get("format-version") == "3", f"{table}: {props}"
        assert props.get("rqm.schema-version") == "1.0", f"{table}: {props}"
        # Versioned loads and edits write deletion vectors, not file rewrites.
        for mode in ("write.delete.mode", "write.update.mode", "write.merge.mode"):
            assert props.get(mode) == "merge-on-read", (
                f"{table}: {mode}={props.get(mode)}"
            )
    geom_type = spark.table(f"{cat}.geometries").schema["geom"].dataType.simpleString()
    assert geom_type == "geometry(3857)", geom_type


def test_building_id_is_the_hash_of_the_native_id(ingested_spark) -> None:
    """ADR-nsi-minimal rule 7 as amended by ADR-universal-building-schema:
    NSI rows get `building_id` = hash(source_ref, fd_id) like every source,
    unique, and pinned so a change to the scheme (re-keying every building)
    fails loudly.
    """
    from ingest_nsi import source_building_id_sql  # type: ignore[import-not-found]

    spark, cat = ingested_spark
    hashed = source_building_id_sql("source_ref", "source_record_id")
    row = spark.sql(
        f"""
        SELECT COUNT(*)                                              AS n,
               COUNT(DISTINCT building_id)                           AS n_distinct,
               SUM(CASE WHEN building_id <=> {hashed} THEN 0 ELSE 1 END) AS n_mismatch,
               SUM(CASE WHEN building_id < 0 THEN 0 ELSE 1 END)      AS n_positive
        FROM {cat}.buildings
        """
    ).collect()[0]
    assert (row["n_mismatch"], row["n_positive"]) == (0, 0)
    assert row["n_distinct"] == row["n"], "building_id is not unique"
    pinned = spark.sql(
        f"SELECT building_id FROM {cat}.buildings WHERE source_record_id = '120262564'"
    ).collect()
    assert [r.building_id for r in pinned] == [PINNED_BUILDING_ID]


def test_geometry_id_is_stable_natural_key_hash(ingested_spark) -> None:
    """`geometry_id` is the xxhash64 of the natural key, unique, and pinned to
    a known value so a change to the hashing scheme (which would re-key every
    geometry) fails loudly.
    """
    from ingest_nsi import geometry_id_expr  # type: ignore[import-not-found]
    from pyspark.sql import functions as F

    spark, cat = ingested_spark
    geoms = spark.table(f"{cat}.geometries")
    row = geoms.select(
        F.count("*").alias("n"),
        F.countDistinct("geometry_id").alias("n_distinct"),
        F.sum((F.col("geometry_id") != geometry_id_expr()).cast("int")).alias(
            "n_mismatch"
        ),
    ).collect()[0]
    assert row["n_mismatch"] == 0, (
        f"{row['n_mismatch']} rows where geometry_id != hash of natural key"
    )
    assert row["n_distinct"] == row["n"], "geometry_id is not unique"

    pinned = (
        geoms.where(f"building_id = {PINNED_BUILDING_ID}")
        .select("source_ref", "role", "lod", "geometry_id")
        .collect()
    )
    assert [tuple(r) for r in pinned] == [("NSI:P", "point", 0, -1252280206995094121)]


def test_geometry_id_collision_guard(ingested_spark) -> None:
    """The ingest refuses rows whose geometry_id matches a different natural
    key, but re-ingesting an identical key is not a collision.
    """
    from ingest_nsi import assert_no_geometry_id_collisions  # type: ignore[import-not-found]

    spark, _ = ingested_spark

    def rows(building_id: int):
        # SQL VALUES keeps this in the JVM (no Python worker processes).
        return spark.sql(
            "SELECT CAST(1 AS BIGINT) AS geometry_id, 'NSI:P' AS source_ref, "
            f"CAST({building_id} AS BIGINT) AS building_id, 'point' AS role, "
            "'computation' AS purpose, CAST(0 AS SMALLINT) AS lod, "
            "CAST(NULL AS STRING) AS alt_group_key"
        )

    existing = rows(10)
    assert_no_geometry_id_collisions(rows(10), existing)
    with pytest.raises(ValueError, match="collision"):
        assert_no_geometry_id_collisions(rows(11), existing)


def test_nsi_only_fields_are_kept_in_the_sidecar(
    nsi_parquet: Path, ingested_spark
) -> None:
    """NSI fields with no canonical column (here the fractional `crerank`)
    are carried verbatim into `source_attributes` and read back typed with
    the declared type, so values match the parquet.
    """
    from pyspark.sql import functions as F

    spark, cat = ingested_spark
    raw = spark.read.parquet(str(nsi_parquet)).select(
        F.col("fd_id").cast("string").alias("source_record_id"),
        F.col("crerank").alias("raw_crerank"),
    )
    row = (
        spark.table(f"{cat}.source_attributes")
        .where("source_ref = 'NSI'")
        .select(
            "source_record_id",
            F.expr("CAST(attributes['crerank'] AS DOUBLE)").alias("crerank"),
        )
        .join(raw, "source_record_id", "right")
        .select(
            F.max(F.abs(F.col("crerank") - F.col("raw_crerank"))).alias("max_abs_diff"),
            F.sum(
                (F.col("crerank").isNull() != F.col("raw_crerank").isNull()).cast("int")
            ).alias("null_mismatch"),
            F.sum((F.col("crerank") != F.floor("crerank")).cast("int")).alias(
                "n_fractional"
            ),
        )
        .collect()[0]
    )
    schema = spark.sql(
        f"SELECT sidecar_schema FROM {cat}.sources WHERE source_ref = 'NSI'"
    ).collect()[0]["sidecar_schema"]
    assert schema["crerank"] == "double" and schema["pop2amu65"] == "bigint"
    assert row["null_mismatch"] == 0
    assert row["max_abs_diff"] == 0.0, row
    assert row["n_fractional"] > 0, "expected fractional crerank values"


def test_canonical_values_follow_the_spec(nsi_parquet: Path, ingested_spark) -> None:
    """Renames, unit conversion, the H -> MH crosswalk, constant defaults, census-block
    derivations, and derived lon / lat (equal to NSI's published x / y)."""
    from pyspark.sql import functions as F

    spark, cat = ingested_spark
    raw = spark.read.parquet(str(nsi_parquet)).select(
        F.col("fd_id").cast("string").alias("source_record_id"),
        "bldgtype", "bldheight", "found_ht", "val_struct", "cbfips", "x", "y",
    )  # fmt: skip
    b = spark.table(f"{cat}.buildings").join(raw, "source_record_id")
    row = b.select(
        F.count("*").alias("n"),
        F.sum(
            (
                ~F.col("first_floor_height").eqNullSafe(F.col("found_ht").cast("float"))
            ).cast("int")
        ).alias("ffh_bad"),
        F.sum(
            (~F.col("building_cost").eqNullSafe(F.col("val_struct"))).cast("int")
        ).alias("cost_bad"),
        F.sum(
            (
                (F.col("bldgtype") == "H") & (F.col("general_building_type") != "MH")
            ).cast("int")
        ).alias("mh_bad"),
        F.sum(
            (
                (F.length("cbfips") == 15)
                & ~(
                    (F.col("state_fips") == F.substring("cbfips", 1, 2))
                    & (F.col("county_fips") == F.substring("cbfips", 1, 5))
                )
            ).cast("int")
        ).alias("fips_bad"),
        F.max(F.abs(F.col("longitude") - F.col("x"))).alias("dx"),
        F.max(F.abs(F.col("latitude") - F.col("y"))).alias("dy"),
        F.max(F.abs(F.col("building_height") - F.col("bldheight") / 0.3048)).alias(
            "height_err"
        ),
        F.sum((F.col("value_basis") != "depreciated").cast("int")).alias("basis_bad"),
        F.sum((F.col("vertical_datum") != "NAVD88").cast("int")).alias("datum_bad"),
    ).collect()[0]
    assert row["n"] > 0
    for key in ("ffh_bad", "cost_bad", "mh_bad", "fips_bad", "basis_bad", "datum_bad"):
        assert row[key] == 0, key
    assert row["dx"] < 1e-9 and row["dy"] < 1e-9, row
    assert row["height_err"] < 1e-3, row  # NSI meters -> feet (`unit: m`)


def test_default_table_layouts(ingested_spark) -> None:
    """`buildings` is partitioned by state (state_fips) and sorted by
    census_block; `geometries` keeps the default unpartitioned, unsorted layout.
    """
    spark, cat = ingested_spark

    def partitioning(table: str) -> list[str]:
        # Transforms are listed as `Part N` rows, identity partitions under
        # `# Partition Information`.
        rows = spark.sql(f"DESCRIBE TABLE {cat}.{table}").collect()
        parts = [r.data_type for r in rows if r.col_name.startswith("Part ")]
        names = [r.col_name for r in rows]
        if "# Partition Information" in names:
            start = names.index("# Partition Information") + 1
            parts += [n for n in names[start:] if n and not n.startswith("#")]
        return parts

    def tblprops(table: str) -> dict[str, str]:
        return {
            r.key: r.value
            for r in spark.sql(f"SHOW TBLPROPERTIES {cat}.{table}").collect()
        }

    assert partitioning("buildings") == ["state_fips"]
    assert tblprops("buildings").get("sort-order") == "census_block ASC NULLS FIRST"
    assert partitioning("geometries") == []
    assert "sort-order" not in tblprops("geometries")


def test_value_totals_by_census_block(ingested_spark) -> None:
    """Smoke query 4: top census-block totals have positive value."""
    spark, cat = ingested_spark
    top = spark.sql(
        f"""
        SELECT census_block,
               SUM(building_cost) AS struct_val,
               SUM(content_cost)  AS cont_val,
               COUNT(*)           AS n
        FROM {cat}.buildings
        WHERE census_block IS NOT NULL
        GROUP BY census_block
        ORDER BY struct_val DESC NULLS LAST
        LIMIT 10
        """
    ).collect()
    assert top, "expected at least one census_block group"
    assert top[0]["census_block"] is not None
    assert top[0]["struct_val"] is not None and top[0]["struct_val"] > 0


def test_selected_geometry_invariant(ingested_spark) -> None:
    """Smoke query 5 (ADR-nsi-minimal rule 2): exactly one
    is_selected_for_export=TRUE per (building_id, purpose='computation').
    """
    spark, cat = ingested_spark
    violators = spark.sql(
        f"""
        SELECT building_id, COUNT(*) AS n
        FROM {cat}.geometries
        WHERE purpose = 'computation' AND is_selected_for_export = TRUE
        GROUP BY building_id
        HAVING COUNT(*) != 1
        """
    ).count()
    assert violators == 0, (
        f"{violators} buildings violate the selected-geometry invariant"
    )


def test_every_building_has_a_computation_point(ingested_spark) -> None:
    """ADR-nsi-minimal rule 1: every buildings row has at least one
    geometries row with role='point', purpose='computation',
    is_selected_for_export=true.
    """
    spark, cat = ingested_spark
    missing = spark.sql(
        f"""
        SELECT b.building_id
        FROM {cat}.buildings b
        LEFT JOIN {cat}.geometries g
          ON g.building_id = b.building_id
         AND g.role        = 'point'
         AND g.purpose     = 'computation'
         AND g.is_selected_for_export = TRUE
        WHERE g.geometry_id IS NULL
        """
    ).count()
    assert missing == 0, f"{missing} buildings lack a selected computation point"


def test_points_in_polygon_spatial_join(ingested_spark) -> None:
    """A Sedona broadcast spatial join of geometries against a polygon (the
    watershed subset in the demo export) returns exactly the points inside it.

    Without the Sedona JARs on the driver classpath this fails with
    IllegalAccessError while serializing the JTS index.
    """
    from ingest_nsi import sedona_geom_sql  # type: ignore[import-not-found]

    spark, cat = ingested_spark
    pts = f"{cat}.geometries"
    # Inner half of the sample's extent, in EPSG:3857.
    spark.sql(
        f"""
        SELECT ST_PolygonFromEnvelope(
                   x0 + (x1 - x0) / 4, y0 + (y1 - y0) / 4,
                   x1 - (x1 - x0) / 4, y1 - (y1 - y0) / 4) AS area
        FROM (SELECT MIN(ST_X(p)) AS x0, MAX(ST_X(p)) AS x1,
                     MIN(ST_Y(p)) AS y0, MAX(ST_Y(p)) AS y1
              FROM (SELECT {sedona_geom_sql()} AS p FROM {pts}))
        """
    ).createOrReplaceTempView("test_area")

    joined = spark.sql(
        f"""
        SELECT /*+ BROADCAST(a) */ g.building_id
        FROM {pts} g JOIN test_area a ON ST_Contains(a.area, {sedona_geom_sql("g.geom")})
        """
    )
    assert (
        "BroadcastIndexJoin" in joined._jdf.queryExecution().executedPlan().toString()
    )
    expected = spark.sql(
        f"""
        SELECT COUNT(*) AS n
        FROM (SELECT {sedona_geom_sql()} AS p FROM {pts}) CROSS JOIN test_area
        WHERE ST_X(p) > ST_XMin(area) AND ST_X(p) < ST_XMax(area)
          AND ST_Y(p) > ST_YMin(area) AND ST_Y(p) < ST_YMax(area)
        """
    ).collect()[0]["n"]
    assert 0 < joined.count() == expected


def test_diagnostic_missing_values(ingested_spark, capsys) -> None:
    """Non-asserting diagnostic: print NSI release completeness."""
    spark, cat = ingested_spark
    row = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN foundation_type IS NULL THEN 1 ELSE 0 END) AS missing_found_type,
            SUM(CASE WHEN building_cost IS NULL THEN 1 ELSE 0 END)   AS missing_val_struct,
            SUM(CASE WHEN building_height IS NULL THEN 1 ELSE 0 END) AS missing_height,
            COUNT(*)                                            AS total
        FROM {cat}.buildings
        """
    ).collect()[0]
    with capsys.disabled():
        print(
            f"\n[diagnostic] missing: foundation_type={row['missing_found_type']}, "
            f"building_cost={row['missing_val_struct']}, "
            f"building_height={row['missing_height']} / total={row['total']}"
        )
