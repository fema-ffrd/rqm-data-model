"""Load any building inventory into the RQM tables through a YAML source
spec (ADR-universal-building-schema, ADR-multi-source).

Usage
-----
    python tools/ingest_source.py \
        --spec test/data/sources/nsi-2022-public.yaml \
        --input test/data/nsi.parquet \
        --warehouse test/warehouse \
        --version nsi-sample-v1 --editor jdoe --reason "NSI 2022 sample"

Session and catalog options (`--master`, `--catalog-type`, `--catalog-prop`,
`--namespace`, `--conf`) and table layouts at creation (`--partition`,
`--write-order`) are described in `--help`.

Every source -- the National Structure Inventory included -- keeps its own
rows in `buildings`, scoped by `source_ref`, side by side with every other
source (no cross-source matching). A load:

1. validates the spec (`sources.load_spec`) before Spark starts;
2. reads the input (parquet / GeoParquet / CSV through Spark, GeoPackage
   through Sedona with a pyogrio fallback, FileGDB through pyogrio, with
   MultiPatch / TIN layers converted to MULTIPOLYGON Z by GDAL's ogr2ogr),
   checks the referenced columns exist and the native ids are unique and
   non-null;
3. applies the field rules (renames, Spark SQL expressions, code
   crosswalks, unit conversions, defaults), casts to the canonical
   `buildings` types, transforms geometries to EPSG:3857, derives a
   computation point (`ST_PointOnSurface` for polygons and 3D surfaces),
   `longitude` / `latitude` (WGS84), and, unless mapped, `state_fips` /
   `county_fips` from `census_block`;
4. registers the spec in `source_specs` (by its canonical hash) and upserts
   the `sources` registry row (both on main, never branched);
5. MERGEs the source's buildings as a full replacement *of that source*:
   rows of other sources are never touched;
6. MERGEs the source's `source_attributes` (the spec's `sidecar:` fields),
   scoped the same way, and `building_lineage` (spec hash and version of
   the last load that changed each building: only the buildings this load
   added or changed are rewritten; ADR-source-sidecar-attributes);
7. MERGEs the source's geometries (a computation point per building, the
   primary footprint or 3D envelope, and every `geometries:` entry), deletes
   the source's stale geometries and any geometry whose building is gone.

A geometry-only spec (`attach_to`) skips steps 5 and 6: its geometries
attach to the buildings of another source, matched by native id.

`building_id` = `ingest_nsi.source_building_id_expr(source_ref,
source_record_id)` (always negative) for every source.
"""

from __future__ import annotations

import argparse
import atexit
import json
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

from ingest_nsi import (
    BUILDING_COMPARE_COLUMNS,
    BUILDINGS_CAST,
    BUILDINGS_COLUMNS,
    GEOM_SRID,
    NAMESPACE,
    _key_value,
    add_session_arguments,
    apply_schema,
    assert_no_building_id_collisions,
    assert_no_geometry_id_collisions,
    build_spark,
    conform_buildings,
    default_editor,
    geometry_id_expr,
    geoparquet_covering_columns,
    layouts_from_args,
    native_geom_sql,
    ref_snapshot_id,
    require_branch,
    settings_from_args,
    source_building_id_expr,
    table_name,
    validate_ref_name,
)
from py4j.protocol import Py4JError
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from sources import (
    CONTAINER_FORMATS,
    DERIVED_FROM_CENSUS_BLOCK,
    SUBCODE_SEPARATOR,
    Z_UNITS,
    GeometryLayerSpec,
    SourceSpec,
    SpecError,
    load_spec,
)

TARGET_CRS = f"EPSG:{GEOM_SRID}"

# Spark geometry type names (Sedona ST_GeometryType) allowed per geometry
# kind (ADR-nsi-minimal rule 3); surface_3d geometries must also have Z.
GEOMETRY_TYPES: dict[str, tuple[str, ...]] = {
    "point": ("ST_Point",),
    "polygon": ("ST_Polygon", "ST_MultiPolygon"),
    "surface_3d": ("ST_Polygon", "ST_MultiPolygon"),
}

# Working columns `prepare_input` / `prepare_layer` add beside the
# buildings columns.
POINT_WKB = "_rqm_point_wkb"  # the computation point
SHAPE_WKB = "_rqm_shape_wkb"  # primary footprint / 3D envelope (else NULL)
GEOM_REF = "_rqm_geom_ref"
GEOM_TYPE = "_rqm_geom_type"
GEOM_NDIMS = "_rqm_geom_ndims"
_SEDONA_GEOM = "_rqm_g"
# Geometry column of a staged GeoPackage / FileGDB layer whose spec entry
# names no column.
STAGED_GEOMETRY = "_rqm_geometry"


def _extra(i: int, what: str) -> str:
    """Working column of the i-th `geometries:` entry read from the input rows."""
    return f"_rqm_g{i}_{what}"


def quote_ident(name: str) -> str:
    """Spark SQL identifier for an input column name (any characters)."""
    return "`" + name.replace("`", "``") + "`"


def sql_str(value: object) -> str:
    """Spark SQL string literal."""
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


# ---------------------------------------------------------------------------
# Reading inputs
# ---------------------------------------------------------------------------

# (container path, layer, kind) -> staged parquet; a load reads its input
# several times, so a layer is staged (and converted by GDAL) only once.
_STAGED: dict[tuple[str, float, str | None, str, str], Path] = {}
_EXTRACTED: dict[tuple[str, float], Path] = {}


def _tempdir(prefix: str) -> Path:
    path = Path(tempfile.mkdtemp(prefix=prefix))
    atexit.register(shutil.rmtree, path, True)
    return path


def container_path(path: str | Path) -> Path:
    """A GeoPackage / FileGDB path, extracting a `.zip` archive once
    (e.g. `x.gdb.zip` holding `x.gdb/`)."""
    path = Path(path)
    if path.suffix.lower() != ".zip":
        return path
    key = (str(path.resolve()), path.stat().st_mtime)
    if key not in _EXTRACTED:
        out = _tempdir("rqm-zip-")
        with zipfile.ZipFile(path) as archive:
            archive.extractall(out)
        found = sorted(out.glob("**/*.gdb")) + sorted(out.glob("**/*.gpkg"))
        if len(found) != 1:
            raise ValueError(
                f"{path}: expected one .gdb or .gpkg in the archive, found "
                f"{[p.relative_to(out).as_posix() for p in found]}"
            )
        _EXTRACTED[key] = found[0]
    return _EXTRACTED[key]


def ogr2ogr() -> str:
    """GDAL's ogr2ogr: the one beside the Python interpreter (conda), else PATH."""
    beside = Path(sys.executable).with_name("ogr2ogr")
    if beside.exists():
        return str(beside)
    found = shutil.which("ogr2ogr")
    if found is None:
        raise RuntimeError(
            "GDAL's ogr2ogr is required to read MultiPatch / TIN layers; "
            "install gdal (conda) or gdal-bin"
        )
    return found


def stage_layer(path: str | Path, layer: str | None, kind: str, column: str) -> Path:
    """Copy one GeoPackage / FileGDB layer to a temporary parquet with its
    geometry as WKB in column `column`.

    3D surfaces (`surface_3d`: MultiPatch, TIN, PolyhedralSurface) are
    converted to MULTIPOLYGON Z by ogr2ogr first, since neither pyogrio nor
    JTS (Sedona) reads those types.
    """
    import pyarrow.parquet as pq
    import pyogrio

    path = container_path(path)
    key = (str(path.resolve()), path.stat().st_mtime, layer, kind, column)
    if key in _STAGED:
        return _STAGED[key]
    out = _tempdir("rqm-layer-")
    source, source_layer = path, layer
    if kind == "surface_3d":
        source, source_layer = out / "layer.gpkg", "layer"
        command = [ogr2ogr(), "-f", "GPKG", str(source), str(path)]
        command += [layer] if layer else []
        command += ["-nlt", "MULTIPOLYGONZ", "-nln", "layer"]
        result = subprocess.run(command, check=False, capture_output=True, text=True)
        if result.returncode != 0:
            raise ValueError(
                f"{path}: ogr2ogr could not convert layer {layer!r} to "
                f"MULTIPOLYGON Z: {result.stderr.strip()}"
            )
    meta, table = pyogrio.read_arrow(str(source), layer=source_layer)
    geometry = meta.get("geometry_name") or "wkb_geometry"
    if geometry in table.column_names and geometry != column:
        if column in table.column_names:
            table = table.drop_columns([column])
        table = table.rename_columns(
            [column if n == geometry else n for n in table.column_names]
        )
    staged = out / "layer.parquet"
    pq.write_table(table, staged)
    _STAGED[key] = staged
    return staged


def read_layer(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    *,
    layer: str | None,
    kind: str,
    column: str | None,
    lonlat: bool = False,
) -> tuple[DataFrame, str, str | None]:
    """Read one layer of the input; returns the frame, how its geometry is
    encoded, and the geometry column.

    Encodings: `wkb` (binary column), `wkt` (text column), `geometry`
    (Sedona geometry from the GeoParquet / GeoPackage readers), or
    `lonlat` (two coordinate columns).
    """
    fmt, path = spec.input.format, str(input_path)
    options = dict(spec.input.options)
    if fmt == "parquet":
        return (
            spark.read.options(**options).parquet(path),
            "lonlat" if lonlat else "wkb",
            column,
        )
    if fmt == "geoparquet":
        df = spark.read.format("geoparquet").options(**options).load(path)
        return df, "geometry", column
    if fmt == "csv":
        options.setdefault("header", "true")
        return (
            spark.read.options(**options).csv(path),
            "lonlat" if lonlat else "wkt",
            column,
        )
    if fmt not in CONTAINER_FORMATS:
        raise ValueError(f"unsupported input format {fmt!r}")
    if fmt == "gpkg" and column is not None and kind != "surface_3d":
        try:
            df = (
                spark.read.format("geopackage")
                .option("tableName", layer)
                .options(**options)
                .load(path)
            )
            if column in df.columns:
                return df, "geometry", column
        # Sedona reader unavailable or layer unsupported.
        except (PySparkException, Py4JError) as err:
            print(
                f"note: Sedona GeoPackage reader failed ({type(err).__name__}); "
                "staging the layer through pyogrio",
                file=sys.stderr,
            )
    column = column or STAGED_GEOMETRY
    staged = stage_layer(path, layer, kind, column)
    return spark.read.parquet(str(staged)), "wkb", column


def read_input(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path
) -> tuple[DataFrame, str]:
    """Read the primary input rows; returns the frame and its geometry encoding."""
    g = spec.input.geometry
    df, encoding, _ = read_layer(
        spark,
        spec,
        input_path,
        layer=spec.input.layer,
        kind=g.kind,
        column=g.column or STAGED_GEOMETRY,
        lonlat=g.column is None and g.lon is not None,
    )
    return df, encoding


def _geometry_sql(encoding: str, column: str | None, lon=None, lat=None) -> str:
    """Sedona geometry of the input row, in the input CRS."""
    if encoding == "lonlat":
        return (
            f"ST_Point(CAST({quote_ident(lon)} AS DOUBLE), "
            f"CAST({quote_ident(lat)} AS DOUBLE))"
        )
    col = quote_ident(column)
    if encoding == "wkb":
        return f"ST_GeomFromWKB({col})"
    if encoding == "wkt":
        return f"ST_GeomFromWKT({col})"
    return col


def _in_target_crs(geom: str, crs: str, z_unit: str = "m") -> str:
    """`geom` (Sedona SQL) transformed to EPSG:3857, with Z scaled to meters."""
    if crs != TARGET_CRS:
        geom = f"ST_Transform({geom}, {sql_str(crs)}, {sql_str(TARGET_CRS)})"
    factor = Z_UNITS[z_unit]
    if factor != 1.0:
        geom = f"ST_Affine({geom}, 1, 0, 0, 0, 1, 0, 0, 0, {factor!r}, 0, 0, 0)"
    return geom


def _with_geometry(df: DataFrame, spec: SourceSpec, encoding: str) -> DataFrame:
    """Add the computation point and the primary footprint / 3D envelope as
    EPSG:3857 WKB, plus the geometry's type and number of dimensions.

    WKB points already in EPSG:3857 (e.g. NSI's `shape`) pass through byte
    for byte, so their geometries compare equal across reloads; everything
    else goes through Sedona (`ST_Transform`, `ST_PointOnSurface`, for 3D
    surfaces of their 2D projection).
    """
    g = spec.input.geometry
    kind, crs = g.kind, spec.input.crs
    if encoding == "wkb" and kind == "point" and crs == TARGET_CRS:
        column = quote_ident(g.column or STAGED_GEOMETRY)
        parsed = f"ST_GeomFromWKB({column})"
        return (
            df.withColumn(POINT_WKB, F.expr(f"CAST({column} AS BINARY)"))
            .withColumn(SHAPE_WKB, F.lit(None).cast("binary"))
            .withColumn(GEOM_TYPE, F.expr(f"ST_GeometryType({parsed})"))
            .withColumn(GEOM_NDIMS, F.expr(f"ST_NDims({parsed})"))
        )
    geom = _geometry_sql(encoding, g.column or STAGED_GEOMETRY, g.lon, g.lat)
    df = df.withColumn(_SEDONA_GEOM, F.expr(_in_target_crs(geom, crs, g.z_unit)))
    df = df.withColumn(GEOM_TYPE, F.expr(f"ST_GeometryType({_SEDONA_GEOM})"))
    df = df.withColumn(GEOM_NDIMS, F.expr(f"ST_NDims({_SEDONA_GEOM})"))
    if kind == "point":
        df = df.withColumn(SHAPE_WKB, F.lit(None).cast("binary"))
        point = _SEDONA_GEOM
    else:
        df = df.withColumn(SHAPE_WKB, F.expr(f"ST_AsBinary({_SEDONA_GEOM})"))
        flat = f"ST_Force2D({_SEDONA_GEOM})" if kind == "surface_3d" else _SEDONA_GEOM
        point = f"ST_PointOnSurface({flat})"
    return df.withColumn(POINT_WKB, F.expr(f"ST_AsBinary({point})")).drop(_SEDONA_GEOM)


def _with_row_geometries(df: DataFrame, spec: SourceSpec, encoding: str) -> DataFrame:
    """Add WKB / type / dims of the `geometries:` entries read from the
    input rows themselves (entries without a `layer`)."""
    for i, entry in enumerate(spec.geometries):
        if entry.layer is not None:
            continue
        geom = _in_target_crs(
            _geometry_sql(encoding, entry.column),
            entry.crs or spec.input.crs,
            entry.z_unit,
        )
        df = (
            df.withColumn(_SEDONA_GEOM, F.expr(geom))
            .withColumn(_extra(i, "wkb"), F.expr(f"ST_AsBinary({_SEDONA_GEOM})"))
            .withColumn(_extra(i, "type"), F.expr(f"ST_GeometryType({_SEDONA_GEOM})"))
            .withColumn(_extra(i, "ndims"), F.expr(f"ST_NDims({_SEDONA_GEOM})"))
            .drop(_SEDONA_GEOM)
        )
    return df


def bad_geometry(kind: str, type_col: str, ndims_col: str) -> Column:
    """TRUE for a geometry whose type does not fit `kind` (rule 3)."""
    allowed = ", ".join(sql_str(t) for t in GEOMETRY_TYPES[kind])
    bad = f"{type_col} IS NOT NULL AND ({type_col} NOT IN ({allowed})"
    if kind == "surface_3d":
        bad += f" OR {ndims_col} < 3"
    return F.expr(bad + ")")


# ---------------------------------------------------------------------------
# Field mapping
# ---------------------------------------------------------------------------


# Integral target types. Text such as "2.0" (common in CSV exports) does not
# cast to them directly under ANSI mode, so text goes through DECIMAL first.
_INTEGRAL_TYPES = {"smallint", "int", "bigint"}
_FRACTIONAL = (T.FloatType, T.DoubleType, T.DecimalType)


def native_id(df: DataFrame, column: str) -> Column:
    """The native id in `column` as a string: integral values without a
    decimal part (`127598931`, not `127598931.0`), text trimmed. Ids and
    attach keys go through the same normalization, so an integer id
    matches the same id stored as text or as a float in another layer."""
    col = F.col(quote_ident(column))
    dtype = df.schema[column].dataType
    if isinstance(dtype, _FRACTIONAL):
        return col.cast("decimal(38,0)").cast("string")
    if isinstance(dtype, T.StringType):
        return F.trim(col)
    return col.cast("string")


def rule_column(
    spec: SourceSpec, target: str, text_columns: frozenset[str] = frozenset()
) -> Column:
    """The value of buildings column `target`, cast to its type (NULL if unmapped).

    `text_columns` are the input's string columns; a rename of one of them
    into an integral column is cast through DECIMAL(38, 6). A rule's `unit`
    converts the value to the canonical unit before the cast.
    """
    dtype = BUILDINGS_CAST[target]
    rule = spec.rules.get(target)
    if rule is None:
        return F.lit(None).cast(dtype).alias(target)
    if rule.expr is not None:
        value = F.expr(rule.expr)
    elif rule.source is not None and rule.mapping is not None:
        code = F.trim(F.col(quote_ident(rule.source)).cast("string"))
        value = F.lit(None)
        for key, mapped in rule.mapping.items():
            value = F.when(code == F.lit(key.strip()), F.lit(mapped)).otherwise(value)
    elif rule.source is not None:
        value = F.col(quote_ident(rule.source))
        if rule.source in text_columns and dtype in _INTEGRAL_TYPES:
            value = F.trim(value).cast("decimal(38,6)")
    else:
        value = F.lit(None)
    if rule.unit is not None and rule.unit_factor != 1.0:
        value = value.cast("double") * F.lit(rule.unit_factor)
    value = value.cast(dtype)
    if rule.default is not None:
        value = F.coalesce(value, F.lit(rule.default).cast(dtype))
    return value.alias(target)


def _derived_column(spec: SourceSpec, target: str, text_columns) -> Column:
    """A mappable column, derived from census_block when the spec leaves it
    unmapped (`sources.DERIVED_FROM_CENSUS_BLOCK`)."""
    digits = DERIVED_FROM_CENSUS_BLOCK.get(target)
    if digits is None or target in spec.rules:
        return rule_column(spec, target, text_columns)
    block = rule_column(spec, "census_block", text_columns)
    return F.when(F.length(block) >= digits, F.substring(block, 1, digits)).alias(
        target
    )


def prepare_input(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path
) -> DataFrame:
    """The input mapped onto `buildings` (every column except `ingested_at`)
    plus the working geometry columns `_rqm_point_wkb`, `_rqm_shape_wkb`
    (polygon and 3D sources), `_rqm_geom_ref` (geometries.source_ref),
    `_rqm_geom_type`, `_rqm_geom_ndims`, and those of the `geometries:`
    entries read from the same rows.

    Raises if the input lacks a column the spec reads by name.
    """
    raw, encoding = read_input(spark, spec, input_path)
    missing = sorted(spec.input_columns - set(raw.columns))
    if missing:
        raise ValueError(
            f"{input_path}: columns {missing} named by spec {spec.source_ref!r} "
            f"are not in the input (it has {sorted(raw.columns)})"
        )
    staged = _with_row_geometries(_with_geometry(raw, spec, encoding), spec, encoding)
    text_columns = frozenset(
        f.name for f in raw.schema.fields if f.dataType.typeName() == "string"
    )
    subcode = spec.input.geometry.subcode
    geom_ref = (
        F.concat(
            F.lit(f"{spec.source_ref}{SUBCODE_SEPARATOR}"),
            F.coalesce(F.col(quote_ident(subcode)).cast("string"), F.lit("unknown")),
        )
        if subcode
        else F.lit(spec.source_ref)
    )
    extras = [
        _extra(i, what)
        for i, entry in enumerate(spec.geometries)
        if entry.layer is None
        for what in ("wkb", "type", "ndims")
    ]
    lonlat = (
        f"ST_Transform(ST_GeomFromWKB({POINT_WKB}), {sql_str(TARGET_CRS)}, 'EPSG:4326')"
    )
    mapped = staged.select(
        F.lit(spec.source_ref).alias("source_ref"),
        native_id(raw, spec.id.column).alias("source_record_id"),
        *[
            _derived_column(spec, c, text_columns)
            for c in BUILDINGS_CAST
            if c not in ("longitude", "latitude")
        ],
        F.expr(f"ST_X({lonlat})").cast("double").alias("longitude"),
        F.expr(f"ST_Y({lonlat})").cast("double").alias("latitude"),
        F.col(POINT_WKB),
        F.col(SHAPE_WKB),
        geom_ref.alias(GEOM_REF),
        F.col(GEOM_TYPE),
        F.col(GEOM_NDIMS),
        *extras,
    ).withColumn(
        "building_id",
        source_building_id_expr(F.col("source_ref"), F.col("source_record_id")),
    )
    return mapped.select(
        *[c for c in BUILDINGS_COLUMNS if c != "ingested_at"],
        POINT_WKB,
        SHAPE_WKB,
        GEOM_REF,
        GEOM_TYPE,
        GEOM_NDIMS,
        *extras,
    )


def validate_input(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path
) -> dict:
    """Load-time checks of the primary rows; raises ValueError listing every
    failed check.

    Checks: native ids are non-null and unique; every row has a geometry of
    the spec's kind (ADR-nsi-minimal rules 1 and 3; 3D surfaces need Z);
    geometries of `geometries:` entries read from the same rows have their
    kind (they may be NULL); `occupancy_type` is non-null (rule 5). Every
    mapped value is computed, so a value that does not cast to its column
    type fails here rather than mid-load. Returns `n_input` and
    `n_null_census_block` (rows with a NULL or blank census_block, which
    land in the NULL `state_fips` partition of `buildings` unless the spec
    maps `state_fips`).
    """
    prepared = prepare_input(spark, spec, input_path)
    kind = spec.input.geometry.kind
    aggs = [
        F.count("*").alias("n"),
        F.sum(F.col("source_record_id").isNull().cast("int")).alias("null_ids"),
        F.countDistinct("source_record_id").alias("distinct_ids"),
        F.sum(F.col(POINT_WKB).isNull().cast("int")).alias("null_geom"),
        F.sum(bad_geometry(kind, GEOM_TYPE, GEOM_NDIMS).cast("int")).alias("bad_geom"),
        F.sum(F.col("occupancy_type").isNull().cast("int")).alias("null_occupancy"),
        F.sum(
            (F.col("census_block").isNull() | (F.trim("census_block") == "")).cast(
                "int"
            )
        ).alias("null_block"),
        # Forces every mapped column (and its cast) to be evaluated.
        F.max(F.xxhash64(*BUILDINGS_CAST)).alias("_all_columns"),
    ]
    for i, entry in enumerate(spec.geometries):
        if entry.layer is None:
            bad = bad_geometry(entry.kind, _extra(i, "type"), _extra(i, "ndims"))
            aggs.append(F.sum(bad.cast("int")).alias(f"bad_g{i}"))
    row = prepared.agg(*aggs).collect()[0]
    n = row["n"]
    problems = []
    if not n:
        problems.append("the input has no rows")
    if row["null_ids"]:
        problems.append(f"{row['null_ids']} rows have a NULL id ({spec.id.column})")
    n_dupes = n - (row["null_ids"] or 0) - row["distinct_ids"]
    if n_dupes:
        dupes = (
            prepared.groupBy("source_record_id")
            .count()
            .where("count > 1")
            .limit(5)
            .collect()
        )
        problems.append(
            f"{n_dupes} duplicate ids in {spec.id.column}, e.g. "
            f"{[r['source_record_id'] for r in dupes]}"
        )
    if row["null_geom"]:
        problems.append(f"{row['null_geom']} rows have no geometry (rule 1)")
    if row["bad_geom"]:
        problems.append(
            f"{row['bad_geom']} geometries are not {_kind_text(kind)} "
            f"(rule 3; input.geometry.kind={kind})"
        )
    for i, entry in enumerate(spec.geometries):
        if entry.layer is None and row[f"bad_g{i}"]:
            problems.append(
                f"{row[f'bad_g{i}']} geometries of geometries[{i}] "
                f"({entry.column}) are not {_kind_text(entry.kind)} (rule 3)"
            )
    if row["null_occupancy"]:
        problems.append(
            f"{row['null_occupancy']} rows map to a NULL occupancy_type (rule 5): "
            "add the codes to the crosswalk or give a default"
        )
    if problems:
        raise ValueError(
            f"{input_path} does not load as {spec.source_ref!r}:\n"
            + "\n".join(f"  - {p}" for p in problems)
        )
    return {"n_input": n, "n_null_census_block": row["null_block"] or 0}


def _kind_text(kind: str) -> str:
    text = " or ".join(GEOMETRY_TYPES[kind])
    return f"{text} with Z" if kind == "surface_3d" else text


def prepare_layer(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    index: int,
) -> DataFrame:
    """The rows of `geometries:` entry `index` that names a `layer` (or of a
    geometry-only spec): `building_id` (hash of the buildings' source and
    the normalized `key`), `source_record_id` (the key), and the geometry
    as EPSG:3857 WKB with its type and number of dimensions."""
    entry = spec.geometries[index]
    raw, encoding, column = read_layer(
        spark,
        spec,
        input_path,
        layer=entry.layer,
        kind=entry.kind,
        column=entry.column,
    )
    missing = sorted({entry.key, column} - set(raw.columns))
    if missing:
        raise ValueError(
            f"{input_path}: columns {missing} named by geometries[{index}] of spec "
            f"{spec.source_ref!r} are not in layer {entry.layer!r} "
            f"(it has {sorted(raw.columns)})"
        )
    geom = _in_target_crs(
        _geometry_sql(encoding, column), entry.crs or spec.input.crs, entry.z_unit
    )
    owner = spec.attach_to or spec.source_ref
    return raw.select(
        native_id(raw, entry.key).alias("source_record_id"),
        F.expr(geom).alias(_SEDONA_GEOM),
    ).select(
        source_building_id_expr(F.lit(owner), F.col("source_record_id")).alias(
            "building_id"
        ),
        "source_record_id",
        F.expr(f"ST_AsBinary({_SEDONA_GEOM})").alias("wkb"),
        F.expr(f"ST_GeometryType({_SEDONA_GEOM})").alias("geom_type"),
        F.expr(f"ST_NDims({_SEDONA_GEOM})").alias("geom_ndims"),
    )


def validate_layer(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    index: int,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
) -> dict:
    """Load-time checks of a `geometries:` entry that names a layer (or of a
    geometry-only spec); raises ValueError listing every failed check.

    Keys are non-null and unique; every row has a geometry of the entry's
    kind (rule 3); every key matches a building of the owning source (the
    spec's own, or `attach_to`) on `branch` -- unless the entry says
    `on_unmatched: skip`, which only reports them. Returns `n_rows` and
    `n_unmatched`.
    """
    entry = spec.geometries[index]
    rows = prepare_layer(spark, spec, input_path, index)
    present = spark.table(table_name(catalog, "buildings", namespace, branch)).select(
        "building_id", F.lit(True).alias("_present")
    )
    row = (
        rows.join(present, "building_id", "left")
        .agg(
            F.count("*").alias("n"),
            F.sum(F.col("source_record_id").isNull().cast("int")).alias("null_keys"),
            F.countDistinct("source_record_id").alias("distinct_keys"),
            F.sum(F.col("wkb").isNull().cast("int")).alias("null_geom"),
            F.sum(
                bad_geometry(entry.kind, "geom_type", "geom_ndims").cast("int")
            ).alias("bad_geom"),
            F.sum(
                (
                    F.col("_present").isNull() & F.col("source_record_id").isNotNull()
                ).cast("int")
            ).alias("unmatched"),
        )
        .collect()[0]
    )
    where = f"geometries[{index}] (layer {entry.layer!r})"
    owner = spec.attach_to or spec.source_ref
    n, problems = row["n"], []
    if not n:
        problems.append(f"{where} has no rows")
    if row["null_keys"]:
        problems.append(f"{where}: {row['null_keys']} rows have a NULL {entry.key}")
    n_dupes = n - (row["null_keys"] or 0) - row["distinct_keys"]
    if n_dupes:
        problems.append(
            f"{where}: {n_dupes} duplicate keys in {entry.key} (one {entry.label} "
            "geometry per building)"
        )
    if row["null_geom"]:
        problems.append(f"{where}: {row['null_geom']} rows have no geometry")
    if row["bad_geom"]:
        problems.append(
            f"{where}: {row['bad_geom']} geometries are not {_kind_text(entry.kind)} "
            "(rule 3)"
        )
    unmatched = row["unmatched"] or 0
    if unmatched and entry.on_unmatched == "error":
        problems.append(
            f"{where}: {unmatched} keys in {entry.key} match no {owner} building "
            "on the branch (set on_unmatched: skip to load the others)"
        )
    if problems:
        raise ValueError(
            f"{input_path} does not load as {spec.source_ref!r}:\n"
            + "\n".join(f"  - {p}" for p in problems)
        )
    return {"n_rows": n, "n_unmatched": unmatched}


def crosswalk_gaps(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path, limit: int = 10
) -> dict[str, dict[str, int]]:
    """Input codes that a `map` rule does not cover, with their row counts.

    Such rows get the rule's `default` (or NULL); the most frequent `limit`
    codes are reported per target column.
    """
    if spec.is_geometry_only:
        return {}
    raw, _ = read_input(spark, spec, input_path)
    gaps: dict[str, dict[str, int]] = {}
    for rule in spec.fields:
        if rule.mapping is None:
            continue
        code = F.trim(F.col(quote_ident(rule.source)).cast("string"))
        keys = [k.strip() for k in rule.mapping]
        rows = (
            raw.select(code.alias("code"))
            .where(F.col("code").isNotNull() & ~F.col("code").isin(keys))
            .groupBy("code")
            .count()
            .orderBy(F.col("count").desc(), "code")
            .limit(limit)
            .collect()
        )
        if rows:
            gaps[rule.target] = {r["code"]: r["count"] for r in rows}
    return gaps


def unreferenced_columns(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path
) -> list[str]:
    """Columns of the primary input that the spec does not read (by name or
    inside an `expr`): fields a new release of the source added, which the
    spec would silently drop. GeoParquet covering columns are not reported.
    """
    if spec.is_geometry_only:
        return []
    raw, _ = read_input(spark, spec, input_path)
    exprs = " ".join(r.expr for r in spec.fields if r.expr)
    words = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", exprs))
    known = spec.input_columns | words | {STAGED_GEOMETRY}
    if spec.input.format in ("parquet", "geoparquet"):
        import pyarrow.parquet as pq

        try:
            schema = pq.ParquetFile(str(input_path)).schema_arrow
            known |= geoparquet_covering_columns(schema)
        except (OSError, ValueError):  # a parquet directory
            pass
    return sorted(c for c in raw.columns if c not in known)


# ---------------------------------------------------------------------------
# Source registry
# ---------------------------------------------------------------------------


def register_source(
    spark: SparkSession, spec: SourceSpec, catalog: str, namespace: str = NAMESPACE
) -> None:
    """Upsert the `sources` row of `spec` (always on main; never deleted),
    including its `spec_sha256` and `sidecar_schema`."""
    target = table_name(catalog, "sources", namespace)
    schema = spec.sidecar_schema
    row = spark.sql(
        "SELECT :source_ref AS source_ref, :source_name AS source_name, "
        ":source_kind AS source_kind, CAST(:description AS STRING) AS description, "
        "CAST(:spec_sha256 AS STRING) AS spec_sha256, current_timestamp() AS updated_at, "
        "CAST(IF(:has_sidecar, from_json(:sidecar_schema, 'map<string,string>'), NULL) "
        "AS MAP<STRING, STRING>) AS sidecar_schema",
        args={
            "source_ref": spec.source_ref,
            "source_name": spec.source_name,
            "source_kind": spec.source_kind,
            "description": spec.description,
            "spec_sha256": spec.sha256,
            "has_sidecar": schema is not None,
            "sidecar_schema": json.dumps(schema or {}),
        },
    )
    row.createOrReplaceTempView("_rqm_source_row")
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t USING _rqm_source_row s
            ON t.source_ref = s.source_ref
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView("_rqm_source_row")


def register_spec(
    spark: SparkSession, spec: SourceSpec, catalog: str, namespace: str = NAMESPACE
) -> bool:
    """Add `spec` to the `source_specs` registry unless its hash is there.

    Append-only and on main only: a registered `spec_sha256` is never
    updated, so the first `spec_uri` sticks. Returns True if a row was added.
    """
    target = table_name(catalog, "source_specs", namespace)
    exists = (
        spark.table(target).where(F.col("spec_sha256") == spec.sha256).limit(1).count()
    )
    if exists:
        return False
    row = spark.sql(
        "SELECT :spec_sha256 AS spec_sha256, :source_ref AS source_ref, "
        "CAST(:spec_uri AS STRING) AS spec_uri, :spec_document AS spec_document, "
        "current_timestamp() AS registered_at",
        args={
            "spec_sha256": spec.sha256,
            "source_ref": spec.source_ref,
            "spec_uri": spec.spec_uri,
            "spec_document": spec.document,
        },
    )
    row.createOrReplaceTempView("_rqm_spec_row")
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t USING _rqm_spec_row s
            ON t.spec_sha256 = s.spec_sha256
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView("_rqm_spec_row")
    return True


def get_spec(
    spark: SparkSession, catalog: str, sha256: str, namespace: str = NAMESPACE
) -> Row:
    """The `source_specs` row of `sha256`; raises KeyError if unregistered."""
    rows = (
        spark.table(table_name(catalog, "source_specs", namespace))
        .where(F.col("spec_sha256") == sha256)
        .collect()
    )
    if not rows:
        raise KeyError(f"unknown spec {sha256!r}")
    return rows[0]


def list_sources(
    spark: SparkSession, catalog: str, namespace: str = NAMESPACE
) -> DataFrame:
    """The `sources` registry, ordered by source_ref."""
    return spark.table(table_name(catalog, "sources", namespace)).orderBy("source_ref")


def get_source(
    spark: SparkSession, catalog: str, source_ref: str, namespace: str = NAMESPACE
) -> Row:
    """The `sources` row of `source_ref`; raises KeyError if unregistered."""
    rows = (
        list_sources(spark, catalog, namespace)
        .where(F.col("source_ref") == source_ref)
        .collect()
    )
    if not rows:
        raise KeyError(f"unknown source {source_ref!r}")
    return rows[0]


# ---------------------------------------------------------------------------
# Scoped MERGEs
# ---------------------------------------------------------------------------


def source_scope_sql(spec_or_ref: SourceSpec | str, alias: str | None = None) -> str:
    """SQL predicate: a `buildings` row belongs to the source."""
    ref = spec_or_ref if isinstance(spec_or_ref, str) else spec_or_ref.source_ref
    p = f"{alias}." if alias else ""
    return f"{p}source_ref = {sql_str(ref)}"


def geometry_scope_sql(spec_or_ref: SourceSpec | str, alias: str = "g") -> str:
    """SQL predicate: a `geometries` row was written by the source
    (`source_ref` = `<ref>` or `<ref>:<subcode>`)."""
    ref = spec_or_ref if isinstance(spec_or_ref, str) else spec_or_ref.source_ref
    return (
        f"({alias}.source_ref = {sql_str(ref)} "
        f"OR startswith({alias}.source_ref, {sql_str(ref + SUBCODE_SEPARATOR)}))"
    )


def merge_buildings(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
    validate: bool = True,
) -> int:
    """MERGE the source's buildings into `branch` as a full replacement of
    that source.

    Rows match on `building_id`; new ones are inserted, changed ones updated
    with a fresh `ingested_at`, unchanged ones left alone, and buildings of
    this source missing from the input are deleted. Rows of other sources
    are never touched. Returns the source's row count at the branch head.
    """
    if validate:
        validate_input(spark, spec, input_path)
    target = table_name(catalog, "buildings", namespace, branch)
    rows = (
        prepare_input(spark, spec, input_path)
        .withColumn("ingested_at", F.current_timestamp())
        .select(*BUILDINGS_COLUMNS)
    )
    assert_no_building_id_collisions(rows, conform_buildings(spark.table(target)))

    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in BUILDING_COMPARE_COLUMNS)
    rows.createOrReplaceTempView("_rqm_load_buildings")
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING _rqm_load_buildings s
            ON t.building_id = s.building_id
            WHEN MATCHED AND ({changed}) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE AND {source_scope_sql(spec, "t")} THEN DELETE
            """
        )
    finally:
        spark.catalog.dropTempView("_rqm_load_buildings")
    return spark.table(target).where(source_scope_sql(spec)).count()


def _geometry_rows(
    rows: DataFrame,
    *,
    wkb: str,
    source_ref: Column,
    role: str,
    purpose: str,
    lod: int,
    selected: bool,
) -> DataFrame:
    """`geometries` rows (without `geometry_id`) from WKB column `wkb`."""
    return rows.where(F.col(wkb).isNotNull()).select(
        F.col("building_id"),
        F.lit(role).alias("role"),
        F.lit(purpose).alias("purpose"),
        F.lit(lod).cast("smallint").alias("lod"),
        F.lit(selected).alias("is_selected_for_export"),
        F.lit(None).cast("string").alias("alt_group_key"),
        source_ref.alias("source_ref"),
        F.lit(TARGET_CRS).alias("crs"),
        F.expr(native_geom_sql(wkb)).alias("geom"),
        F.current_timestamp().alias("ingested_at"),
    )


def build_geometries_df(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
) -> DataFrame:
    """Every geometry row a load of `spec` writes, for buildings present on
    `branch`: the selected computation point and the primary footprint / 3D
    envelope of each building, each `geometries:` entry read from the same
    rows, and each entry read from another layer (or, for a geometry-only
    spec, attached to another source's buildings) whose key matches a
    building. `geometry_id` is the stable natural-key hash."""
    present = spark.table(table_name(catalog, "buildings", namespace, branch)).select(
        "building_id"
    )
    own_ref = F.lit(spec.source_ref)
    frames: list[DataFrame] = []
    if not spec.is_geometry_only:
        rows = prepare_input(spark, spec, input_path).join(
            present, "building_id", "left_semi"
        )
        g = spec.input.geometry
        frames.append(
            _geometry_rows(
                rows,
                wkb=POINT_WKB,
                source_ref=F.col(GEOM_REF),
                role="point",
                purpose="computation",
                lod=0,
                selected=True,
            )
        )
        if g.kind != "point":
            frames.append(
                _geometry_rows(
                    rows,
                    wkb=SHAPE_WKB,
                    source_ref=F.col(GEOM_REF),
                    role=g.role,
                    purpose="display",
                    lod=g.lod,
                    selected=False,
                )
            )
        for i, entry in enumerate(spec.geometries):
            if entry.layer is None:
                frames.append(_entry_rows(rows, entry, _extra(i, "wkb"), own_ref))
    for i, entry in enumerate(spec.geometries):
        if entry.layer is not None or spec.is_geometry_only:
            rows = prepare_layer(spark, spec, input_path, i).join(
                present, "building_id", "left_semi"
            )
            frames.append(_entry_rows(rows, entry, "wkb", own_ref))
    geoms = frames[0]
    for frame in frames[1:]:
        geoms = geoms.unionByName(frame)
    return geoms.select(geometry_id_expr().alias("geometry_id"), *geoms.columns)


def _entry_rows(
    rows: DataFrame, entry: GeometryLayerSpec, wkb: str, source_ref: Column
) -> DataFrame:
    return _geometry_rows(
        rows,
        wkb=wkb,
        source_ref=source_ref,
        role=entry.role,
        purpose=entry.purpose,
        lod=entry.lod,
        selected=False,
    )


def merge_geometries(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
) -> int:
    """MERGE the source's geometries into `branch`; run after `merge_buildings`
    (and for `geometries:` entries with a `layer`, after `validate_layer`).

    Writes the rows of `build_geometries_df`. Existing rows are updated only
    when the geometry or CRS changed; `is_selected_for_export` is never
    overwritten. Afterwards, geometries the source wrote that are not in
    this load are deleted (its scope, `geometry_scope_sql`: for a
    geometry-only spec, its geometries on the other source's buildings), as
    are geometries of any source whose building is gone. Returns the count
    of the source's geometries at the branch head.
    """
    target = table_name(catalog, "geometries", namespace, branch)
    buildings_table = table_name(catalog, "buildings", namespace, branch)
    geoms = build_geometries_df(spark, spec, input_path, catalog, namespace, branch)
    assert_no_geometry_id_collisions(geoms, spark.table(target))
    geoms.createOrReplaceTempView("_rqm_load_geometries")
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING _rqm_load_geometries s
            ON t.geometry_id = s.geometry_id
            WHEN MATCHED AND (
                NOT (spark_st_asbinary(t.geom) <=> spark_st_asbinary(s.geom))
                OR NOT (t.crs <=> s.crs)
            ) THEN UPDATE SET geom = s.geom, crs = s.crs, ingested_at = s.ingested_at
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        # This source's geometries that the load no longer produces, and
        # geometries (any source) of removed buildings.
        stale = f"""
            SELECT g.geometry_id FROM {target} g
            LEFT ANTI JOIN _rqm_load_geometries l ON g.geometry_id = l.geometry_id
            WHERE {geometry_scope_sql(spec, "g")}
            UNION
            SELECT g.geometry_id FROM {target} g
            LEFT ANTI JOIN {buildings_table} b ON g.building_id = b.building_id
        """
        if spark.sql(stale).limit(1).count():
            spark.sql(
                f"""
                MERGE INTO {target} t USING ({stale}) s
                ON t.geometry_id = s.geometry_id
                WHEN MATCHED THEN DELETE
                """
            )
    finally:
        spark.catalog.dropTempView("_rqm_load_geometries")
    return spark.sql(
        f"SELECT COUNT(*) AS n FROM {target} g WHERE {geometry_scope_sql(spec, 'g')}"
    ).collect()[0]["n"]


def build_sidecar_df(
    spark: SparkSession, spec: SourceSpec, input_path: str | Path
) -> DataFrame:
    """The staged `source_attributes` rows of a load: one per input row with
    at least one non-NULL sidecar value (empty without a `sidecar:` block).

    `attributes` maps each sidecar key to `CAST(value AS STRING)`; keys whose
    value is NULL are left out.
    """
    if not spec.sidecar:
        return spark.sql(
            "SELECT CAST(NULL AS BIGINT) AS building_id, CAST(NULL AS STRING) AS source_ref, "
            "CAST(NULL AS STRING) AS source_record_id, "
            "CAST(NULL AS MAP<STRING, STRING>) AS attributes, "
            "CAST(NULL AS TIMESTAMP) AS ingested_at"
        ).limit(0)
    raw, _ = read_input(spark, spec, input_path)
    entries = F.array(
        *[
            F.struct(
                F.lit(rule.key).alias("key"),
                F.col(quote_ident(rule.source)).cast("string").alias("value"),
            )
            for rule in sorted(spec.sidecar, key=lambda r: r.key)
        ]
    )
    attributes = F.map_from_entries(F.filter(entries, lambda e: e["value"].isNotNull()))
    rows = raw.select(
        F.lit(spec.source_ref).alias("source_ref"),
        native_id(raw, spec.id.column).alias("source_record_id"),
        attributes.alias("attributes"),
    ).withColumn(
        "building_id",
        source_building_id_expr(F.col("source_ref"), F.col("source_record_id")),
    )
    return rows.where(F.size("attributes") > 0).select(
        "building_id",
        "source_ref",
        "source_record_id",
        "attributes",
        F.current_timestamp().alias("ingested_at"),
    )


def _scope_has_rows(spark: SparkSession, table: str, source_ref: str) -> bool:
    return bool(
        spark.table(table).where(F.col("source_ref") == source_ref).limit(1).count()
    )


# Map columns are not comparable in Spark SQL; compare their sorted entries.
_MAP_JSON = "to_json(array_sort(map_entries({})))"


def merge_source_attributes(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
) -> int:
    """MERGE the source's sidecar rows into `source_attributes` on `branch`;
    run after `merge_buildings`.

    Scoped like buildings: rows of this source are inserted, updated when
    their attributes or record id changed, and deleted when the building is
    gone or has no sidecar value left; other sources are never touched. A
    spec without a `sidecar:` block only deletes the source's rows. Returns
    the source's row count at the branch head.
    """
    target = table_name(catalog, "source_attributes", namespace, branch)
    ref = spec.source_ref
    if not spec.sidecar:
        if _scope_has_rows(spark, target, ref):
            spark.sql(f"DELETE FROM {target} WHERE source_ref = {sql_str(ref)}")
        return 0
    present = spark.table(table_name(catalog, "buildings", namespace, branch)).select(
        "building_id"
    )
    rows = build_sidecar_df(spark, spec, input_path).join(
        present, "building_id", "left_semi"
    )
    rows.createOrReplaceTempView("_rqm_load_sidecar")
    changed = (
        f"NOT ({_MAP_JSON.format('t.attributes')} <=> "
        f"{_MAP_JSON.format('s.attributes')}) "
        "OR NOT (t.source_record_id <=> s.source_record_id) "
        "OR NOT (t.source_ref <=> s.source_ref)"
    )
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING _rqm_load_sidecar s
            ON t.building_id = s.building_id
            WHEN MATCHED AND ({changed}) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE AND t.source_ref = {sql_str(ref)} THEN DELETE
            """
        )
    finally:
        spark.catalog.dropTempView("_rqm_load_sidecar")
    return spark.table(target).where(F.col("source_ref") == ref).count()


def buildings_snapshot(
    spark: SparkSession,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
) -> int | None:
    """Snapshot id at the head of `branch` of `buildings` (None if it has none).

    Taken before `merge_buildings`, it tells `merge_building_lineage` which
    buildings the load changed.
    """
    return ref_snapshot_id(
        spark, table_name(catalog, "buildings", namespace), branch or "main"
    )


def changed_buildings(
    spark: SparkSession,
    spec: SourceSpec,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
    *,
    since: int | None,
) -> DataFrame:
    """The source's buildings at the head of `branch` that were added, or
    whose compared columns (`BUILDING_COMPARE_COLUMNS`) differ, relative to
    buildings snapshot `since` (None: the table was empty, so all of them).
    """
    head = conform_buildings(
        spark.table(table_name(catalog, "buildings", namespace, branch))
    ).where(source_scope_sql(spec))
    if since is None:
        return head
    before = conform_buildings(
        spark.sql(
            f"SELECT * FROM {table_name(catalog, 'buildings', namespace)} "
            f"VERSION AS OF {int(since)}"
        )
    ).where(source_scope_sql(spec))
    same = F.col("h.building_id") == F.col("b.building_id")
    for column in BUILDING_COMPARE_COLUMNS:
        same &= F.col(f"h.{column}").eqNullSafe(F.col(f"b.{column}"))
    return head.alias("h").join(before.alias("b"), same, "left_anti")


def build_lineage_df(
    spark: SparkSession,
    spec: SourceSpec,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
    version: str | None = None,
    *,
    since: int | None,
) -> DataFrame:
    """The staged `building_lineage` rows of a load (run after
    `merge_buildings`): one per building of the source that the load changed
    (`changed_buildings` relative to snapshot `since`) or that has no lineage
    row yet, naming `spec` and the version the load will be committed as
    (NULL if unknown).
    """
    lineage = spark.table(
        table_name(catalog, "building_lineage", namespace, branch)
    ).select("building_id")
    head = conform_buildings(
        spark.table(table_name(catalog, "buildings", namespace, branch))
    ).where(source_scope_sql(spec))
    changed = changed_buildings(
        spark, spec, catalog, namespace, branch, since=since
    ).select("building_id")
    unrecorded = head.join(lineage, "building_id", "left_anti").select("building_id")
    staged = head.join(changed.union(unrecorded).distinct(), "building_id")
    return staged.select(
        "building_id",
        "source_ref",
        "source_record_id",
        F.lit(version).cast("string").alias("source_version_name"),
        F.lit(spec.sha256).alias("spec_sha256"),
        F.current_timestamp().alias("ingested_at"),
    )


def merge_building_lineage(
    spark: SparkSession,
    spec: SourceSpec,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
    version: str | None = None,
    *,
    since: int | None,
) -> int:
    """MERGE the source's lineage rows into `building_lineage` on `branch`.

    Lineage points at the last load that changed a building: only buildings
    this load added or changed (relative to buildings snapshot `since`,
    taken with `buildings_snapshot` before `merge_buildings`), and buildings
    without a lineage row, get a row naming `spec` and `version`. Unchanged
    buildings keep their row, so a reload rewrites only what it changed, and
    a new spec reaches only the buildings whose values it changed. Rows of
    the source's buildings that are gone are deleted; other sources are
    never touched. Without a `version`, the rows are stamped by the next
    `commit_version` on the branch. Returns the source's row count at the
    branch head.
    """
    if version is not None:
        validate_ref_name(version, "version")
    target = table_name(catalog, "building_lineage", namespace, branch)
    buildings = table_name(catalog, "buildings", namespace, branch)
    ref = spec.source_ref
    build_lineage_df(
        spark, spec, catalog, namespace, branch, version, since=since
    ).createOrReplaceTempView("_rqm_load_lineage")
    changed = " OR ".join(
        f"NOT (t.{c} <=> s.{c})"
        for c in (
            "source_ref",
            "source_record_id",
            "source_version_name",
            "spec_sha256",
        )
    )
    gone = (
        f"SELECT l.building_id FROM {target} l "
        f"LEFT ANTI JOIN {buildings} b ON l.building_id = b.building_id "
        f"WHERE l.source_ref = {sql_str(ref)}"
    )
    try:
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING _rqm_load_lineage s
            ON t.building_id = s.building_id
            WHEN MATCHED AND ({changed}) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        if spark.sql(gone).limit(1).count():
            spark.sql(
                f"MERGE INTO {target} t USING ({gone}) g "
                "ON t.building_id = g.building_id WHEN MATCHED THEN DELETE"
            )
    finally:
        spark.catalog.dropTempView("_rqm_load_lineage")
    return spark.table(target).where(F.col("source_ref") == ref).count()


def load_source(
    spark: SparkSession,
    spec: SourceSpec,
    input_path: str | Path,
    catalog: str,
    namespace: str = NAMESPACE,
    branch: str | None = None,
    version: str | None = None,
) -> dict:
    """Load one release of a source into `branch` (default main).

    Validates the input, registers the spec (`source_specs`) and the source
    (`sources`), then MERGEs its buildings, sidecar attributes, lineage, and
    geometries as a full replacement of that source only. A geometry-only
    spec (`attach_to`) MERGEs only its geometries onto the other source's
    buildings. `version` is the version the load will be committed as,
    recorded in `building_lineage` for the buildings the load changed (else
    the next `commit_version` fills it in). Returns `source_ref`, `n_input`,
    `n_buildings`, `n_source_attributes`, `n_lineage`, and `n_geometries`
    (the source's rows at the branch head), `n_null_census_block`,
    `n_unmatched` (layer keys skipped with `on_unmatched: skip`),
    `unmapped_codes` (`crosswalk_gaps`), and `unreferenced_columns`.
    """
    require_branch(spark, catalog, branch, namespace)
    stats = {"n_input": 0, "n_null_census_block": 0}
    n_unmatched = 0
    if not spec.is_geometry_only:
        stats = validate_input(spark, spec, input_path)
    else:
        # Attached geometries match buildings already on the branch, so
        # they are validated before anything (even the registry) is written.
        get_source(spark, catalog, spec.attach_to, namespace)
        for i in range(len(spec.geometries)):
            layer = validate_layer(
                spark, spec, input_path, i, catalog, namespace, branch
            )
            n_unmatched += layer["n_unmatched"]
            stats["n_input"] += layer["n_rows"]
    register_spec(spark, spec, catalog, namespace)
    register_source(spark, spec, catalog, namespace)
    n_buildings = n_sidecar = n_lineage = 0
    if not spec.is_geometry_only:
        before = buildings_snapshot(spark, catalog, namespace, branch)
        n_buildings = merge_buildings(
            spark, spec, input_path, catalog, namespace, branch, validate=False
        )
        n_sidecar = merge_source_attributes(
            spark, spec, input_path, catalog, namespace, branch
        )
        n_lineage = merge_building_lineage(
            spark, spec, catalog, namespace, branch, version, since=before
        )
    # Layers of the source's own buildings are matched after they are merged.
    for i, entry in enumerate(spec.geometries):
        if entry.layer is not None and not spec.is_geometry_only:
            layer = validate_layer(
                spark, spec, input_path, i, catalog, namespace, branch
            )
            n_unmatched += layer["n_unmatched"]
    n_geometries = merge_geometries(spark, spec, input_path, catalog, namespace, branch)
    return {
        "source_ref": spec.source_ref,
        **stats,
        "n_buildings": n_buildings,
        "n_source_attributes": n_sidecar,
        "n_lineage": n_lineage,
        "n_geometries": n_geometries,
        "n_unmatched": n_unmatched,
        "unmapped_codes": crosswalk_gaps(spark, spec, input_path),
        "unreferenced_columns": unreferenced_columns(spark, spec, input_path),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--spec", type=Path, required=True, help="Source spec (YAML).")
    ap.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Input file, parquet directory, GeoPackage, or FileGDB (.gdb or .gdb.zip).",
    )
    add_session_arguments(ap)
    ap.add_argument(
        "--partition",
        type=_key_value,
        action="append",
        default=[],
        metavar="TABLE=SPEC",
        help="Override a table's partition spec at creation, e.g. "
        "'geometries=bucket(16, building_id)' or 'buildings=none'; repeatable.",
    )
    ap.add_argument(
        "--write-order",
        type=_key_value,
        action="append",
        default=[],
        metavar="TABLE=COLUMNS",
        help="Override a table's write sort order at creation, e.g. "
        "'buildings=census_block, longitude'; repeatable.",
    )
    versioning = ap.add_argument_group(
        "versioning", "Record the load as a named inventory version (Iceberg tag)."
    )
    versioning.add_argument("--version", help="Version name to commit after the load.")
    versioning.add_argument(
        "--branch", default="main", help="Branch to load into (default: main)."
    )
    versioning.add_argument("--editor", default=None, help="Default: $USER.")
    versioning.add_argument("--reason", default=None)
    versioning.add_argument(
        "--parent",
        default=None,
        help="Parent version (default: the nearest version in the branch history).",
    )
    versioning.add_argument(
        "--kind",
        default="release",
        choices=["release", "edit"],
        help="Default: release.",
    )
    args = ap.parse_args(argv)

    try:
        spec = load_spec(args.spec)
    except SpecError as err:
        print(f"error: {err}", file=sys.stderr)
        return 2
    if not args.input.exists():
        print(f"error: input not found: {args.input}", file=sys.stderr)
        return 2
    if args.version:
        validate_ref_name(args.version, "version")
    if args.branch != "main":
        validate_ref_name(args.branch, "branch")

    spark = build_spark(settings_from_args(args))
    cat, ns, branch = args.catalog, args.namespace, args.branch
    try:
        apply_schema(
            spark, cat, layouts_from_args(args.partition, args.write_order), ns
        )
        if args.version:
            from versioning import ensure_version_available

            ensure_version_available(spark, cat, args.version, ns)
        result = load_source(spark, spec, args.input, cat, ns, branch, args.version)
        print(
            f"OK: loaded {result['n_buildings']} {spec.source_ref} buildings, "
            f"{result['n_geometries']} geometries, and "
            f"{result['n_source_attributes']} sidecar rows from {result['n_input']} "
            f"input rows into branch {branch!r} (spec {spec.sha256[:12]})."
        )
        if result["n_null_census_block"]:
            print(
                f"warning: {result['n_null_census_block']} rows have no (or a blank) census_block "
                "and land in the NULL state_fips partition unless state_fips is mapped.",
                file=sys.stderr,
            )
        if result["n_unmatched"]:
            print(
                f"warning: {result['n_unmatched']} geometry keys matched no building "
                "and were skipped (on_unmatched: skip).",
                file=sys.stderr,
            )
        if result["unreferenced_columns"]:
            print(
                "note: input columns the spec does not read (map them in fields or "
                f"sidecar to keep them): {result['unreferenced_columns']}",
                file=sys.stderr,
            )
        for target, codes in result["unmapped_codes"].items():
            print(
                f"warning: {target} crosswalk does not cover input codes {codes} "
                "(default or NULL used).",
                file=sys.stderr,
            )
        if args.version:
            from versioning import commit_version, file_sha256

            info = commit_version(
                spark,
                cat,
                args.version,
                editor=args.editor or default_editor(),
                reason=args.reason,
                branch=branch,
                kind=args.kind,
                parent=args.parent,
                source_ref=spec.source_ref,
                source_uri=str(args.input.resolve()),
                source_sha256=file_sha256(args.input),
                namespace=ns,
            )
            print(
                f"OK: committed version {info['version_name']!r} on {branch!r} "
                f"(parent {info['parent_version']!r}): +{info['n_added']} added, "
                f"-{info['n_removed']} removed, ~{info['n_changed']} changed."
            )
        else:
            print("note: no --version given; this load is not recorded as a version.")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
