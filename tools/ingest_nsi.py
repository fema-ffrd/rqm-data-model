"""Shared Spark / Iceberg / schema infrastructure for the RQM tables (Apache
Iceberg v3 tables accessed via Apache Sedona on Spark 4.1).

Despite its historical name, this module no longer loads NSI specially:
since data model 1.0 (ADR-universal-building-schema) every inventory, the
National Structure Inventory included, is loaded through a user-provided
YAML spec by `tools/ingest_source.py`. This module holds what every loader,
reader, and CLI shares:

- `SparkSettings` / `build_spark`: a PySpark session with Sedona and Iceberg
  extensions and an Iceberg catalog (JDBC on SQLite in `<warehouse>/catalog.db`
  by default; Hadoop, REST, and Glue catalogs also work);
- `apply_schema`: the idempotent DDL in `tools/schema.sql` (tables live in
  the `inventory` namespace) with the partition spec and write order from
  `TableLayout`, column migration for 1.x tables (`migrate_table`), and a
  guard refusing warehouses created before data model 1.0;
- the canonical `buildings` columns (`BUILDINGS_COLUMNS`, `BUILDINGS_CAST`),
  the stable id hashes (`source_building_id_expr`, `geometry_id_expr`), and
  the geometry bridges between Spark's native GEOMETRY and Sedona
  (`native_geom_sql`, `sedona_geom_sql`);
- branch / ref helpers and the session options shared by the CLIs
  (`add_session_arguments`, `settings_from_args`).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SCHEMA_SQL = HERE / "schema.sql"

# Order matches tools/schema.sql rqm.inventory.buildings.
BUILDINGS_COLUMNS: list[str] = [
    "building_id",
    "source_ref",
    "source_record_id",
    "occupancy_type",
    "damage_category",
    "general_building_type",
    "foundation_type",
    "number_stories",
    "area",
    "footprint_area",
    "building_height",
    "year_built",
    "ground_elevation",
    "first_floor_height",
    "vertical_datum",
    "building_cost",
    "content_cost",
    "inventory_cost",
    "vehicle_cost",
    "value_basis",
    "value_year",
    "census_block",
    "county_fips",
    "state_fips",
    "street_address",
    "city",
    "zip_code",
    "longitude",
    "latitude",
    "ingested_at",
]

# Target types of the canonical attribute columns (every buildings column
# except the identity columns and `ingested_at`); every mapped or derived
# value is cast to these so the Iceberg DDL matches exactly.
BUILDINGS_CAST: dict[str, str] = {
    "occupancy_type": "string",
    "damage_category": "string",
    "general_building_type": "string",
    "foundation_type": "string",
    "number_stories": "float",
    "area": "double",
    "footprint_area": "double",
    "building_height": "float",
    "year_built": "smallint",
    "ground_elevation": "float",
    "first_floor_height": "float",
    "vertical_datum": "string",
    "building_cost": "double",
    "content_cost": "double",
    "inventory_cost": "double",
    "vehicle_cost": "double",
    "value_basis": "string",
    "value_year": "smallint",
    "census_block": "string",
    "county_fips": "string",
    "state_fips": "string",
    "street_address": "string",
    "city": "string",
    "zip_code": "string",
    "longitude": "double",
    "latitude": "double",
}


# Maven coordinates resolved via spark.jars.packages. Scala 2.13 / Spark 4.1
# builds throughout. The Sedona JAR must match the pinned apache-sedona Python
# package.
#
# Sedona's spatial-index serializers live in JTS's own packages
# (`org.locationtech.jts.index.*.IndexSerde`) and call package-private JTS
# methods. Spark 4.1 ships jts-core on the JVM classpath, so JARs fetched via
# `spark.jars.packages` land in a different class loader and every Sedona
# spatial join (e.g. points in a watershed polygon) fails with
# IllegalAccessError. In local mode `spark_conf` therefore also puts these
# Ivy-cached JARs on `spark.driver.extraClassPath`, beside Spark's JTS.
SEDONA_CLASSPATH_PACKAGES: tuple[str, ...] = (
    "org.apache.sedona:sedona-spark-shaded-4.1_2.13:1.9.1",
    "org.datasyslab:geotools-wrapper:1.9.1-33.5",
)
# Iceberg >= 1.12 is the first release that maps Iceberg v3 geometry columns
# to Spark 4.1's native GEOMETRY type (apache/iceberg#16851, #17073).
# sqlite-jdbc backs the default JDBC catalog (`catalog.db` in the warehouse).
SPARK_PACKAGES: tuple[str, ...] = (
    *SEDONA_CLASSPATH_PACKAGES,
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0",
    "org.xerial:sqlite-jdbc:3.50.3.0",
)

# Iceberg namespace holding every RQM table (`<catalog>.inventory.buildings`).
# REST catalogs reject tables at the catalog root, so tables never live there.
NAMESPACE = "inventory"

# File name of the SQLite database the default JDBC catalog keeps in a local
# warehouse directory.
JDBC_SQLITE_FILE = "catalog.db"

# Spark 4's default `spark.jars.ivy`.
DEFAULT_IVY_DIR = Path.home() / ".ivy2.5.2"

# EPSG code of `rqm.geometries.geom`. Iceberg v3 stores the CRS per column, and
# Spark 4.1 only maps SRID 0, 3857, and 4326 (OGC:CRS84) to Iceberg.
GEOM_SRID = 3857

# Spark 4.1 built-ins that Sedona shadows with same-named functions; they are
# re-registered with a `spark_` prefix by `register_spark_geo_functions`.
SPARK_GEO_FUNCTIONS: tuple[str, ...] = (
    "st_geomfromwkb",
    "st_asbinary",
    "st_setsrid",
    "st_srid",
)


@dataclass(frozen=True)
class SparkSettings:
    """Session + Iceberg catalog configuration consumed by `build_spark`.

    Defaults target local development: Spark runs in-process on every core
    and the Iceberg catalog is a JDBC catalog whose metadata pointers live in
    a SQLite file (`<warehouse>/catalog.db`). Each commit is a database
    transaction, unlike the Hadoop catalog's file renames, which are unsafe
    on object stores and for concurrent writers. Moving to a cluster is a
    settings change, not a code change:

    - `master=None` defers to spark-submit / the cluster manager.
    - `local[*]` suits small inputs only; for national-scale loads use
      `local_master(driver_memory)` so concurrent tasks fit in the driver heap.
    - `catalog_type` + `catalog_properties` select another Iceberg catalog:
      `"jdbc"` with `{"uri": "jdbc:postgresql://..."}` for a shared
      multi-user catalog (add the Postgres driver to `packages`), `"rest"`
      with `{"uri": ...}`, `"glue"` with
      `{"io-impl": "org.apache.iceberg.aws.s3.S3FileIO"}`, or `"hadoop"`
      (single writer, local file systems only); `warehouse` may then be an
      object-store URI such as `s3://bucket/rqm`.
    - `packages=()` skips Maven resolution when the runtime image already
      ships the JARs; `conf` carries any other Spark setting (driver memory,
      shuffle partitions, S3 credentials provider, ...) and wins over the
      values derived here.
    """

    warehouse: str | Path | None
    catalog: str = "rqm"
    catalog_type: str | None = "jdbc"
    catalog_properties: Mapping[str, str] = field(default_factory=dict)
    master: str | None = "local[*]"
    app_name: str = "rqm"
    packages: tuple[str, ...] = SPARK_PACKAGES
    conf: Mapping[str, str] = field(default_factory=dict)


_URI_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")

# Driver heap each concurrent task needs when Spark runs locally. Every task
# holds Parquet read buffers, its share of the write-order sort, and an Iceberg
# Parquet writer that buffers a full row group (128 MB by default). On the
# nationwide NSI file, 32 tasks in an 8 GB driver ran out of memory (heap OOM,
# or ENOMEM from the kernel when reading over a 9p/WSL mount); 8 tasks finished.
LOCAL_TASK_MEMORY_GIB = 1.0

_MEMORY_RE = re.compile(r"(\d+)\s*([bkmgtp]?)b?", re.IGNORECASE)
_GIB_PER_UNIT = {
    "b": 2**-30,
    "k": 2**-20,
    "m": 2**-10,
    "g": 1.0,
    "t": 2.0**10,
    "p": 2.0**20,
}


def memory_gib(size: str) -> float:
    """Parse a Spark memory size (`8g`, `512m`, `2048`) into GiB.

    A bare number is MiB, as for `spark.driver.memory`.
    """
    match = _MEMORY_RE.fullmatch(size.strip())
    if match is None:
        raise ValueError(f"invalid Spark memory size: {size!r}")
    value, unit = match.groups()
    return int(value) * _GIB_PER_UNIT[unit.lower() or "m"]


def local_master(
    driver_memory: str,
    cores: int | None = None,
    task_memory_gib: float = LOCAL_TASK_MEMORY_GIB,
) -> str:
    """Return `local[N]` with N capped by both the CPU count and driver memory.

    In local mode every task runs inside the driver JVM, so `local[*]` on a
    many-core machine splits `driver_memory` too thinly for large loads.
    """
    cores = cores or os.cpu_count() or 1
    tasks = int(memory_gib(driver_memory) // task_memory_gib)
    return f"local[{max(1, min(cores, tasks))}]"


def warehouse_uri(warehouse: str | Path) -> str:
    """Return `warehouse` as a URI; local paths become absolute `file://` URIs."""
    text = str(warehouse)
    if _URI_RE.match(text):
        return text
    return Path(text).resolve().as_uri()


def local_warehouse_path(warehouse: str | Path | None) -> Path | None:
    """Return the local directory of a path or `file://` warehouse, else None."""
    if warehouse is None:
        return None
    text = str(warehouse)
    if text.startswith("file:"):
        return Path(urlparse(text).path)
    if _URI_RE.match(text):
        return None
    return Path(text).resolve()


def catalog_properties(settings: SparkSettings) -> dict[str, str]:
    """Iceberg catalog properties with JDBC defaults filled in.

    A JDBC catalog without a `uri` gets a SQLite database inside a local
    warehouse; object-store warehouses must name their catalog database.
    """
    props = dict(settings.catalog_properties)
    if settings.catalog_type != "jdbc":
        return props
    if "uri" not in props:
        local = local_warehouse_path(settings.warehouse)
        if local is None:
            raise ValueError(
                "a jdbc catalog on a non-local warehouse needs "
                "catalog_properties['uri'] (e.g. jdbc:postgresql://host/db)"
            )
        props["uri"] = f"jdbc:sqlite:{local / JDBC_SQLITE_FILE}"
    # V1 adds view support; V0 is only kept for catalogs created before it.
    props.setdefault("jdbc.schema-version", "V1")
    return props


def table_name(
    catalog: str, table: str, namespace: str = NAMESPACE, branch: str | None = None
) -> str:
    """Fully qualified table identifier, optionally at an Iceberg branch.

    `branch=None` or `"main"` is the table itself; any other branch maps to
    Iceberg's `<table>.branch_<name>` identifier for reads and writes.
    """
    name = f"{catalog}.{namespace}.{table}"
    if branch and branch != "main":
        # Quoted so names with '-' or '.' stay one identifier part.
        name = f"{name}.`branch_{branch}`"
    return name


def ivy_jar(coordinate: str, ivy_dir: str | Path = DEFAULT_IVY_DIR) -> Path:
    """Path where `spark.jars.packages` caches the JAR for a Maven coordinate."""
    group, artifact, version = coordinate.split(":")
    return Path(ivy_dir).expanduser() / "jars" / f"{group}_{artifact}-{version}.jar"


def driver_classpath_jars(settings: SparkSettings) -> list[Path]:
    """Ivy JARs to put on the driver classpath (see `SEDONA_CLASSPATH_PACKAGES`).

    Only applies to local masters, where the driver JVM runs every task; on a
    cluster, ship Sedona with the runtime image instead.
    """
    if not (settings.master or "").startswith("local"):
        return []
    ivy_dir = settings.conf.get("spark.jars.ivy", DEFAULT_IVY_DIR)
    return [
        ivy_jar(coordinate, ivy_dir)
        for coordinate in SEDONA_CLASSPATH_PACKAGES
        if coordinate in settings.packages
    ]


def spark_conf(settings: SparkSettings) -> dict[str, str]:
    """Translate `settings` into the Spark configuration `build_spark` applies."""
    cat = f"spark.sql.catalog.{settings.catalog}"
    conf: dict[str, str] = {
        "spark.app.name": settings.app_name,
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.apache.sedona.sql.SedonaSqlExtensions"
        ),
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.kryo.registrator": "org.apache.sedona.core.serde.SedonaKryoRegistrator",
        # Spark 4.1 gates the GEOMETRY/GEOGRAPHY types (and so Iceberg v3
        # geometry columns) behind this flag.
        "spark.sql.geospatial.enabled": "true",
        cat: "org.apache.iceberg.spark.SparkCatalog",
    }
    if settings.master:
        conf["spark.master"] = settings.master
    if settings.packages:
        conf["spark.jars.packages"] = ",".join(settings.packages)
    if jars := driver_classpath_jars(settings):
        conf["spark.driver.extraClassPath"] = os.pathsep.join(map(str, jars))
    if settings.catalog_type:
        conf[f"{cat}.type"] = settings.catalog_type
    if settings.warehouse is not None:
        conf[f"{cat}.warehouse"] = warehouse_uri(settings.warehouse)
    conf.update(
        {f"{cat}.{key}": value for key, value in catalog_properties(settings).items()}
    )
    conf.update(settings.conf)
    return conf


def build_spark(settings: SparkSettings) -> SparkSession:
    """Start (or reuse) a Spark session with Sedona + Iceberg configured.

    The Spark / Sedona / Iceberg packages are resolved from Maven Central at
    first run; subsequent runs reuse the Ivy cache. The driver classpath is
    fixed when the JVM starts, so on the very first run (empty Ivy cache)
    Sedona spatial joins only work after restarting the Python process.
    """
    conf = spark_conf(settings)
    if settings.catalog_type == "jdbc":
        # SQLite creates the database file but not its directory.
        local = local_warehouse_path(settings.warehouse)
        if local is not None:
            local.mkdir(parents=True, exist_ok=True)
    uncached = [
        jar
        for jar in driver_classpath_jars(settings)
        if not jar.exists() and "spark.driver.extraClassPath" not in settings.conf
    ]
    builder = SparkSession.builder
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    if uncached:
        print(
            "warning: Sedona JARs were not in the Ivy cache at JVM start "
            f"({', '.join(j.name for j in uncached)}); restart Python before "
            "running spatial joins.",
            file=sys.stderr,
        )

    # Register Sedona SQL functions (ST_*).
    from sedona.spark import SedonaContext  # imported lazily; package is heavy

    SedonaContext.create(spark)
    register_spark_geo_functions(spark)
    return spark


def register_spark_geo_functions(spark: SparkSession) -> None:
    """Expose Spark's built-in geometry functions as `spark_st_*`.

    Sedona registers `ST_GeomFromWKB`, `ST_AsBinary`, `ST_SetSRID`, and
    `ST_SRID` under the same names as Spark 4.1's built-ins, shadowing them,
    and Sedona functions only accept Sedona's geometry UDT, not the native
    GEOMETRY type that Iceberg v3 geometry columns map to. The aliases bridge
    the two (see `native_geom_sql` / `sedona_geom_sql`).

    Uses the JVM function registry, so it needs a classic (non-Connect)
    PySpark session.
    """
    jvm = spark._jvm
    # `FunctionRegistry.expressions` is Spark's immutable built-in table;
    # `FunctionRegistry.builtin` is mutated by Sedona and would return its
    # overrides.
    expressions = (
        jvm.org.apache.spark.sql.catalyst.analysis.FunctionRegistry.expressions()
    )
    identifier = jvm.org.apache.spark.sql.catalyst.FunctionIdentifier
    registry = spark._jsparkSession.sessionState().functionRegistry()
    for name in SPARK_GEO_FUNCTIONS:
        entry = expressions.get(name)
        if entry.isEmpty():
            raise RuntimeError(
                f"Spark built-in {name!r} not found; Spark 4.1+ with geospatial support is required"
            )
        info_and_builder = entry.get()
        registry.registerFunction(
            identifier.apply(f"spark_{name}"),
            info_and_builder._1(),
            info_and_builder._2(),
        )


def native_geom_sql(wkb_expr: str, srid: int = GEOM_SRID) -> str:
    """SQL turning a WKB BINARY expression into a native GEOMETRY(srid)."""
    return f"spark_st_setsrid(spark_st_geomfromwkb({wkb_expr}), {srid})"


def sedona_geom_sql(geom_expr: str = "geom") -> str:
    """SQL turning a native GEOMETRY expression into a Sedona geometry (SRID kept)."""
    return f"ST_SetSRID(ST_GeomFromWKB(spark_st_asbinary({geom_expr})), spark_st_srid({geom_expr}))"


# Natural key of a `geometries` row: one row per (source, building,
# representation, level of detail, alternate). `is_selected_for_export` and `ingested_at` are
# excluded so a selection migration or a re-ingest keeps the id.
GEOMETRY_KEY_COLUMNS: tuple[str, ...] = (
    "source_ref",
    "building_id",
    "role",
    "purpose",
    "lod",
    "alt_group_key",
)

# xxhash64 skips NULL inputs, so (NULL, 'a') and ('a', NULL) would hash alike;
# NULLs are replaced with a sentinel that cannot occur in the key columns.
_NULL_KEY_SENTINEL = "\u0000"


def geometry_id_expr() -> Column:
    """Stable `geometry_id`: xxhash64 of `GEOMETRY_KEY_COLUMNS`.

    Unlike row numbering (`monotonically_increasing_id`), the hash depends only
    on the row's natural key, so the same geometry gets the same id on every
    ingest regardless of Spark partitioning. Changing the key columns, their
    order, or the sentinel changes every id.
    """
    return F.xxhash64(
        *[
            F.coalesce(F.col(c).cast("string"), F.lit(_NULL_KEY_SENTINEL))
            for c in GEOMETRY_KEY_COLUMNS
        ]
    )


def assert_no_geometry_id_collisions(
    new_rows: DataFrame, existing_rows: DataFrame
) -> None:
    """Raise if one `geometry_id` would map to more than one natural key.

    A 64-bit hash has a small but non-zero collision chance at national scale,
    and Iceberg does not enforce primary keys. Re-ingesting identical keys is
    not a collision (same key, same id).
    """
    cols = ["geometry_id", *GEOMETRY_KEY_COLUMNS]
    collisions = (
        new_rows.select(*cols)
        .unionByName(existing_rows.select(*cols))
        .distinct()
        .groupBy("geometry_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(5)
        .collect()
    )
    if collisions:
        ids = [row["geometry_id"] for row in collisions]
        raise ValueError(
            f"geometry_id hash collision between different natural keys: {ids}"
        )


def conformed_sql(column: str, alias: str | None = None, present: bool = True) -> str:
    """SQL reading `column` of a `buildings` row; NULL for a table version
    that predates the column (`present=False`). `alias` qualifies it."""
    p = f"{alias}." if alias else ""
    return f"{p}{column}" if present else "NULL"


def conform_buildings(df: DataFrame) -> DataFrame:
    """`buildings` rows in the current column order.

    Iceberg reads a snapshot with the schema it was written with, so a 1.x
    snapshot taken before a later column was added lacks it; such columns
    read as NULL of their declared type.
    """
    present = set(df.columns)
    return df.select(
        *[
            F.col(c)
            if c in present
            else F.lit(None).cast(BUILDINGS_CAST.get(c, "string")).alias(c)
            for c in BUILDINGS_COLUMNS
        ]
    )


def source_building_id_sql(source_ref_sql: str, source_record_id_sql: str) -> str:
    """SQL for the `building_id` of a row (see `source_building_id_expr`)."""
    return (
        f"(xxhash64({source_ref_sql}, {source_record_id_sql}) "
        "| shiftleft(CAST(1 AS BIGINT), 63))"
    )


def source_building_id_expr(source_ref: Column, source_record_id: Column) -> Column:
    """`building_id` of every row: xxhash64(source_ref, source_record_id)
    with the sign bit set (always negative).

    It depends only on the source lineage and the source's native id, so it
    is stable across reloads and releases of the source (and across spec
    changes, e.g. a new NSI release with renamed columns). Changing it
    re-keys every building.
    """
    sign_bit = F.shiftleft(F.lit(1).cast("bigint"), 63)
    return F.xxhash64(source_ref, source_record_id).bitwiseOR(sign_bit)


def assert_no_building_id_collisions(
    new_rows: DataFrame, existing_rows: DataFrame
) -> None:
    """Raise if one `building_id` maps to more than one
    (source_ref, source_record_id) pair. Mirrors
    `assert_no_geometry_id_collisions`.
    """
    cols = ["building_id", "source_ref", "source_record_id"]
    collisions = (
        new_rows.select(*cols)
        .unionByName(existing_rows.select(*cols))
        .distinct()
        .groupBy("building_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(5)
        .collect()
    )
    if collisions:
        ids = [row["building_id"] for row in collisions]
        raise ValueError(
            f"building_id hash collision between different source records: {ids}"
        )


@dataclass(frozen=True)
class TableLayout:
    """Physical layout applied when `apply_schema` creates a table.

    `partition_by` holds Iceberg partition transforms (`state_fips`,
    `bucket(16, building_id)`, `days(ingested_at)`, ...); `write_order` holds
    the columns of the table's `WRITE ORDERED BY` sort order.
    """

    partition_by: tuple[str, ...] = ()
    write_order: tuple[str, ...] = ()


DEFAULT_LAYOUTS: Mapping[str, TableLayout] = {
    # State partitions (~56 nationally), so filters on state_fips (or a
    # census_block / county_fips prefix plus state_fips) prune whole states.
    # Ordering by the hierarchical block GEOID keeps nearby structures in the
    # same files, which lets longitude / latitude min/max file statistics
    # skip files for bounding-box queries.
    "buildings": TableLayout(
        partition_by=("state_fips",), write_order=("census_block",)
    ),
    "geometries": TableLayout(),
    # Scoped loads replace one source's rows, so each source keeps its own
    # files; building_id order clusters the MERGE join key.
    "source_attributes": TableLayout(
        partition_by=("source_ref",), write_order=("building_id",)
    ),
    "building_lineage": TableLayout(
        partition_by=("source_ref",), write_order=("building_id",)
    ),
}


def split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into statements, dropping `--` and `/* */` comments.

    Only `;` outside of comments, string literals, and quoted identifiers ends
    a statement, so semicolons in comment prose or `COMMENT '...'` text are
    preserved.
    """
    statements: list[str] = []
    buf: list[str] = []
    i, n = 0, len(sql_text)
    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":
            end = sql_text.find("\n", i)
            i = n if end == -1 else end
        elif ch == "/" and nxt == "*":
            end = sql_text.find("*/", i + 2)
            i = n if end == -1 else end + 2
            buf.append(" ")
        elif ch in ("'", '"', "`"):
            j = i + 1
            while j < n:
                if sql_text[j] == "\\" and ch != "`":
                    j += 2
                    continue
                if sql_text[j] == ch:
                    if j + 1 < n and sql_text[j + 1] == ch:  # doubled-quote escape
                        j += 2
                        continue
                    break
                j += 1
            buf.append(sql_text[i : j + 1])
            i = j + 1
        elif ch == ";":
            statements.append("".join(buf).strip())
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    statements.append("".join(buf).strip())
    return [s for s in statements if s]


_CREATE_TABLE_RE = re.compile(
    r"^\s*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([\w.]+)", re.IGNORECASE
)


def created_table(statement: str) -> str | None:
    """Return the table a `CREATE TABLE IF NOT EXISTS` statement creates, else None."""
    match = _CREATE_TABLE_RE.match(statement)
    return match.group(1) if match else None


@dataclass(frozen=True)
class ColumnDef:
    """One column of a `CREATE TABLE` statement (see `table_columns`)."""

    name: str
    type_sql: str
    not_null: bool
    comment_sql: str | None  # the quoted literal, e.g. "'Stable PK.'"


_COLUMN_DEF_RE = re.compile(
    r"^(\w+)\s+(.+?)(\s+NOT\s+NULL)?(?:\s+COMMENT\s+('(?:[^'\\]|\\.|'')*'))?$",
    re.IGNORECASE | re.DOTALL,
)


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    """Split on `sep` outside quotes, (), and <>."""
    parts, buf, depth, quote = [], [], 0, ""
    i = 0
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == "\\" and quote != "`" and i + 1 < len(text):
                buf.append(text[i + 1])
                i += 1
            elif ch == quote:
                quote = ""
        elif ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
        elif ch in "(<":
            depth += 1
            buf.append(ch)
        elif ch in ")>":
            depth -= 1
            buf.append(ch)
        elif ch == sep and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        i += 1
    parts.append("".join(buf).strip())
    return [p for p in parts if p]


def table_columns(create_statement: str) -> list[ColumnDef]:
    """Columns declared by a `CREATE TABLE IF NOT EXISTS` statement, in order."""
    match = _CREATE_TABLE_RE.match(create_statement)
    if match is None:
        raise ValueError("table_columns expects a CREATE TABLE IF NOT EXISTS statement")
    start = create_statement.index("(", match.end())
    depth, quote, end = 0, "", None
    for i in range(start, len(create_statement)):
        ch = create_statement[i]
        if quote:
            if ch == quote:
                quote = ""
        elif ch in ("'", '"', "`"):
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                end = i
                break
    if end is None:
        raise ValueError("unbalanced parentheses in CREATE TABLE statement")
    columns = []
    for part in _split_top_level(create_statement[start + 1 : end]):
        col = _COLUMN_DEF_RE.match(part)
        if col is None:
            raise ValueError(f"cannot parse column definition: {part!r}")
        name, type_sql, not_null, comment = col.groups()
        columns.append(ColumnDef(name, type_sql.strip(), bool(not_null), comment))
    return columns


def migrate_table(spark: SparkSession, create_statement: str) -> list[str]:
    """Add the columns of `create_statement` that the existing table lacks.

    Each missing column is added in its DDL position (`AFTER` its
    predecessor) with its comment. Iceberg cannot add a required column to a
    populated table and Spark 4.1 does not support column defaults, so
    added columns are nullable and existing rows read NULL (see
    `conform_buildings`). Columns are never dropped or retyped. Returns the
    added column names.
    """
    table = created_table(create_statement)
    if table is None:
        raise ValueError("migrate_table expects a CREATE TABLE IF NOT EXISTS statement")
    existing = {c.lower() for c in spark.table(table).columns}
    added: list[str] = []
    previous: str | None = None
    for col in table_columns(create_statement):
        if col.name.lower() not in existing:
            position = f"AFTER {previous}" if previous else "FIRST"
            comment = f" COMMENT {col.comment_sql}" if col.comment_sql else ""
            spark.sql(
                f"ALTER TABLE {table} ADD COLUMN {col.name} {col.type_sql}"
                f"{comment} {position}"
            )
            added.append(col.name)
        previous = col.name
    return added


def layout_sql(create_statement: str, layout: TableLayout) -> list[str]:
    """Return the statements that create a table with `layout` applied."""
    table = created_table(create_statement)
    if table is None:
        raise ValueError("layout_sql expects a CREATE TABLE IF NOT EXISTS statement")
    statements = [create_statement]
    if layout.partition_by:
        # Spark accepts table clauses in any order, so PARTITIONED BY can
        # follow the TBLPROPERTIES clause in schema.sql.
        statements[0] = (
            f"{create_statement}\nPARTITIONED BY ({', '.join(layout.partition_by)})"
        )
    if layout.write_order:
        statements.append(
            f"ALTER TABLE {table} WRITE ORDERED BY {', '.join(layout.write_order)}"
        )
    return statements


# Data model version written to the `rqm.schema-version` property of the
# versioned core tables (schema.sql). Warehouses without it predate 1.0.
SCHEMA_VERSION = "1.0"
SCHEMA_VERSION_PROPERTY = "rqm.schema-version"


class SchemaVersionError(RuntimeError):
    """The warehouse was created by an incompatible data model version."""


def assert_schema_version(spark: SparkSession, buildings_fq: str) -> None:
    """Raise `SchemaVersionError` unless `buildings` is absent or a 1.x table."""
    if not spark.catalog.tableExists(buildings_fq):
        return
    props = {
        r["key"]: r["value"]
        for r in spark.sql(f"SHOW TBLPROPERTIES {buildings_fq}").collect()
    }
    found = props.get(SCHEMA_VERSION_PROPERTY)
    if found is None or found.split(".")[0] != SCHEMA_VERSION.split(".")[0]:
        raise SchemaVersionError(
            f"{buildings_fq} was created by RQM data model "
            f"{found or 'before 1.0 (NSI field set)'}, not {SCHEMA_VERSION}; "
            "data model 1.0 is a clean break (ADR-universal-building-schema): "
            "recreate the warehouse and reload every source through its spec"
        )


def apply_schema(
    spark: SparkSession,
    catalog: str,
    layouts: Mapping[str, TableLayout] = DEFAULT_LAYOUTS,
    namespace: str = NAMESPACE,
) -> dict[str, list[str]]:
    """Apply the CREATE NAMESPACE / CREATE TABLE statements from schema.sql.

    `layouts` maps unqualified table names to the partition spec and write
    order used when the table is created; tables without an entry are
    unpartitioned and unsorted. Layouts are only applied at creation —
    existing tables are left untouched, so changing the layout of a populated
    table is an explicit Iceberg partition evolution (`ALTER TABLE ... ADD /
    DROP PARTITION FIELD`, `WRITE ORDERED BY`).

    A warehouse whose `buildings` table predates data model 1.0 (no
    `rqm.schema-version` table property) is refused with
    `SchemaVersionError` before anything is written: 1.0 is a clean break
    (ADR-universal-building-schema), so such warehouses are recreated.
    Existing 1.x tables are migrated idempotently: columns the DDL declares
    but the table lacks are added (`migrate_table`). The versioned sidecar
    tables (`source_attributes`, `building_lineage`) are then given an empty
    root snapshot, every branch `buildings` has, and a tag for every
    registered version (`versioning.prepare_sidecar_tables`). Returns the
    added columns per migrated table.

    Spark SQL accepts one statement per `spark.sql(...)` call, so the script
    is split with `split_sql_statements`.
    """
    sql_text = SCHEMA_SQL.read_text(encoding="utf-8")
    # Qualify identifiers with the configured catalog and namespace.
    sql_text = re.sub(r"\brqm\.inventory\b", f"{catalog}.{namespace}", sql_text)
    statements = split_sql_statements(sql_text)

    schema_tables = {t.split(".")[-1] for t in map(created_table, statements) if t}
    unknown = sorted(set(layouts) - schema_tables)
    if unknown:
        raise ValueError(f"layouts given for tables not in schema.sql: {unknown}")

    assert_schema_version(spark, f"{catalog}.{namespace}.buildings")

    migrated: dict[str, list[str]] = {}
    for statement in statements:
        table = created_table(statement)
        if table is None:
            spark.sql(statement)
        elif not spark.catalog.tableExists(table):
            layout = layouts.get(table.split(".")[-1], TableLayout())
            for sql in layout_sql(statement, layout):
                spark.sql(sql)
        elif added := migrate_table(spark, statement):
            migrated[table.split(".")[-1]] = added

    from versioning import prepare_sidecar_tables

    prepare_sidecar_tables(spark, catalog, namespace)
    return migrated


# Branch and version (tag) names are interpolated into SQL identifiers and
# literals, so they are restricted to a safe alphabet.
REF_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")


def validate_ref_name(name: str, what: str = "ref") -> str:
    """Return `name` if it is a valid branch / version name, else raise."""
    if not REF_NAME_RE.match(name or "") or name.startswith("branch_"):
        raise ValueError(
            f"invalid {what} name {name!r}: use letters, digits, '.', '_', '-' "
            "(not starting with 'branch_')"
        )
    return name


def ref_snapshot_id(spark: SparkSession, table: str, ref: str) -> int | None:
    """Snapshot id an Iceberg branch or tag of `table` points at, or None."""
    if ref != "main":
        validate_ref_name(ref)
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table}.refs WHERE name = '{ref}'"
    ).collect()
    return rows[0]["snapshot_id"] if rows else None


def require_branch(
    spark: SparkSession, catalog: str, branch: str | None, namespace: str = NAMESPACE
) -> None:
    """Raise unless `branch` exists on buildings (writes would create it)."""
    if not branch or branch == "main":
        return
    validate_ref_name(branch, "branch")
    if (
        ref_snapshot_id(spark, table_name(catalog, "buildings", namespace), branch)
        is None
    ):
        raise ValueError(
            f"branch {branch!r} does not exist; create it from a version first "
            "(versioning.create_branch / rqm_version.py branch create)"
        )


# Columns that decide whether a re-loaded building changed. `ingested_at`
# records when a row was last written, so it is not compared.
BUILDING_COMPARE_COLUMNS: list[str] = [
    c for c in BUILDINGS_COLUMNS if c not in ("building_id", "ingested_at")
]


def changed_sql(columns: list[str], left: str = "t", right: str = "s") -> str:
    """SQL predicate: any of `columns` differs between `left` and `right` (NULL-safe)."""
    return " OR ".join(f"NOT ({left}.{c} <=> {right}.{c})" for c in columns)


def assert_unique_key(df: DataFrame, key: str, what: str) -> None:
    """Raise if `key` repeats in `df` (MERGE needs one source row per key)."""
    dupes = df.groupBy(key).count().filter(F.col("count") > 1).limit(5).collect()
    if dupes:
        raise ValueError(f"{what}: duplicate {key} values {[r[key] for r in dupes]}")


def geoparquet_covering_columns(schema: pa.Schema) -> set[str]:
    """Return the columns a GeoParquet 1.1 file declares as geometry coverings.

    Writers such as GDAL add a bbox struct per geometry column (`shape_bbox`)
    and record it under `geo.columns.<geom>.covering`. A covering is derived
    from the geometry to speed up spatial filters; it is not a source field.
    """
    raw = (schema.metadata or {}).get(b"geo")
    if not raw:
        return set()
    columns: set[str] = set()
    for column_meta in json.loads(raw).get("columns", {}).values():
        # e.g. {"bbox": {"xmin": ["shape_bbox", "xmin"], ...}}
        for covering in column_meta.get("covering", {}).values():
            columns.update(path[0] for path in covering.values())
    return columns


def _key_value(text: str) -> tuple[str, str]:
    key, sep, value = text.partition("=")
    if not sep or not key.strip():
        raise argparse.ArgumentTypeError(f"expected KEY=VALUE, got {text!r}")
    return key.strip(), value.strip()


def layouts_from_args(
    partitions: list[tuple[str, str]],
    write_orders: list[tuple[str, str]],
    base: Mapping[str, TableLayout] = DEFAULT_LAYOUTS,
) -> dict[str, TableLayout]:
    """Apply `--partition` / `--write-order` overrides on top of `base`.

    Values are the comma-separated clause body (`"bucket(16, building_id)"`,
    `"census_block, longitude"`); an empty value or `none` clears the default.
    """
    layouts = dict(base)

    def _parts(value: str) -> tuple[str, ...]:
        return () if value.lower() in ("", "none") else (value,)

    for table, value in partitions:
        layouts[table] = replace(
            layouts.get(table, TableLayout()), partition_by=_parts(value)
        )
    for table, value in write_orders:
        layouts[table] = replace(
            layouts.get(table, TableLayout()), write_order=_parts(value)
        )
    return layouts


def add_session_arguments(ap: argparse.ArgumentParser) -> None:
    """Add the Spark session / Iceberg catalog options shared by the CLIs."""
    ap.add_argument(
        "--warehouse",
        default=str(REPO / "test" / "warehouse"),
        help="Iceberg warehouse: a local directory (created if missing) or a URI "
        "such as s3://bucket/prefix.",
    )
    ap.add_argument(
        "--catalog", default="rqm", help="Iceberg catalog name (default: rqm)."
    )
    ap.add_argument(
        "--namespace",
        default=NAMESPACE,
        help=f"Iceberg namespace holding the tables (default: {NAMESPACE}).",
    )
    ap.add_argument(
        "--catalog-type",
        default="jdbc",
        help="Iceberg catalog type: jdbc (default; SQLite file <warehouse>/"
        f"{JDBC_SQLITE_FILE} unless --catalog-prop uri=... is given), hadoop, "
        "rest, glue, hive, ...",
    )
    ap.add_argument(
        "--catalog-prop",
        type=_key_value,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Extra Iceberg catalog property (spark.sql.catalog.<catalog>.KEY); repeatable.",
    )
    ap.add_argument(
        "--master",
        default=None,
        help="Spark master (default: local[N], N = min(cores, driver memory in GiB) "
        "so concurrent tasks fit in the driver heap); pass '' to defer to spark-submit.",
    )
    ap.add_argument(
        "--conf",
        type=_key_value,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Extra Spark config, e.g. spark.driver.memory=8g; repeatable.",
    )


def settings_from_args(args: argparse.Namespace) -> SparkSettings:
    """Build `SparkSettings` from the options of `add_session_arguments`."""
    if not _URI_RE.match(args.warehouse):
        Path(args.warehouse).mkdir(parents=True, exist_ok=True)
    conf = dict(args.conf)
    master = args.master
    if master is None:
        # Spark's default driver heap is 1g.
        master = local_master(conf.get("spark.driver.memory", "1g"))
    return SparkSettings(
        warehouse=args.warehouse,
        catalog=args.catalog,
        catalog_type=args.catalog_type or None,
        catalog_properties=dict(args.catalog_prop),
        master=master or None,
        conf=conf,
    )


def default_editor() -> str:
    """Editor recorded when none is given: the OS user name."""
    import getpass

    try:
        return getpass.getuser()
    except (KeyError, OSError):  # no user database entry (some containers)
        return "unknown"
