"""Reader helpers for sidecar attributes and lineage (tools/sidecar.py;
ADR-source-sidecar-attributes).

A small NSI slice (`s1`, loaded through the NSI spec, whose `sidecar:` block
keeps the NSI-only fields) and the synthetic Milliman portfolio (`s2`, a
source with its own `sidecar:` block) are loaded into their own scratch warehouse
(`test/warehouse-sidecar-pytest`, catalog `rqms`) in the session from
conftest.py.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

TEST_DIR = Path(__file__).resolve().parent
SPECS = TEST_DIR / "data" / "sources"
NSI_SPEC = SPECS / "nsi-2022-public.yaml"
WAREHOUSE = TEST_DIR / "warehouse-sidecar-pytest"
CATALOG = "rqms"
N_NSI = 300
MILLIMAN = "MILLIMAN-2026Q1"

pytest.importorskip("pyspark")

from ingest_nsi import (  # type: ignore[import-not-found]
    SparkSettings,
    apply_schema,
    source_building_id_sql,
    spark_conf,
)
from ingest_source import load_source  # type: ignore[import-not-found]
from sidecar import (  # type: ignore[import-not-found]
    buildings_with_sidecar,
    lineage_for,
    source_of,
)
from sources import load_spec  # type: ignore[import-not-found]
from synthetic_sources import make_milliman_portfolio  # type: ignore[import-not-found]
from versioning import commit_version  # type: ignore[import-not-found]


@pytest.fixture(scope="module")
def s(spark_session, nsi_parquet: Path, tmp_path_factory):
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

    work = tmp_path_factory.mktemp("sidecar")
    nsi = work / "nsi.parquet"
    pq.write_table(pq.read_table(nsi_parquet).slice(0, N_NSI), nsi)
    nsi_spec = load_spec(NSI_SPEC)
    load_source(spark, nsi_spec, nsi, CATALOG, version="s1")
    commit_version(spark, CATALOG, "s1", editor="pytest", source_ref="NSI")
    nsi_raw = {str(r["fd_id"]): r for r in pq.read_table(nsi).to_pylist()}

    milliman = make_milliman_portfolio(nsi_parquet, work)
    spec = load_spec(SPECS / "milliman-2026q1.yaml")
    load_source(spark, spec, milliman.release1, CATALOG)  # stamped by the commit
    commit_version(spark, CATALOG, "s2", editor="pytest", source_ref=MILLIMAN)
    raw = {r["LOC_ID"]: r for r in pq.read_table(milliman.release1).to_pylist()}
    return SimpleNamespace(
        spark=spark, spec=spec, raw=raw, nsi_spec=nsi_spec, nsi_raw=nsi_raw
    )


def milliman_id(s, loc_id: str) -> int:
    sql = source_building_id_sql(f"'{MILLIMAN}'", f"'{loc_id}'")
    return s.spark.sql(f"SELECT {sql} AS id").collect()[0]["id"]


def nsi_id(s) -> int:
    return s.spark.sql(
        f"SELECT MIN(building_id) AS id FROM {CATALOG}.inventory.buildings "
        "WHERE source_ref = 'NSI'"
    ).collect()[0]["id"]


def test_buildings_with_sidecar(s) -> None:
    rows = buildings_with_sidecar(s.spark, CATALOG).collect()
    by_source: dict[str, list] = {}
    for r in rows:
        by_source.setdefault(r["source_ref"], []).append(r)
    assert len(by_source["NSI"]) == N_NSI
    # The NSI spec keeps the NSI-only fields in the sidecar.
    for r in by_source["NSI"]:
        src = s.nsi_raw[r["source_record_id"]]
        assert r["attributes"].keys() == s.nsi_spec.sidecar_schema.keys()
        assert r["attributes"]["bid"] == src["bid"]
        assert int(r["attributes"]["pop2amu65"]) == src["pop2amu65"]
        assert r["building_cost"] == pytest.approx(src["val_struct"])
    assert len(by_source[MILLIMAN]) == len(s.raw)
    for r in by_source[MILLIMAN]:
        src = s.raw[r["source_record_id"]]
        assert r["attributes"]["agent_id"] == src["AGENT_ID"]
        assert r["building_cost"] == pytest.approx(src["BLDG_RPL_COST"])

    only = buildings_with_sidecar(s.spark, CATALOG, "s1", MILLIMAN)
    assert only.count() == 0  # s1 predates the Milliman load
    assert buildings_with_sidecar(s.spark, CATALOG, "s2", MILLIMAN).count() == len(
        s.raw
    )


def test_lineage_for(s) -> None:
    loc = min(s.raw)
    row = lineage_for(s.spark, CATALOG, milliman_id(s, loc))
    assert (row["source_ref"], row["source_record_id"]) == (MILLIMAN, loc)
    assert (row["source_version_name"], row["spec_sha256"]) == ("s2", s.spec.sha256)
    assert row["spec_document"] == s.spec.document
    assert row["spec"]["fields"]["building_cost"] == {"from": "BLDG_RPL_COST"}
    assert row["spec_uri"] == "test/data/sources/milliman-2026q1.yaml"

    nsi = lineage_for(s.spark, CATALOG, nsi_id(s), version="s1")
    assert (nsi["source_version_name"], nsi["spec_sha256"]) == (
        "s1",
        s.nsi_spec.sha256,
    )
    assert nsi["spec_uri"] == "test/data/sources/nsi-2022-public.yaml"
    assert lineage_for(s.spark, CATALOG, milliman_id(s, loc), version="s1") is None
    assert lineage_for(s.spark, CATALOG, -1) is None


def test_source_of(s) -> None:
    loc = sorted(s.raw)[1]
    building = milliman_id(s, loc)
    found = source_of(s.spark, CATALOG, building, "building_cost")
    assert found["rule"] == {"from": "BLDG_RPL_COST"}
    assert found["source_columns"] == ["BLDG_RPL_COST"]
    assert (found["source_record_id"], found["spec_sha256"]) == (loc, s.spec.sha256)

    occupancy = source_of(s.spark, CATALOG, building, "occupancy_type")
    assert occupancy["source_columns"] == ["OCCUPANCY"]
    assert occupancy["rule"]["default"] == "COM1" and "map" in occupancy["rule"]
    longitude = source_of(s.spark, CATALOG, building, "longitude")
    assert longitude["rule"] is None and "computation point" in longitude["note"]
    unmapped = source_of(s.spark, CATALOG, building, "street_address")
    assert unmapped["note"].startswith("unmapped")
    record = source_of(s.spark, CATALOG, building, "source_record_id")
    assert "LOC_ID" in record["note"]

    nsi = source_of(s.spark, CATALOG, nsi_id(s), "building_cost", version="s2")
    assert nsi["source_columns"] == ["val_struct"]  # the NSI spec's mapping
    with pytest.raises(ValueError, match="not a buildings column"):
        source_of(s.spark, CATALOG, building, "premium_usd")
