from __future__ import annotations

import os
from pathlib import Path

import pytest

from pipelines.common.lei_resolver import ResolverInputs, resolve_to_lei


@pytest.fixture
def lookups_dir(tmp_path, monkeypatch):
    """Provision a tiny lookup parquet set so the resolver has something to join against."""
    monkeypatch.setenv("ALTDATA_LOOKUPS_DIR", str(tmp_path))
    yield tmp_path


def _write_parquet(spark, df_rows, schema, path):
    spark.createDataFrame(df_rows, schema).write.mode("overwrite").parquet(str(path))


def test_direct_lei_passes_through(spark, lookups_dir):
    df = spark.createDataFrame(
        [("ACME CHIPS", "549300V1Q3OF7HOQTI13", "US")],
        ["name", "lei_in", "country"],
    )
    out = resolve_to_lei(df, ResolverInputs(name_col="name", lei_col="lei_in", country_col="country"))
    row = out.collect()[0]
    assert row["lei"] == "549300V1Q3OF7HOQTI13"
    assert row["resolution_method"] == "direct_lei"
    assert row["resolution_confidence"] == 1.0
    assert row["entity_uri"].endswith("549300V1Q3OF7HOQTI13")


def test_cik_to_lei_resolves_via_lookup(spark, lookups_dir):
    cik_lei = spark.createDataFrame(
        [("0000123456", "549300V1Q3OF7HOQTI13")], ["cik", "lei"]
    )
    cik_lei.write.mode("overwrite").parquet(f"{lookups_dir}/cik_to_lei.parquet")

    df = spark.createDataFrame([("ACME", "0000123456", "US")], ["name", "cik_in", "country"])
    out = resolve_to_lei(df, ResolverInputs(name_col="name", cik_col="cik_in", country_col="country"))
    row = out.collect()[0]
    assert row["lei"] == "549300V1Q3OF7HOQTI13"
    assert row["resolution_method"] == "cik_to_lei"


def test_unresolved_falls_into_unresolved_uri(spark, lookups_dir):
    df = spark.createDataFrame([("UNKNOWNCO", None, "US")], ["name", "cik_in", "country"])
    out = resolve_to_lei(df, ResolverInputs(name_col="name", cik_col="cik_in", country_col="country"))
    row = out.collect()[0]
    assert row["lei"] is None
    assert "/unresolved/" in row["entity_uri"]
