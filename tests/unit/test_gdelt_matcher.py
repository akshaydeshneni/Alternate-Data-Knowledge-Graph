"""Validate the GDELT entity matcher uses word tokens, not naive substring."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Row

from pipelines.gdelt.ingest_gkg import _GENERIC_TOKENS, match_universe


def test_generic_tokens_strip_corp_suffixes():
    # Sanity: common corporate suffixes must be in the strip-list so a name
    # like "INTEL CORP" matches an article that just says "Intel".
    for suffix in ("CORP", "CORPORATION", "INC", "LTD", "LLC", "PLC"):
        assert suffix in _GENERIC_TOKENS


def test_match_universe_rejects_substring_collision(spark, tmp_path):
    """`Intel` must not match an article about 'INTELLIGENT MACHINES'."""
    universe_path = tmp_path / "universe.parquet"
    spark.createDataFrame([
        Row(lei="KU7180LFGXX0LKKBNZ06", legalName="INTEL CORP", ticker="INTC"),
    ]).write.mode("overwrite").parquet(str(universe_path))

    # Patch the module-level UNIVERSE_PARQUET so match_universe reads our fixture.
    import pipelines.gdelt.ingest_gkg as mod
    original = mod.UNIVERSE_PARQUET
    mod.UNIVERSE_PARQUET = str(universe_path)
    try:
        articles = spark.createDataFrame([
            Row(orgName="INTEL"),                 # exact mention - should match
            Row(orgName="INTEL CORP"),            # exact mention - should match
            Row(orgName="INTELLIGENT MACHINES"),  # substring collision - must NOT match
        ])
        out = match_universe(spark, articles).collect()
        leis = sorted(r["orgName"] for r in out)
        assert leis == ["INTEL", "INTEL CORP"]
    finally:
        mod.UNIVERSE_PARQUET = original


def test_match_universe_uses_ticker_token(spark, tmp_path):
    universe_path = tmp_path / "universe.parquet"
    spark.createDataFrame([
        Row(lei="549300JNGCC7B53NL658", legalName="NVIDIA CORPORATION", ticker="NVDA"),
    ]).write.mode("overwrite").parquet(str(universe_path))

    import pipelines.gdelt.ingest_gkg as mod
    original = mod.UNIVERSE_PARQUET
    mod.UNIVERSE_PARQUET = str(universe_path)
    try:
        articles = spark.createDataFrame([
            Row(orgName="NVDA EARNINGS BEAT"),
            Row(orgName="ANOTHER COMPANY"),
        ])
        out = match_universe(spark, articles).collect()
        org_names = sorted(r["orgName"] for r in out)
        assert org_names == ["NVDA EARNINGS BEAT"]
    finally:
        mod.UNIVERSE_PARQUET = original
