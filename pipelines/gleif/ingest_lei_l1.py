"""GLEIF Level 1 ingestion split into two phases.

Phase 1 - lookup build (`build_lookup`):
  Spark reads GLEIF L1 raw CSV (~3M rows), cleanses, writes the lookup parquet
  ``data/staged/lookups/lei_l1.parquet``. Universe build depends on this.

Phase 2 - universe-filtered graph load (`load_universe_subset`):
  pandas reads the lookup parquet + universe parquet, filters to in-scope
  LEIs (~50 rows), loads :LegalEntity nodes via Python neo4j driver.
  Avoids Spark + connector OOM for tiny final volumes.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.common.iri import LEI_NS
from pipelines.common.spark_session import build_spark

LOOKUPS_DIR = "/opt/data/staged/lookups"
STAGED_DIR = "/opt/data/staged/gleif"
UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
LEI_REGEX = r"^[A-Z0-9]{18}[0-9]{2}$"
L1_LOOKUP_PATH = f"{LOOKUPS_DIR}/lei_l1.parquet"


def read_lei_l1(spark: SparkSession, raw_path: str) -> DataFrame:
    df = (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(raw_path)
    )
    select_cols = {
        "LEI": "lei",
        "Entity.LegalName": "legalName",
        "Entity.LegalAddress.Country": "country",
        "Entity.LegalJurisdiction": "jurisdiction",
        "Entity.EntityStatus": "status",
        "Registration.RegistrationStatus": "registrationStatus",
    }
    available = {c.lower(): c for c in df.columns}
    projected = []
    for src, dst in select_cols.items():
        if src in df.columns:
            projected.append(F.col(f"`{src}`").alias(dst))
        elif src.lower() in available:
            projected.append(F.col(f"`{available[src.lower()]}`").alias(dst))
        else:
            projected.append(F.lit(None).cast("string").alias(dst))
    return df.select(*projected)


def cleanse(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("lei", F.upper(F.trim(F.col("lei"))))
          .withColumn("country", F.upper(F.trim(F.col("country"))))
          .where(F.col("lei").rlike(LEI_REGEX))
          .where(F.col("legalName").isNotNull())
          .dropDuplicates(["lei"])
    )


def build_lookup(spark: SparkSession, raw_path: str) -> int:
    raw = read_lei_l1(spark, raw_path)
    clean = cleanse(raw)
    Path(LOOKUPS_DIR).mkdir(parents=True, exist_ok=True)
    clean.select("lei", "legalName", "country", "jurisdiction").write.mode("overwrite") \
         .parquet(L1_LOOKUP_PATH)
    n = clean.count()
    print(f"[gleif-l1] lookup parquet written: {n} rows -> {L1_LOOKUP_PATH}")
    return n


def load_universe_subset(write_to_neo4j: bool = True) -> int:
    """Pandas + Python driver path. Loads ~50 :LegalEntity nodes."""
    if not Path(L1_LOOKUP_PATH).exists():
        raise SystemExit(f"missing {L1_LOOKUP_PATH}; run gleif-lookup first")
    if not Path(UNIVERSE_PARQUET).exists():
        raise SystemExit(f"missing {UNIVERSE_PARQUET}; run universe first")

    universe = pd.read_parquet(UNIVERSE_PARQUET)[["lei"]].dropna()
    lookup = pd.read_parquet(L1_LOOKUP_PATH)
    in_scope = lookup.merge(universe, on="lei", how="inner")

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    nodes_path = f"{STAGED_DIR}/lei_l1_universe.parquet"
    in_scope.to_parquet(nodes_path, index=False)
    print(f"[gleif-l1] in-universe rows staged at {nodes_path} ({len(in_scope)} rows)")

    if not write_to_neo4j:
        return len(in_scope)

    from neo4j import GraphDatabase
    rows = in_scope.to_dict(orient="records")
    drv = GraphDatabase.driver(
        os.environ.get("NEO4J_URI", "bolt://neo4j:7687"),
        auth=(os.environ.get("NEO4J_USER", "neo4j"),
              os.environ.get("NEO4J_PASSWORD", "changeme")),
    )
    try:
        with drv.session() as session:
            session.run(
                """
                UNWIND $rows AS row
                MERGE (n:LegalEntity:Resource {uri: 'https://lei.info/' + row.lei})
                SET n.lei          = row.lei,
                    n.legalName    = coalesce(n.legalName, row.legalName),
                    n.country      = coalesce(n.country, row.country),
                    n.jurisdiction = coalesce(n.jurisdiction, row.jurisdiction)
                """,
                rows=rows,
            )
    finally:
        drv.close()
    print(f"[gleif-l1] loaded {len(rows)} :LegalEntity nodes")
    return len(rows)


def run(
    spark: SparkSession,
    *,
    raw_path: str,
    write_to_neo4j: bool = True,
    full_shacl: bool = False,
    lookup_only: bool = False,
) -> int:
    if raw_path and not Path(L1_LOOKUP_PATH).exists():
        build_lookup(spark, raw_path)
    if lookup_only:
        return -1
    return load_universe_subset(write_to_neo4j=write_to_neo4j)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-path", default="/opt/data/raw/gleif/lei2.csv")
    parser.add_argument("--no-neo4j", action="store_true")
    parser.add_argument("--lookup-only", action="store_true")
    args = parser.parse_args(argv)

    if args.lookup_only:
        spark = build_spark("altdata-gleif-l1")
        build_lookup(spark, args.raw_path)
    else:
        load_universe_subset(write_to_neo4j=not args.no_neo4j)


if __name__ == "__main__":
    main()
