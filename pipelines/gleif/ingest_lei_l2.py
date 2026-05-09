"""GLEIF Level 2 (relationship) ingestion: parent / ultimate-parent edges.

Filtered to relationships that touch a universe-member LEI on at least one side,
plus their direct parents one hop out (so capital-structure rollups in the demo
queries can resolve).
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.common.iri import LEI_NS
from pipelines.common.neo4j_writer import write_relationships
from pipelines.common.spark_session import build_spark

UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
STAGED_DIR = "/opt/data/staged/gleif"


def read_lei_l2(spark: SparkSession, raw_path: str) -> DataFrame:
    df = (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(raw_path)
    )
    rename = {
        "Relationship.StartNode.NodeID": "startLei",
        "Relationship.EndNode.NodeID": "endLei",
        "Relationship.RelationshipType": "relationshipType",
        "Relationship.RelationshipStatus": "relationshipStatus",
        "Relationship.RelationshipPeriods.RelationshipPeriod.StartDate": "startDate",
    }
    out = df
    for src, dst in rename.items():
        if src in df.columns:
            out = out.withColumnRenamed(src, dst)
    return out.select(
        *[c for c in ["startLei", "endLei", "relationshipType",
                       "relationshipStatus", "startDate"] if c in out.columns]
    )


def run(spark: SparkSession, *, raw_path: str, write_to_neo4j: bool = True) -> int:
    raw = read_lei_l2(spark, raw_path)
    universe_lei = (
        spark.read.parquet(UNIVERSE_PARQUET)
        .select("lei").where(F.col("lei").isNotNull())
    )

    bcast = F.broadcast(universe_lei.select(F.col("lei").alias("u_lei")))
    on_start = raw.join(bcast, raw.startLei == bcast.u_lei).drop("u_lei")
    on_end = raw.join(bcast, raw.endLei == bcast.u_lei).drop("u_lei")
    edges = on_start.unionByName(on_end).dropDuplicates(["startLei", "endLei", "relationshipType"])

    out_df = edges.select(
        F.concat(F.lit(LEI_NS), F.col("startLei")).alias("childUri"),
        F.concat(F.lit(LEI_NS), F.col("endLei")).alias("parentUri"),
        F.col("relationshipType").alias("type"),
        F.col("relationshipStatus").alias("status"),
        F.col("startDate"),
    )
    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    out_path = f"{STAGED_DIR}/lei_l2_universe.parquet"
    out_df.write.mode("overwrite").parquet(out_path)
    n = out_df.count()
    print(f"[gleif-l2] staged {n} parent edges at {out_path}")

    if write_to_neo4j and n:
        write_relationships(
            out_df,
            rel_type="HAS_PARENT",
            source_labels=":LegalEntity:Resource",
            source_keys="childUri:uri",
            target_labels=":LegalEntity:Resource",
            target_keys="parentUri:uri",
            rel_properties="type,status,startDate",
        )
        print(f"[gleif-l2] loaded {n} HAS_PARENT relationships")
    return n


def run_pandas(*, raw_path: str, write_to_neo4j: bool = True) -> int:
    """Pandas + Python driver path. Loads ~hundreds of :HAS_PARENT edges."""
    import os
    import pandas as pd
    from neo4j import GraphDatabase

    universe = pd.read_parquet(UNIVERSE_PARQUET)[["lei"]].dropna()
    universe_set = set(universe["lei"].tolist())

    raw = pd.read_csv(
        raw_path,
        usecols=lambda c: any(k in c for k in [
            "Relationship.StartNode.NodeID",
            "Relationship.EndNode.NodeID",
            "Relationship.RelationshipType",
            "Relationship.RelationshipStatus",
            "Relationship.RelationshipPeriods.RelationshipPeriod.StartDate",
        ]),
        dtype=str,
    )
    raw = raw.rename(columns={
        "Relationship.StartNode.NodeID":   "startLei",
        "Relationship.EndNode.NodeID":     "endLei",
        "Relationship.RelationshipType":   "type",
        "Relationship.RelationshipStatus": "status",
    })
    # Filter to edges where at least one side is in the universe.
    in_scope = raw[raw["startLei"].isin(universe_set) | raw["endLei"].isin(universe_set)] \
        .drop_duplicates(["startLei", "endLei", "type"])

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    out_path = f"{STAGED_DIR}/lei_l2_universe.parquet"
    in_scope.to_parquet(out_path, index=False)
    n = len(in_scope)
    print(f"[gleif-l2] staged {n} parent edges at {out_path}")

    if not write_to_neo4j or n == 0:
        return n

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
                MERGE (child:LegalEntity:Resource {uri: 'https://lei.info/' + row.startLei})
                ON CREATE SET child.lei = row.startLei
                MERGE (parent:LegalEntity:Resource {uri: 'https://lei.info/' + row.endLei})
                ON CREATE SET parent.lei = row.endLei
                MERGE (child)-[r:HAS_PARENT {type: row.type}]->(parent)
                SET r.status = row.status
                """,
                rows=rows,
            )
    finally:
        drv.close()
    print(f"[gleif-l2] loaded {n} HAS_PARENT relationships")
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-path", default="/opt/data/raw/gleif/lei2-rr.csv")
    parser.add_argument("--no-neo4j", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-gleif-l2")
    run(spark, raw_path=args.raw_path, write_to_neo4j=not args.no_neo4j)


if __name__ == "__main__":
    main()
