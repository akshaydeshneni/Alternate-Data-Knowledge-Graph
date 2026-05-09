"""USAspending federal contract awards ingestion (CHIPS Act traceability).

Reads CSV exports from USAspending bulk download (FY contracts), filters to
NAICS codes that map to the semiconductor supply chain, and resolves the
recipient to an LEI via the standard fallback chain. Awards are then linked
to the issuer LegalEntity in the graph.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.common.iri import LEI_NS
from pipelines.common.lei_resolver import ResolverInputs, resolve_to_lei
from pipelines.common.neo4j_writer import write_nodes, write_relationships
from pipelines.common.shacl_gate import validate
from pipelines.common.spark_session import build_spark

UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
STAGED_DIR = "/opt/data/staged/usaspending"
ALT = "https://akshaydeshneni.github.io/altdata-kg/ontology#"
SEMI_NAICS = ["334413", "333242", "334412", "334418", "334419"]


def read_awards(spark: SparkSession, raw_glob: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(raw_glob)
    )


def cleanse(df: DataFrame) -> DataFrame:
    return (
        df.withColumnRenamed("naics_code", "naics")
          .withColumnRenamed("recipient_name", "name")
          .withColumnRenamed("recipient_uei", "uei")
          .withColumnRenamed("recipient_country_code", "country")
          .withColumnRenamed("award_id_piid", "award_id")
          .withColumnRenamed("total_obligated_amount", "totalObligated")
          .withColumnRenamed("period_of_performance_start_date", "periodOfPerformanceStart")
          .withColumnRenamed("product_or_service_code", "psc")
          .where(F.col("naics").isin(SEMI_NAICS))
          .where(F.col("totalObligated").cast("double") > 0)
          .withColumn("totalObligated", F.col("totalObligated").cast("decimal(20,2)"))
          .withColumn("periodOfPerformanceStart", F.to_date("periodOfPerformanceStart"))
          .where(F.col("periodOfPerformanceStart").isNotNull())
          .where(F.col("award_id").isNotNull())
          .dropDuplicates(["award_id"])
    )


def to_graph_rows(df: DataFrame) -> DataFrame:
    return df.select(
        F.concat(F.lit(f"{ALT}award/"), F.regexp_replace(F.col("award_id"), r"[^A-Za-z0-9._-]", "_")).alias("uri"),
        "naics", "psc", "totalObligated", "periodOfPerformanceStart",
        F.col("name").alias("recipientName"),
        F.col("entity_uri").alias("awardedToUri"),
        F.col("lei"),
    ).where(F.col("awardedToUri").isNotNull())


def filter_universe(spark: SparkSession, df: DataFrame) -> DataFrame:
    universe_lei = spark.read.parquet(UNIVERSE_PARQUET).select("lei").where(F.col("lei").isNotNull())
    return df.join(F.broadcast(universe_lei), on="lei", how="inner")


def run(
    spark: SparkSession,
    *,
    raw_glob: str,
    write_to_neo4j: bool = True,
    full_shacl: bool = False,
) -> int:
    raw = read_awards(spark, raw_glob)
    clean = cleanse(raw)
    resolved = resolve_to_lei(
        clean,
        ResolverInputs(name_col="name", uei_col="uei", country_col="country"),
    )
    rows = to_graph_rows(resolved)
    in_scope = filter_universe(spark, rows).cache()

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    in_scope.write.mode("overwrite").parquet(f"{STAGED_DIR}/awards.parquet")
    n = in_scope.count()
    print(f"[usaspending] staged {n} CHIPS-relevant awards")

    if n == 0:
        return 0

    gate = validate(
        in_scope,
        emitter="ContractAward",
        dataset="usaspending",
        sample_fraction=None, full_shacl=True,
        rejection_threshold=0.02,
    )
    print(f"[usaspending] SHACL gate: {gate.n_rejected}/{gate.n_total} rejected")

    if not write_to_neo4j:
        return gate.valid.count()

    write_nodes(
        gate.valid.select("uri", "naics", "psc", "totalObligated", "periodOfPerformanceStart"),
        labels=":ContractAward:Resource", keys="uri",
    )
    write_relationships(
        gate.valid.select("uri", "awardedToUri"),
        rel_type="AWARDED_TO",
        source_labels=":ContractAward:Resource", source_keys="uri:uri",
        target_labels=":LegalEntity:Resource", target_keys="awardedToUri:uri",
    )
    print(f"[usaspending] loaded {gate.valid.count()} awards + AWARDED_TO edges")
    return gate.valid.count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/usaspending/*.csv")
    parser.add_argument("--no-neo4j", action="store_true")
    parser.add_argument("--full-shacl", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-usaspending")
    run(spark, raw_glob=args.raw_glob,
        write_to_neo4j=not args.no_neo4j,
        full_shacl=args.full_shacl)


if __name__ == "__main__":
    main()
