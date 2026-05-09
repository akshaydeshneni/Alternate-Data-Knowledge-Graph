"""OpenSupplyHub facility ingestion.

Filters facility records to those whose contributors include a universe LEI
(name/ticker match) OR whose country is in the semiconductor manufacturing
heartland (TW, KR, CN, JP, US, DE, IL, SG, MY) AND whose name implies a semi
fab/assembly site. Writes :Facility nodes and :OPERATES edges from
LegalEntity to Facility.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.common.iri import LEI_NS
from pipelines.common.neo4j_writer import write_nodes, write_relationships
from pipelines.common.shacl_gate import validate
from pipelines.common.spark_session import build_spark

UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
STAGED_DIR = "/opt/data/staged/opensupplyhub"
ALT = "https://akshaydeshneni.github.io/altdata-kg/ontology#"

SEMI_HUB_COUNTRIES = ["TW", "KR", "CN", "JP", "US", "DE", "IL", "SG", "MY", "PH", "TH", "VN"]
SEMI_NAME_HINTS = ["SEMICONDUCTOR", "FAB", "FOUNDRY", "WAFER", "CHIP", "PACKAGING",
                   "ASSEMBLY", "TEST", "INTEGRATED CIRCUIT", "ELECTRONICS", "PCB"]


def read_facilities(spark: SparkSession, raw_glob: str) -> DataFrame:
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(raw_glob)
    )


def cleanse(df: DataFrame) -> DataFrame:
    rename = {
        "os_id": "osId",
        "facility_id": "osId",
        "name": "name",
        "country_code": "country",
        "lat": "lat",
        "lng": "lon",
        "longitude": "lon",
        "latitude": "lat",
        "contributors": "contributors",
        "contributor_name": "contributors",
    }
    out = df
    for src, dst in rename.items():
        if src in out.columns and dst not in out.columns:
            out = out.withColumnRenamed(src, dst)

    if "country" not in out.columns:
        return out.limit(0)
    return (
        out.withColumn("country", F.upper(F.trim(F.col("country"))))
           .withColumn("name", F.upper(F.trim(F.col("name"))))
           .withColumn("lat", F.col("lat").cast("double"))
           .withColumn("lon", F.col("lon").cast("double"))
           .where(F.col("osId").isNotNull())
           .where(F.col("country").rlike("^[A-Z]{2}$"))
           .dropDuplicates(["osId"])
    )


def filter_semi_relevant(df: DataFrame) -> DataFrame:
    name_hint = F.lit(False)
    for h in SEMI_NAME_HINTS:
        name_hint = name_hint | F.col("name").contains(h)
    return df.where((F.col("country").isin(SEMI_HUB_COUNTRIES)) & name_hint)


def attach_operator(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Match contributors / facility name against universe legalName + ticker.

    POC strategy: substring match against universe legalName tokens.
    """
    universe = (
        spark.read.parquet(UNIVERSE_PARQUET)
        .select("lei", F.upper(F.col("legalName")).alias("legalNameUpper"),
                F.upper(F.col("ticker")).alias("tickerUpper"))
        .where(F.col("lei").isNotNull())
        .collect()
    )
    pairs = [(r["lei"], r["legalNameUpper"], r["tickerUpper"]) for r in universe]
    bcast = spark.sparkContext.broadcast(pairs)

    @F.udf("string")
    def find_lei(name: str, contributors: str) -> str | None:
        haystack = " ".join([s for s in (name or "", contributors or "") if s]).upper()
        if not haystack:
            return None
        for lei, name_upper, ticker_upper in bcast.value:
            if name_upper and name_upper in haystack:
                return lei
            if ticker_upper and ticker_upper in haystack.split():
                return lei
        return None

    contrib_col = F.col("contributors") if "contributors" in df.columns else F.lit(None).cast("string")
    return df.withColumn("operatorLei", find_lei(F.col("name"), contrib_col))


def to_graph_rows(df: DataFrame) -> DataFrame:
    return df.select(
        F.concat(F.lit(f"{ALT}facility/"), F.col("osId")).alias("uri"),
        "osId", "name", "country", "lat", "lon",
        F.when(F.col("operatorLei").isNotNull(),
               F.concat(F.lit(LEI_NS), F.col("operatorLei"))).otherwise(F.lit(None)).alias("operatorUri"),
    )


def run(
    spark: SparkSession,
    *,
    raw_glob: str,
    write_to_neo4j: bool = True,
    full_shacl: bool = False,
) -> int:
    raw = read_facilities(spark, raw_glob)
    clean = cleanse(raw)
    semi = filter_semi_relevant(clean)
    enriched = attach_operator(spark, semi)
    rows = to_graph_rows(enriched).cache()

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    rows.write.mode("overwrite").parquet(f"{STAGED_DIR}/facilities.parquet")
    n = rows.count()
    print(f"[opensupplyhub] staged {n} facilities")

    if n == 0:
        return 0

    gate = validate(
        rows.select("uri", "osId", "name", "country", "lat", "lon"),
        emitter="Facility",
        dataset="opensupplyhub",
        sample_fraction=0.2 if not full_shacl else None,
        full_shacl=full_shacl, rejection_threshold=0.05,
    )
    print(f"[opensupplyhub] SHACL gate: {gate.n_rejected}/{gate.n_total} rejected")

    if not write_to_neo4j:
        return gate.valid.count()

    write_nodes(
        gate.valid.select("uri", "osId", "name", "country", "lat", "lon"),
        labels=":Facility:Resource", keys="uri",
    )

    operates = rows.where(F.col("operatorUri").isNotNull()).select("operatorUri", "uri")
    if operates.limit(1).count():
        write_relationships(
            operates,
            rel_type="OPERATES",
            source_labels=":LegalEntity:Resource", source_keys="operatorUri:uri",
            target_labels=":Facility:Resource", target_keys="uri:uri",
        )
    print(f"[opensupplyhub] loaded {gate.valid.count()} facilities + OPERATES edges")
    return gate.valid.count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/opensupplyhub/*.csv")
    parser.add_argument("--no-neo4j", action="store_true")
    parser.add_argument("--full-shacl", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-opensupplyhub")
    run(spark, raw_glob=args.raw_glob,
        write_to_neo4j=not args.no_neo4j,
        full_shacl=args.full_shacl)


if __name__ == "__main__":
    main()
