"""SEC Form 4 (insider transactions) ingestion.

Form 4 bodies are XBRL/XML; one filing contains a ``<reportingOwner>`` block,
an ``<issuer>`` block, and one or more ``<nonDerivativeTransaction>`` rows.
This pipeline reads pre-downloaded Form 4 XML files (per-accession), explodes
the transaction array, attaches the issuer LEI via the universe lookup, and
writes :InsiderTransaction nodes plus :BY_INSIDER / :OF_ISSUER edges.

Form 4 XML files are downloaded by ``scripts/download_form4.sh``, which
filters the EDGAR full-index for formType=4 within a recent window and pulls
only the bodies of universe-CIK issuers.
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
STAGED_DIR = "/opt/data/staged/form4"


def read_form4_xml(spark: SparkSession, raw_glob: str) -> DataFrame:
    return (
        spark.read.format("xml")
        .option("rowTag", "ownershipDocument")
        .option("attributePrefix", "_")
        .load(raw_glob)
    )


def explode_transactions(df: DataFrame) -> DataFrame:
    issuer_cik = F.col("issuer.issuerCik")
    issuer_name = F.col("issuer.issuerName")

    reporter = F.col("reportingOwner.reportingOwnerId")
    reporter_cik = reporter.getField("rptOwnerCik")
    reporter_name = reporter.getField("rptOwnerName")

    txns = F.explode_outer("nonDerivativeTable.nonDerivativeTransaction").alias("t")

    return (
        df.select(
            "_periodOfReport",
            issuer_cik.alias("issuerCik"),
            issuer_name.alias("issuerName"),
            reporter_cik.alias("reporterCik"),
            reporter_name.alias("reporterName"),
            "documentType",
            txns,
        )
        .where(F.col("documentType") == "4")
        .select(
            F.col("issuerCik"),
            F.col("issuerName"),
            F.col("reporterCik"),
            F.col("reporterName"),
            F.col("t.transactionDate.value").alias("transactionDate"),
            F.col("t.transactionCoding.transactionCode").alias("transactionCode"),
            F.col("t.transactionAmounts.transactionShares.value").cast("decimal(20,4)").alias("transactionShares"),
            F.col("t.transactionAmounts.transactionPricePerShare.value").cast("decimal(20,4)").alias("transactionPrice"),
            F.col("t.transactionAmounts.transactionAcquiredDisposedCode.value").alias("acquiredDisposed"),
            F.col("t.securityTitle.value").alias("securityTitle"),
        )
    )


def cleanse(df: DataFrame) -> DataFrame:
    return (
        df.where(F.col("transactionDate").isNotNull())
          .where(F.col("transactionShares").isNotNull())
          .withColumn("transactionDate", F.to_date("transactionDate"))
          .withColumn("issuerCik", F.lpad(F.col("issuerCik"), 10, "0"))
          .withColumn("reporterCik", F.lpad(F.col("reporterCik"), 10, "0"))
          .where(F.col("acquiredDisposed").isin("A", "D"))
    )


def attach_universe(spark: SparkSession, df: DataFrame) -> DataFrame:
    universe = (
        spark.read.parquet(UNIVERSE_PARQUET)
        .select("cik", "lei").where(F.col("cik").isNotNull())
        .withColumn("cik", F.lpad("cik", 10, "0"))
    )
    return df.join(F.broadcast(universe.withColumnRenamed("cik", "issuerCik")), on="issuerCik", how="inner")


def to_graph_rows(df: DataFrame) -> DataFrame:
    return df.withColumn("rowIdx", F.monotonically_increasing_id()) \
             .select(
                 F.concat(F.lit("https://akshaydeshneni.github.io/altdata-kg/ontology#insider-tx/"),
                          F.col("issuerCik"), F.lit("/"),
                          F.col("transactionDate").cast("string"), F.lit("/"),
                          F.col("rowIdx").cast("string")).alias("uri"),
                 "transactionDate", "transactionCode", "transactionShares",
                 "transactionPrice", "acquiredDisposed",
                 F.concat(F.lit(LEI_NS), F.col("lei")).alias("issuerUri"),
                 F.concat(F.lit("https://akshaydeshneni.github.io/altdata-kg/ontology#person/cik/"),
                          F.col("reporterCik")).alias("insiderUri"),
                 F.col("reporterName").alias("insiderName"),
                 F.col("reporterCik").alias("insiderCik"),
             )


def run(
    spark: SparkSession,
    *,
    raw_glob: str,
    write_to_neo4j: bool = True,
    full_shacl: bool = False,
) -> int:
    raw = read_form4_xml(spark, raw_glob)
    exploded = explode_transactions(raw)
    clean = cleanse(exploded)
    in_scope = attach_universe(spark, clean)
    rows = to_graph_rows(in_scope).cache()

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    rows.write.mode("overwrite").parquet(f"{STAGED_DIR}/insider_transactions.parquet")
    print(f"[form4] staged {rows.count()} insider transactions")

    gate = validate(
        rows,
        emitter="InsiderTransaction",
        dataset="form4",
        sample_fraction=None,
        full_shacl=full_shacl or True,
        rejection_threshold=0.02,
    )
    print(f"[form4] SHACL gate: {gate.n_rejected}/{gate.n_total} rejected")

    if not write_to_neo4j:
        return gate.valid.count()

    write_nodes(
        gate.valid.select("insiderUri", "insiderName", "insiderCik")
                  .withColumnRenamed("insiderUri", "uri")
                  .withColumnRenamed("insiderName", "legalName")
                  .withColumnRenamed("insiderCik", "cik")
                  .dropDuplicates(["uri"]),
        labels=":Party:Resource", keys="uri",
    )

    write_nodes(
        gate.valid.select(
            "uri", "transactionDate", "transactionCode", "transactionShares",
            "transactionPrice", "acquiredDisposed",
        ),
        labels=":InsiderTransaction:Resource", keys="uri",
    )

    write_relationships(
        gate.valid.select("uri", "insiderUri"),
        rel_type="BY_INSIDER",
        source_labels=":InsiderTransaction:Resource",
        source_keys="uri:uri",
        target_labels=":Party:Resource",
        target_keys="insiderUri:uri",
    )
    write_relationships(
        gate.valid.select("uri", "issuerUri"),
        rel_type="OF_ISSUER",
        source_labels=":InsiderTransaction:Resource",
        source_keys="uri:uri",
        target_labels=":LegalEntity:Resource",
        target_keys="issuerUri:uri",
    )
    print(f"[form4] loaded {gate.valid.count()} transactions + edges")
    return gate.valid.count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/form4/*.xml")
    parser.add_argument("--no-neo4j", action="store_true")
    parser.add_argument("--full-shacl", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-form4")
    run(spark, raw_glob=args.raw_glob,
        write_to_neo4j=not args.no_neo4j,
        full_shacl=args.full_shacl)


if __name__ == "__main__":
    main()
