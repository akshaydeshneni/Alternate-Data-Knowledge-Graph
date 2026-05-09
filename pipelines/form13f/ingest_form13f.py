"""Form 13F-HR (institutional holdings) ingestion.

13F bodies expose ``infoTable.xml`` with one ``<infoTable>`` row per holding.
Pipeline:
  1. Read all infoTable XML files via spark-xml (with ``rowTag=infoTable``).
  2. Flatten the nested struct fields (``shrsOrPrnAmt.sshPrnamt`` etc.).
  3. Resolve CUSIP -> issuer LEI via ``data/staged/lookups/cusip_lookup.parquet``
     (POC users build this with OpenFIGI; the pipeline gracefully no-ops when
     the parquet is absent so a partial install still runs without errors).
  4. Filter to universe issuers and attach filer LEI from ``cik_to_lei.parquet``.
  5. Write :HOLDS edges from filer LEI -> issuer LEI.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipelines.common.iri import LEI_NS
from pipelines.common.neo4j_writer import write_relationships
from pipelines.common.spark_session import build_spark

UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
CUSIP_LOOKUP = "/opt/data/staged/lookups/cusip_lookup.parquet"
CIK_TO_LEI_LOOKUP = "/opt/data/staged/lookups/cik_to_lei.parquet"
STAGED_DIR = "/opt/data/staged/form13f"


def read_13f_xml(spark: SparkSession, raw_glob: str) -> DataFrame:
    return (
        spark.read.format("xml")
        .option("rowTag", "infoTable")
        .load(raw_glob)
        .withColumn("source_file", F.input_file_name())
    )


def explode_positions(df: DataFrame) -> DataFrame:
    """Flatten infoTable rows into columns we use downstream.

    spark-xml exposes nested elements as structs; ``F.col("a.b")`` accesses
    sub-fields directly without backticks.
    """
    return df.select(
        F.upper(F.trim(F.col("cusip"))).alias("cusip"),
        F.col("value").cast("decimal(20,2)").alias("value"),
        F.col("shrsOrPrnAmt.sshPrnamt").cast("decimal(20,2)").alias("shares"),
        F.col("shrsOrPrnAmt.sshPrnamtType").alias("sharesType"),
        F.col("nameOfIssuer").alias("issuerName"),
        F.col("titleOfClass").alias("securityClass"),
        "source_file",
    )


def _empty_lookup(spark: SparkSession, cols: dict[str, str]) -> DataFrame:
    return spark.createDataFrame(
        [], StructType([StructField(name, StringType(), True) for name in cols])
    )


def attach_filer_and_universe(spark: SparkSession, df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "filerCik",
        F.regexp_extract("source_file", r"form13f/([0-9]{1,10})/", 1),
    ).withColumn(
        "accession",
        F.regexp_extract("source_file", r"([0-9]{10}-[0-9]{2}-[0-9]{6})", 1),
    ).where(F.length("filerCik") > 0).where(F.length("accession") > 0) \
       .withColumn("filerCik", F.lpad("filerCik", 10, "0"))

    if Path(CUSIP_LOOKUP).exists():
        cusip_lookup = spark.read.parquet(CUSIP_LOOKUP) \
                            .select(F.upper(F.col("cusip")).alias("cusip"),
                                    F.col("lei").alias("issuerLei"))
    else:
        print(f"[form13f] no {CUSIP_LOOKUP} - install OpenFIGI lookup to enable issuer resolution")
        cusip_lookup = _empty_lookup(spark, {"cusip": "string", "issuerLei": "string"})

    universe_lei = (
        spark.read.parquet(UNIVERSE_PARQUET)
        .select(F.col("lei").alias("issuerLei"))
        .where(F.col("issuerLei").isNotNull())
    )

    return (
        df.join(F.broadcast(cusip_lookup), on="cusip", how="left")
          .join(F.broadcast(universe_lei), on="issuerLei", how="inner")
    )


def attach_filer_lei(spark: SparkSession, df: DataFrame) -> DataFrame:
    if Path(CIK_TO_LEI_LOOKUP).exists():
        cik_lei = (
            spark.read.parquet(CIK_TO_LEI_LOOKUP)
            .select(F.lpad("cik", 10, "0").alias("filerCik"),
                    F.col("lei").alias("filerLei"))
        )
        return df.join(F.broadcast(cik_lei), on="filerCik", how="left")
    print(f"[form13f] no {CIK_TO_LEI_LOOKUP} - filer LEIs will be null")
    return df.withColumn("filerLei", F.lit(None).cast("string"))


def to_graph_rows(df: DataFrame, *, as_of_date: str) -> DataFrame:
    return df.where(F.col("filerLei").isNotNull()).select(
        F.concat(F.lit(LEI_NS), F.col("filerLei")).alias("filerUri"),
        F.concat(F.lit(LEI_NS), F.col("issuerLei")).alias("issuerUri"),
        F.lit(as_of_date).cast("date").alias("asOfDate"),
        F.col("shares").alias("shares"),
        F.col("value").alias("marketValue"),
        F.col("accession"),
    ).dropDuplicates(["filerUri", "issuerUri", "asOfDate"])


def run(
    spark: SparkSession,
    *,
    raw_glob: str,
    as_of_date: str,
    write_to_neo4j: bool = True,
) -> int:
    raw = read_13f_xml(spark, raw_glob)
    exploded = explode_positions(raw)
    enriched = attach_filer_and_universe(spark, exploded)
    enriched = attach_filer_lei(spark, enriched)
    rows = to_graph_rows(enriched, as_of_date=as_of_date).cache()

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    rows.write.mode("overwrite").parquet(f"{STAGED_DIR}/holdings.parquet")
    n = rows.count()
    print(f"[form13f] staged {n} holdings (asOfDate={as_of_date})")

    if write_to_neo4j and n:
        write_relationships(
            rows,
            rel_type="HOLDS",
            source_labels=":LegalEntity:Resource",
            source_keys="filerUri:uri",
            target_labels=":LegalEntity:Resource",
            target_keys="issuerUri:uri",
            rel_properties="asOfDate,shares,marketValue,accession",
        )
        print(f"[form13f] loaded {n} HOLDS edges")
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/form13f/*/*/infoTable.xml")
    parser.add_argument("--as-of", required=True, help="As-of date for these 13F filings (YYYY-MM-DD)")
    parser.add_argument("--no-neo4j", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-form13f")
    run(spark, raw_glob=args.raw_glob, as_of_date=args.as_of, write_to_neo4j=not args.no_neo4j)


if __name__ == "__main__":
    main()
