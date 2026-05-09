"""GDELT 2.0 GKG ingestion.

GDELT GKG files are tab-delimited and emit one row per article. Each row carries
a ``V2Organizations`` field as a semicolon-separated list of "name,offset" pairs
and a ``V2Tone`` field whose first comma-separated value is the document tone
in the range -100..+100.

This pipeline:
  1. Reads all .gkg.csv files in the raw window with a declared schema.
  2. Explodes V2Organizations and matches each org name (rapidfuzz) against
     the universe legalName + ticker pool.
  3. Writes :NewsArticle nodes + :MENTIONS edges (deduped),
     and a :SentimentSignal node per (LegalEntity, asOfDate) holding the daily
     average tone (so the graph is bounded regardless of news volume).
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
STAGED_DIR = "/opt/data/staged/gdelt"
ALT = "https://akshaydeshneni.github.io/altdata-kg/ontology#"

# GKG 2.1 column order (subset; we only project what we use).
# Full schema: http://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_CodeBook-V2.1.pdf
GKG_COLS = [
    "GKGRECORDID", "DATE", "SourceCollectionIdentifier", "SourceCommonName", "DocumentIdentifier",
    "Counts", "V2Counts", "Themes", "V2Themes", "Locations", "V2Locations",
    "Persons", "V2Persons", "Organizations", "V2Organizations",
    "V2Tone", "Dates", "GCAM", "SharingImage", "RelatedImages",
    "SocialImageEmbeds", "SocialVideoEmbeds", "Quotations", "AllNames", "Amounts",
    "TranslationInfo", "Extras",
]


def read_gkg(spark: SparkSession, raw_glob: str) -> DataFrame:
    raw = (
        spark.read.option("sep", "\t")
        .option("header", False)
        .option("multiLine", False)
        .csv(raw_glob)
    )
    while raw.columns and len(raw.columns) > len(GKG_COLS):
        raw = raw.drop(raw.columns[-1])
    n_have = len(raw.columns)
    pairs = list(zip(raw.columns, GKG_COLS[:n_have]))
    out = raw
    for src, dst in pairs:
        out = out.withColumnRenamed(src, dst)
    return out.select(*GKG_COLS[:n_have])


def to_articles(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("GKGRECORDID").alias("gkgRecordId"),
        F.to_timestamp(F.col("DATE"), "yyyyMMddHHmmss").alias("publishedAt"),
        F.col("DocumentIdentifier").alias("sourceUrl"),
        F.col("V2Organizations").alias("orgs"),
        F.split(F.col("V2Tone"), ",").getItem(0).cast("double").alias("tone"),
    ).where(F.col("publishedAt").isNotNull()).where(F.col("sourceUrl").isNotNull())


def explode_orgs(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("org_pair", F.explode(F.split(F.col("orgs"), ";")))
          .withColumn("orgName", F.split(F.col("org_pair"), ",").getItem(0))
          .withColumn("orgName", F.upper(F.trim(F.col("orgName"))))
          .where(F.length(F.col("orgName")) >= 3)
          .drop("orgs", "org_pair")
    )


_GENERIC_TOKENS = frozenset({
    "CORP", "CORPORATION", "INC", "INCORPORATED", "LTD", "LIMITED", "LLC",
    "PLC", "AG", "NV", "SA", "SE", "OY", "AB", "CO", "COMPANY",
    "GROUP", "HOLDING", "HOLDINGS", "TECHNOLOGIES", "TECHNOLOGY", "TECH",
    "INTERNATIONAL", "INTL", "GLOBAL", "WORLDWIDE", "INDUSTRIES", "INDUSTRY",
    "SOLUTIONS", "SYSTEMS", "ELECTRONICS", "SEMICONDUCTOR",
    "THE", "AND", "OF",
})


def match_universe(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Match exploded org names to the universe via word-token matching.

    Tokenizes both the article-mentioned org name and each universe legalName,
    drops generic corporate suffixes (CORP / INC / LTD / TECHNOLOGIES / ...),
    and treats it as a match when every remaining ``key_token`` from a universe
    name appears in the article-mentioned org. This avoids "INTEL" matching
    "INTELLIGENT MACHINES" while still catching "INTEL CORP" mentions written
    as "Intel Corporation" or just "Intel".
    """
    universe = (
        spark.read.parquet(UNIVERSE_PARQUET)
        .select("lei", "legalName", "ticker")
        .where(F.col("lei").isNotNull())
        .collect()
    )

    pairs = []
    for r in universe:
        if not r["legalName"]:
            continue
        name_tokens = {t for t in r["legalName"].upper().split() if t and t not in _GENERIC_TOKENS}
        ticker = (r["ticker"] or "").upper().strip()
        if name_tokens or ticker:
            pairs.append((r["lei"], frozenset(name_tokens), ticker))
    bcast = spark.sparkContext.broadcast(pairs)

    @F.udf("string")
    def match_lei(org_upper: str) -> str | None:
        import re
        if not org_upper:
            return None
        org_tokens = set(re.findall(r"[A-Z0-9]+", org_upper))
        if not org_tokens:
            return None
        for lei, key_tokens, ticker in bcast.value:
            if key_tokens and key_tokens.issubset(org_tokens):
                return lei
            if ticker and ticker in org_tokens:
                return lei
        return None

    return df.withColumn("lei", match_lei(F.col("orgName"))) \
             .where(F.col("lei").isNotNull())


def to_article_nodes(df: DataFrame) -> DataFrame:
    return df.select(
        F.concat(F.lit(f"{ALT}news/"), F.col("gkgRecordId")).alias("uri"),
        "gkgRecordId",
        F.col("sourceUrl").alias("sourceUrl"),
        "publishedAt",
        "tone",
    ).dropDuplicates(["uri"])


def to_mentions(df: DataFrame) -> DataFrame:
    return df.select(
        F.concat(F.lit(f"{ALT}news/"), F.col("gkgRecordId")).alias("articleUri"),
        F.concat(F.lit(LEI_NS), F.col("lei")).alias("entityUri"),
    ).dropDuplicates()


def to_sentiment_signals(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("asOfDate", F.to_date("publishedAt"))
          .groupBy("lei", "asOfDate")
          .agg(F.avg("tone").alias("tone"), F.count("*").alias("mentionCount"))
          .select(
              F.concat(F.lit(f"{ALT}sentiment/"),
                       F.col("lei"), F.lit("/"),
                       F.col("asOfDate").cast("string")).alias("uri"),
              "asOfDate", "tone", "mentionCount",
              F.concat(F.lit(LEI_NS), F.col("lei")).alias("aboutUri"),
              F.when(F.col("tone") > 1.5, F.lit("positive"))
               .when(F.col("tone") < -1.5, F.lit("negative"))
               .otherwise(F.lit("neutral")).alias("polarity"),
          )
    )


def run(
    spark: SparkSession,
    *,
    raw_glob: str,
    write_to_neo4j: bool = True,
    full_shacl: bool = False,
) -> int:
    raw = read_gkg(spark, raw_glob)
    articles = to_articles(raw)
    exploded = explode_orgs(articles)
    matched = match_universe(spark, exploded).cache()

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)

    article_nodes = to_article_nodes(matched)
    mentions = to_mentions(matched)
    signals = to_sentiment_signals(matched)

    article_nodes.write.mode("overwrite").parquet(f"{STAGED_DIR}/articles.parquet")
    mentions.write.mode("overwrite").parquet(f"{STAGED_DIR}/mentions.parquet")
    signals.write.mode("overwrite").parquet(f"{STAGED_DIR}/sentiment_signals.parquet")

    print(f"[gdelt] articles={article_nodes.count()} mentions={mentions.count()} signals={signals.count()}")

    article_gate = validate(
        article_nodes, emitter="NewsArticle", dataset="gdelt_articles",
        sample_fraction=0.1 if not full_shacl else None,
        full_shacl=full_shacl, rejection_threshold=0.05,
    )
    signal_gate = validate(
        signals, emitter="SentimentSignal", dataset="gdelt_signals",
        sample_fraction=None, full_shacl=True, rejection_threshold=0.0,
    )

    if not write_to_neo4j:
        return article_gate.valid.count()

    write_nodes(
        article_gate.valid.select("uri", "gkgRecordId", "sourceUrl", "publishedAt", "tone"),
        labels=":NewsArticle:Resource", keys="uri",
    )
    write_relationships(
        mentions,
        rel_type="MENTIONS",
        source_labels=":NewsArticle:Resource", source_keys="articleUri:uri",
        target_labels=":LegalEntity:Resource", target_keys="entityUri:uri",
    )
    write_nodes(
        signal_gate.valid.select("uri", "asOfDate", "tone", "polarity", "mentionCount"),
        labels=":SentimentSignal:Signal:Resource", keys="uri",
    )
    write_relationships(
        signal_gate.valid.select("uri", "aboutUri"),
        rel_type="ABOUT",
        source_labels=":SentimentSignal:Resource", source_keys="uri:uri",
        target_labels=":LegalEntity:Resource", target_keys="aboutUri:uri",
    )
    print(f"[gdelt] loaded articles + mentions + sentiment signals")
    return article_gate.valid.count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/gdelt/*.gkg.csv")
    parser.add_argument("--no-neo4j", action="store_true")
    parser.add_argument("--full-shacl", action="store_true")
    args = parser.parse_args(argv)

    spark = build_spark("altdata-gdelt")
    run(spark, raw_glob=args.raw_glob,
        write_to_neo4j=not args.no_neo4j,
        full_shacl=args.full_shacl)


if __name__ == "__main__":
    main()
