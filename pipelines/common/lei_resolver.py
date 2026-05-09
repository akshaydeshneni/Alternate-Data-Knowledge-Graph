"""Entity resolution to LEI.

The fallback chain runs Spark-side as a sequence of left joins against staged
lookup parquets, then a fuzzy name match for anything still unresolved. Output
columns added: ``entity_uri``, ``lei``, ``resolution_method``, ``resolution_confidence``.

Lookup parquets are produced by the orchestrator's ``universe`` step:
- ``data/staged/lookups/lei_l1.parquet``         (LEI -> legalName, country)
- ``data/staged/lookups/cik_to_lei.parquet``     (cik, lei)
- ``data/staged/lookups/ticker_to_cik.parquet``  (ticker, cik)
- ``data/staged/lookups/uei_to_lei.parquet``     (uei, lei)   [optional]
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from pipelines.common.iri import LEI_NS, unresolved_entity_uri

LOOKUPS_DIR = os.environ.get("ALTDATA_LOOKUPS_DIR", "/opt/data/staged/lookups")


@dataclass(frozen=True)
class ResolverInputs:
    name_col: str | None = "name"
    cik_col: str | None = None
    ticker_col: str | None = None
    uei_col: str | None = None
    lei_col: str | None = None
    country_col: str | None = None  # optional ISO-2 hint for fuzzy blocking


def _read_lookup(spark: SparkSession, name: str) -> DataFrame | None:
    path = f"{LOOKUPS_DIR}/{name}.parquet"
    try:
        return spark.read.parquet(path)
    except Exception:
        return None


def resolve_to_lei(df: DataFrame, inputs: ResolverInputs) -> DataFrame:
    """Add ``entity_uri``, ``lei``, ``resolution_method``, ``resolution_confidence`` columns.

    Each rung of the fallback chain only fires for rows where ``lei`` is still null.
    """
    spark = df.sparkSession

    out = df.withColumn("lei", F.lit(None).cast(StringType())) \
            .withColumn("resolution_method", F.lit(None).cast(StringType())) \
            .withColumn("resolution_confidence", F.lit(None).cast("double"))

    if inputs.lei_col:
        out = out.withColumn(
            "lei", F.when(F.col("lei").isNull() & F.col(inputs.lei_col).isNotNull(),
                          F.upper(F.trim(F.col(inputs.lei_col)))).otherwise(F.col("lei"))
        ).withColumn(
            "resolution_method",
            F.when(F.col("resolution_method").isNull() & F.col("lei").isNotNull(),
                   F.lit("direct_lei")).otherwise(F.col("resolution_method"))
        ).withColumn(
            "resolution_confidence",
            F.when(F.col("resolution_method") == "direct_lei", F.lit(1.0))
             .otherwise(F.col("resolution_confidence"))
        )

    if inputs.cik_col:
        cik_lei = _read_lookup(spark, "cik_to_lei")
        if cik_lei is not None:
            out = out.withColumn("_cik_norm", F.lpad(F.col(inputs.cik_col).cast("string"), 10, "0")) \
                     .join(cik_lei.select(F.col("cik").alias("_cik_norm"), F.col("lei").alias("_lei_via_cik")),
                           on="_cik_norm", how="left") \
                     .withColumn("lei", F.coalesce(F.col("lei"), F.col("_lei_via_cik"))) \
                     .withColumn("resolution_method",
                                 F.when(F.col("resolution_method").isNull() & F.col("_lei_via_cik").isNotNull(),
                                        F.lit("cik_to_lei")).otherwise(F.col("resolution_method"))) \
                     .withColumn("resolution_confidence",
                                 F.when(F.col("resolution_method") == "cik_to_lei", F.lit(0.99))
                                  .otherwise(F.col("resolution_confidence"))) \
                     .drop("_cik_norm", "_lei_via_cik")

    if inputs.ticker_col:
        ticker_cik = _read_lookup(spark, "ticker_to_cik")
        cik_lei = _read_lookup(spark, "cik_to_lei")
        if ticker_cik is not None and cik_lei is not None:
            tc = ticker_cik.select(F.upper(F.col("ticker")).alias("_t"), F.col("cik").alias("_cik"))
            cl = cik_lei.select(F.col("cik").alias("_cik"), F.col("lei").alias("_lei_via_t"))
            out = out.withColumn("_t", F.upper(F.col(inputs.ticker_col))) \
                     .join(tc, on="_t", how="left") \
                     .join(cl, on="_cik", how="left") \
                     .withColumn("lei", F.coalesce(F.col("lei"), F.col("_lei_via_t"))) \
                     .withColumn("resolution_method",
                                 F.when(F.col("resolution_method").isNull() & F.col("_lei_via_t").isNotNull(),
                                        F.lit("ticker_to_cik_to_lei")).otherwise(F.col("resolution_method"))) \
                     .withColumn("resolution_confidence",
                                 F.when(F.col("resolution_method") == "ticker_to_cik_to_lei", F.lit(0.97))
                                  .otherwise(F.col("resolution_confidence"))) \
                     .drop("_t", "_cik", "_lei_via_t")

    if inputs.uei_col:
        uei_lei = _read_lookup(spark, "uei_to_lei")
        if uei_lei is not None:
            ul = uei_lei.select(F.upper(F.col("uei")).alias("_uei"), F.col("lei").alias("_lei_via_uei"))
            out = out.withColumn("_uei", F.upper(F.col(inputs.uei_col))) \
                     .join(ul, on="_uei", how="left") \
                     .withColumn("lei", F.coalesce(F.col("lei"), F.col("_lei_via_uei"))) \
                     .withColumn("resolution_method",
                                 F.when(F.col("resolution_method").isNull() & F.col("_lei_via_uei").isNotNull(),
                                        F.lit("uei_to_lei")).otherwise(F.col("resolution_method"))) \
                     .withColumn("resolution_confidence",
                                 F.when(F.col("resolution_method") == "uei_to_lei", F.lit(0.95))
                                  .otherwise(F.col("resolution_confidence"))) \
                     .drop("_uei", "_lei_via_uei")

    if inputs.name_col:
        out = _fuzzy_name_match(out, inputs)
    else:
        out = out.withColumn(
            "_unresolved_uri",
            F.when(F.col("lei").isNull(), F.lit(None).cast(StringType())),
        )

    return out.withColumn("entity_uri", _entity_uri_expr())


def _entity_uri_expr():
    return F.when(F.col("lei").isNotNull(), F.concat(F.lit(LEI_NS), F.col("lei"))) \
            .otherwise(F.col("_unresolved_uri"))


def _fuzzy_name_match(df: DataFrame, inputs: ResolverInputs) -> DataFrame:
    """Best-effort name match using rapidfuzz.

    For small inputs (up to a few thousand rows -- the universe seed,
    USAspending semis-only) we collect to the driver and run rapidfuzz
    directly in pandas. This avoids the broadcast + pandas_udf round-trip
    which is fragile in local Spark mode and unnecessary at this scale.

    For larger inputs we fall back to the broadcast + pandas_udf path.
    """
    import pandas as pd
    from pyspark.sql.functions import pandas_udf
    from pyspark.sql.types import DoubleType, StructField, StructType

    spark = df.sparkSession
    lei_l1 = _read_lookup(spark, "lei_l1")
    if lei_l1 is None:
        return df.withColumn(
            "_unresolved_uri",
            F.when(F.col("lei").isNull(),
                   F.udf(lambda n: unresolved_entity_uri(n or "")) (F.col(inputs.name_col)))
        )

    # Driver-side path for small inputs (universe seed, USAspending awards).
    n_rows = df.count()
    if n_rows <= 5000:
        return _fuzzy_in_pandas(df, lei_l1, inputs)

    candidates_pdf = (
        lei_l1.select("lei", "legalName", F.coalesce(F.col("country"), F.lit("__")).alias("country"))
        .toPandas()
    )
    pool_by_country: dict[str, list[tuple[str, str]]] = {}
    for _, row in candidates_pdf.iterrows():
        pool_by_country.setdefault(row["country"], []).append((row["lei"], row["legalName"]))
    bcast = spark.sparkContext.broadcast(pool_by_country)

    schema = StructType([
        StructField("fuzzy_lei", StringType(), True),
        StructField("fuzzy_score", DoubleType(), True),
    ])

    def _fuzzy_impl(names, countries):
        from rapidfuzz import process, fuzz

        pool = bcast.value
        out_lei = []
        out_score = []
        for name, country in zip(names, countries):
            if not name:
                out_lei.append(None); out_score.append(None); continue
            choices = pool.get(country or "__", [])
            if not choices:
                choices = [c for sub in pool.values() for c in sub]
            best = process.extractOne(name, [c[1] for c in choices],
                                      scorer=fuzz.token_set_ratio, score_cutoff=92)
            if best is None:
                out_lei.append(None); out_score.append(None); continue
            _, score, idx = best
            out_lei.append(choices[idx][0])
            out_score.append(float(score) / 100.0)
        return pd.DataFrame({"fuzzy_lei": out_lei, "fuzzy_score": out_score})

    fuzzy = pandas_udf(_fuzzy_impl, returnType=schema)

    country_col = F.col(inputs.country_col) if inputs.country_col else F.lit("__")
    df2 = df.withColumn("_fuzzy", fuzzy(F.col(inputs.name_col), country_col)) \
            .withColumn("fuzzy_lei", F.col("_fuzzy.fuzzy_lei")) \
            .withColumn("fuzzy_score", F.col("_fuzzy.fuzzy_score")) \
            .drop("_fuzzy")

    df3 = df2.withColumn(
        "lei", F.coalesce(F.col("lei"), F.col("fuzzy_lei"))
    ).withColumn(
        "resolution_method",
        F.when(F.col("resolution_method").isNull() & F.col("fuzzy_lei").isNotNull(),
               F.lit("fuzzy_name")).otherwise(F.col("resolution_method"))
    ).withColumn(
        "resolution_confidence",
        F.when(F.col("resolution_method") == "fuzzy_name", F.col("fuzzy_score"))
         .otherwise(F.col("resolution_confidence"))
    ).drop("fuzzy_lei", "fuzzy_score")

    return df3.withColumn(
        "_unresolved_uri",
        F.when(F.col("lei").isNull(),
               F.udf(lambda n: unresolved_entity_uri(n or "")) (F.col(inputs.name_col)))
    )


def _fuzzy_in_pandas(df: DataFrame, lei_l1: DataFrame, inputs: ResolverInputs) -> DataFrame:
    """Driver-side fuzzy match — fast and simple for small inputs.

    Builds a country-prefixed candidate pool from lei_l1, runs rapidfuzz
    per row in the driver, then merges results back into a Spark DataFrame.
    """
    import pandas as pd
    from rapidfuzz import process, fuzz

    pdf = df.toPandas()
    name_col = inputs.name_col
    country_col = inputs.country_col

    # Need to fuzzy-resolve only rows where lei is still null.
    needs_match = pdf["lei"].isna()
    if not needs_match.any():
        return df.withColumn("_unresolved_uri", F.lit(None).cast(StringType()))

    # Build candidate pool grouped by country to keep per-row work small.
    pool_pdf = lei_l1.select("lei", "legalName", "country").toPandas()
    pool_pdf["country"] = pool_pdf["country"].fillna("__").str.upper()
    pool_pdf["legalName"] = pool_pdf["legalName"].fillna("").str.upper()
    pool_by_country = {c: g[["lei", "legalName"]].values.tolist()
                       for c, g in pool_pdf.groupby("country")}
    all_pool = pool_pdf[["lei", "legalName"]].values.tolist()

    fuzzy_lei = []
    fuzzy_score = []
    for _, row in pdf.iterrows():
        if not pd.isna(row["lei"]):
            fuzzy_lei.append(None); fuzzy_score.append(None); continue
        name = row.get(name_col)
        if not name:
            fuzzy_lei.append(None); fuzzy_score.append(None); continue
        country = (row.get(country_col) or "__").upper() if country_col else "__"
        choices = pool_by_country.get(country, all_pool)
        best = process.extractOne(name.upper(), [c[1] for c in choices],
                                  scorer=fuzz.token_set_ratio, score_cutoff=92)
        if best is None:
            fuzzy_lei.append(None); fuzzy_score.append(None)
        else:
            _, score, idx = best
            fuzzy_lei.append(choices[idx][0])
            fuzzy_score.append(float(score) / 100.0)

    pdf["fuzzy_lei"] = fuzzy_lei
    pdf["fuzzy_score"] = fuzzy_score
    pdf["lei"] = pdf["lei"].fillna(pdf["fuzzy_lei"])
    pdf.loc[pdf["resolution_method"].isna() & pdf["fuzzy_lei"].notna(), "resolution_method"] = "fuzzy_name"
    pdf.loc[pdf["resolution_method"] == "fuzzy_name", "resolution_confidence"] = pdf["fuzzy_score"]
    pdf["_unresolved_uri"] = pdf.apply(
        lambda r: unresolved_entity_uri(str(r.get(name_col) or "")) if pd.isna(r["lei"]) else None,
        axis=1,
    )
    pdf = pdf.drop(columns=["fuzzy_lei", "fuzzy_score"])

    return df.sparkSession.createDataFrame(pdf)


__all__ = ["ResolverInputs", "resolve_to_lei"]
