"""Build the semiconductor universe (~80 rows). Pure pandas — no Spark.

The seed is tiny so we read lei_l1.parquet directly with pyarrow/pandas, run
rapidfuzz in-process, write the universe parquet + cik_to_lei.parquet, then
load to Neo4j via the Python driver. Avoids spinning up a Spark JVM for
80 rows — keeps memory pressure low and is much faster end-to-end.
"""

from __future__ import annotations

import argparse
import csv
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import pandas as pd
from rapidfuzz import fuzz, process

from pipelines.common.iri import LEI_NS, unresolved_entity_uri

UNIVERSE_DIR = os.environ.get("ALTDATA_UNIVERSE_DIR", "/opt/data/staged/universe")
LOOKUPS_DIR = "/opt/data/staged/lookups"
SEED_PATH = "/opt/pipelines/universe/seed_semiconductors.csv"


@dataclass(frozen=True)
class SemiSeed:
    legalName: str
    ticker: str
    cik: Optional[str]
    country: str
    segment: str
    subsegment: Optional[str]


def load_seeds(path: str = SEED_PATH) -> list[SemiSeed]:
    seeds: list[SemiSeed] = []
    with open(path, newline="") as fh:
        for r in csv.DictReader(fh):
            seeds.append(SemiSeed(
                legalName=r["legalName"].strip(),
                ticker=r["ticker"].strip(),
                cik=(r["cik"].strip() or None),
                country=r["country"].strip().upper(),
                segment=r["segment"].strip(),
                subsegment=(r["subsegment"].strip() or None),
            ))
    return seeds


def _load_cik_to_lei() -> pd.DataFrame:
    path = f"{LOOKUPS_DIR}/cik_to_lei.parquet"
    if Path(path).exists():
        return pd.read_parquet(path)
    return pd.DataFrame(columns=["cik", "lei"])


def _load_ticker_to_cik() -> pd.DataFrame:
    path = f"{LOOKUPS_DIR}/ticker_to_cik.parquet"
    if Path(path).exists():
        return pd.read_parquet(path)
    return pd.DataFrame(columns=["ticker", "cik"])


def _load_lei_l1() -> pd.DataFrame:
    path = f"{LOOKUPS_DIR}/lei_l1.parquet"
    if not Path(path).exists():
        raise SystemExit(f"missing {path} - run gleif-lookup first")
    df = pd.read_parquet(path)
    df["country"] = df["country"].fillna("__").str.upper()
    df["legalName"] = df["legalName"].fillna("").str.upper()
    return df


def _resolve(seeds: list[SemiSeed]) -> pd.DataFrame:
    rows = pd.DataFrame([s.__dict__ for s in seeds])

    # Pad cik to 10 digits where present.
    rows["cik"] = rows["cik"].apply(lambda c: c.zfill(10) if c else None)

    rows["lei"] = None
    rows["resolution_method"] = None
    rows["resolution_confidence"] = None

    # Rung 1: ticker -> CIK -> LEI (CIK in seed is sometimes blank but ticker
    #         is reliable; we use SEC ticker_to_cik to backfill missing CIKs).
    t2c = _load_ticker_to_cik()
    if not t2c.empty:
        t2c = t2c[["ticker", "cik"]].drop_duplicates("ticker")
        rows = rows.merge(t2c.rename(columns={"cik": "_cik_from_ticker"}),
                          on="ticker", how="left")
        rows["cik"] = rows["cik"].fillna(rows["_cik_from_ticker"])
        rows = rows.drop(columns=["_cik_from_ticker"])

    # Rung 2: fuzzy name match against GLEIF L1 (the only universal source).
    pool = _load_lei_l1()
    pool_by_country = {c: g[["lei", "legalName"]].values.tolist()
                       for c, g in pool.groupby("country")}
    all_pool = pool[["lei", "legalName"]].values.tolist()

    leis: list[Optional[str]] = []
    methods: list[Optional[str]] = []
    confs: list[Optional[float]] = []
    for _, r in rows.iterrows():
        choices = pool_by_country.get((r["country"] or "__").upper(), all_pool)
        best = process.extractOne(
            (r["legalName"] or "").upper(),
            [c[1] for c in choices],
            scorer=fuzz.token_set_ratio, score_cutoff=88,
        )
        if best:
            _, score, idx = best
            leis.append(choices[idx][0])
            methods.append("fuzzy_name")
            confs.append(float(score) / 100.0)
        else:
            leis.append(None)
            methods.append(None)
            confs.append(None)
    rows["lei"] = leis
    rows["resolution_method"] = methods
    rows["resolution_confidence"] = confs

    rows["uri"] = rows.apply(
        lambda r: f"{LEI_NS}{r['lei']}" if r["lei"] else unresolved_entity_uri(r["legalName"]),
        axis=1,
    )
    return rows


def build(write_to_neo4j: bool = True) -> int:
    Path(UNIVERSE_DIR).mkdir(parents=True, exist_ok=True)
    Path(LOOKUPS_DIR).mkdir(parents=True, exist_ok=True)

    seeds = load_seeds()
    final = _resolve(seeds)

    # Stage the universe parquet.
    out_path = f"{UNIVERSE_DIR}/semiconductors.parquet"
    final.to_parquet(out_path, index=False)
    n = len(final)
    matched = int(final["lei"].notna().sum())
    print(f"[universe] wrote {n} semi rows ({matched} resolved to LEI) -> {out_path}")

    # Side effect: cik_to_lei.parquet for downstream pipelines.
    cik_lei = final.dropna(subset=["cik", "lei"])[["cik", "lei"]].drop_duplicates()
    cik_lei.to_parquet(f"{LOOKUPS_DIR}/cik_to_lei.parquet", index=False)
    print(f"[universe] wrote cik_to_lei.parquet ({len(cik_lei)} rows)")

    if write_to_neo4j and matched > 0:
        from neo4j import GraphDatabase
        rows = final.dropna(subset=["lei"]).to_dict(orient="records")
        # Replace pandas NaN with None for the driver.
        rows = [{k: (None if (isinstance(v, float) and pd.isna(v)) else v) for k, v in r.items()} for r in rows]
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
                    MERGE (n:LegalEntity:SemiconductorCompany:Resource {uri: row.uri})
                    SET n.lei                    = row.lei,
                        n.legalName              = row.legalName,
                        n.ticker                 = row.ticker,
                        n.country                = row.country,
                        n.segment                = row.segment,
                        n.subsegment             = row.subsegment,
                        n.resolution_method      = row.resolution_method,
                        n.resolution_confidence  = row.resolution_confidence
                    """,
                    rows=rows,
                )
        finally:
            drv.close()
        print(f"[universe] loaded {len(rows)} :SemiconductorCompany nodes into Neo4j")
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-neo4j", action="store_true", help="Skip Neo4j load (parquet only)")
    args = parser.parse_args(argv)
    build(write_to_neo4j=not args.no_neo4j)


if __name__ == "__main__":
    main()
