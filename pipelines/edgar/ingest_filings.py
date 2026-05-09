"""SEC EDGAR 10-K / 10-Q / 8-K filing headers ingestion.

Pure pandas + Python neo4j driver. Reads master.idx text files, filters to
universe CIKs and the three form types, writes :Filing nodes (subtyped) and
:FILED_BY edges to existing :LegalEntity nodes.
"""

from __future__ import annotations

import argparse
import glob
import os
import re
from pathlib import Path

import pandas as pd

UNIVERSE_PARQUET = "/opt/data/staged/universe/semiconductors.parquet"
STAGED_DIR = "/opt/data/staged/edgar"
ALT = "https://akshaydeshneni.github.io/altdata-kg/ontology#"
LEI_NS = "https://lei.info/"
FORM_TYPES = {"10-K", "10-K/A", "10-Q", "10-Q/A", "8-K", "8-K/A"}

ACCESSION_RE = re.compile(r"([0-9]{10}-[0-9]{2}-[0-9]{6})")


def read_master_idx(raw_glob: str) -> pd.DataFrame:
    rows: list[dict] = []
    for path in glob.glob(raw_glob):
        with open(path, encoding="latin-1") as fh:
            for line in fh:
                parts = line.rstrip("\n").split("|")
                if len(parts) != 5 or not parts[0].isdigit():
                    continue
                cik, company, form_type, filed_date, filename = parts
                if form_type not in FORM_TYPES:
                    continue
                rows.append({
                    "cik": cik.zfill(10),
                    "company": company,
                    "formType": form_type,
                    "filedDate": filed_date,
                    "filename": filename,
                })
    return pd.DataFrame(rows)


def cleanse(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df["accession"] = df["filename"].apply(
        lambda f: (m.group(1) if (m := ACCESSION_RE.search(f)) else None)
    )
    df = df.dropna(subset=["accession"]).drop_duplicates("accession")
    df["primaryDocUrl"] = "https://www.sec.gov/Archives/" + df["filename"].astype(str)
    df["filedDate"] = pd.to_datetime(df["filedDate"], errors="coerce").dt.strftime("%Y-%m-%d")
    return df


def attach_universe(df: pd.DataFrame) -> pd.DataFrame:
    universe = pd.read_parquet(UNIVERSE_PARQUET).dropna(subset=["cik", "lei"])
    universe = universe[["cik", "lei"]].drop_duplicates("cik")
    return df.merge(universe, on="cik", how="inner")


def to_graph_rows(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["uri"] = ALT + "filing/" + df["accession"]
    df["filerUri"] = LEI_NS + df["lei"]
    return df[["uri", "cik", "accession", "formType", "filedDate", "primaryDocUrl", "filerUri"]]


def write_to_neo4j(df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    from neo4j import GraphDatabase
    rows = df.to_dict(orient="records")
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
                MERGE (f:Filing:Resource {uri: row.uri})
                SET f.cik           = row.cik,
                    f.accession     = row.accession,
                    f.formType      = row.formType,
                    f.filedDate     = date(row.filedDate),
                    f.primaryDocUrl = row.primaryDocUrl
                FOREACH (_ IN CASE WHEN row.formType STARTS WITH '10-K' THEN [1] ELSE [] END | SET f:AnnualReport)
                FOREACH (_ IN CASE WHEN row.formType STARTS WITH '10-Q' THEN [1] ELSE [] END | SET f:QuarterlyReport)
                FOREACH (_ IN CASE WHEN row.formType STARTS WITH '8-K'  THEN [1] ELSE [] END | SET f:CurrentReport)
                WITH f, row
                MATCH (e:LegalEntity:Resource {uri: row.filerUri})
                MERGE (f)-[:FILED_BY]->(e)
                """,
                rows=rows,
            )
    finally:
        drv.close()
    return len(rows)


def run(*, raw_glob: str, write_to_neo4j_flag: bool = True) -> int:
    raw = read_master_idx(raw_glob)
    print(f"[edgar] read {len(raw)} matching rows from master.idx")
    clean = cleanse(raw)
    in_scope = attach_universe(clean)
    rows = to_graph_rows(in_scope)

    Path(STAGED_DIR).mkdir(parents=True, exist_ok=True)
    rows.to_parquet(f"{STAGED_DIR}/filings.parquet", index=False)
    print(f"[edgar] staged {len(rows)} universe-issuer filings")

    if not write_to_neo4j_flag:
        return len(rows)
    n = write_to_neo4j(rows)
    print(f"[edgar] loaded {n} filings + FILED_BY edges")
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-glob", default="/opt/data/raw/edgar/master/*.idx")
    parser.add_argument("--no-neo4j", action="store_true")
    args = parser.parse_args(argv)
    run(raw_glob=args.raw_glob, write_to_neo4j_flag=not args.no_neo4j)


if __name__ == "__main__":
    main()
