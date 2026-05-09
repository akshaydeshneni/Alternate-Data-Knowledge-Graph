"""CLI dispatcher for all pipelines.

Usage:
    python -m pipelines.orchestrate --dataset gleif
    python -m pipelines.orchestrate --dataset universe
    python -m pipelines.orchestrate --validate-only
"""

from __future__ import annotations

import argparse
import sys

from pipelines.common.spark_session import build_spark


DATASETS = (
    "lookups", "gleif-lookup", "universe", "gleif", "edgar", "form4", "form13f",
    "gdelt", "usaspending", "opensupplyhub",
)


def run_dataset(name: str, *, write_to_neo4j: bool, full_shacl: bool) -> None:
    if name == "lookups":
        # Pulls SEC company_tickers.json into ticker_to_cik.parquet so the
        # resolver's ticker rung works. Other lookups (cusip, uei->lei) are
        # opt-in and built via pipelines.lookups.build_lookups CLI flags.
        from pipelines.lookups.build_lookups import build_ticker_to_cik
        build_ticker_to_cik()
        return

    if name == "gleif-lookup":
        # Phase 1 of GLEIF: build the full lei_l1.parquet lookup so the universe
        # builder's fuzzy-name resolver has something to match against. No graph touch.
        from pipelines.gleif.ingest_lei_l1 import build_lookup
        spark = build_spark("altdata-gleif-lookup")
        build_lookup(spark, raw_path="/opt/data/raw/gleif/lei2.csv")
        return

    if name == "universe":
        from pipelines.universe.build_universe import build
        # Universe build is pure pandas — no Spark needed.
        build(write_to_neo4j=write_to_neo4j)
        return

    if name == "gleif":
        # Phase 2: universe-filtered L1 graph load + L2 relationships.
        # L1 universe-filter is tiny (~50 rows) → pandas + Python driver.
        from pipelines.gleif.ingest_lei_l1 import load_universe_subset
        load_universe_subset(write_to_neo4j=write_to_neo4j)
        from pipelines.gleif.ingest_lei_l2 import run_pandas as run_l2
        run_l2(raw_path="/opt/data/raw/gleif/lei2-rr.csv",
               write_to_neo4j=write_to_neo4j)
        return

    if name == "edgar":
        from pipelines.edgar.ingest_filings import run
        run(raw_glob="/opt/data/raw/edgar/master/*.idx",
            write_to_neo4j_flag=write_to_neo4j)
        return

    if name == "form4":
        from pipelines.form4.ingest_form4 import run
        spark = build_spark("altdata-form4")
        run(spark, raw_glob="/opt/data/raw/form4/*.xml",
            write_to_neo4j=write_to_neo4j, full_shacl=full_shacl)
        return

    if name == "form13f":
        from pipelines.form13f.ingest_form13f import run
        spark = build_spark("altdata-form13f")
        run(spark, raw_glob="/opt/data/raw/form13f/*/*/infoTable.xml",
            as_of_date="2025-12-31", write_to_neo4j=write_to_neo4j)
        return

    if name == "gdelt":
        from pipelines.gdelt.ingest_gkg import run
        spark = build_spark("altdata-gdelt")
        run(spark, raw_glob="/opt/data/raw/gdelt/*.gkg.csv",
            write_to_neo4j=write_to_neo4j, full_shacl=full_shacl)
        return

    if name == "usaspending":
        from pipelines.usaspending.ingest_awards import run
        spark = build_spark("altdata-usaspending")
        run(spark, raw_glob="/opt/data/raw/usaspending/*.csv",
            write_to_neo4j=write_to_neo4j, full_shacl=full_shacl)
        return

    if name == "opensupplyhub":
        from pipelines.opensupplyhub.ingest_facilities import run
        spark = build_spark("altdata-opensupplyhub")
        run(spark, raw_glob="/opt/data/raw/opensupplyhub/*.csv",
            write_to_neo4j=write_to_neo4j, full_shacl=full_shacl)
        return

    raise SystemExit(f"unknown dataset: {name!r}")


def validate_only() -> None:
    """Re-run pyshacl on every staged parquet under data/staged/."""
    print("[validate] re-validation of staged parquet not yet implemented; "
          "use n10s.validation.shacl.validate() for graph-resident checks.")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Alt-Data KG pipeline orchestrator")
    parser.add_argument("--dataset", choices=DATASETS, help="Dataset to ingest")
    parser.add_argument("--no-neo4j", action="store_true", help="Skip Neo4j load (parquet only)")
    parser.add_argument("--full-shacl", action="store_true", help="Validate full input rather than sampling")
    parser.add_argument("--validate-only", action="store_true", help="Run validation pass without ingestion")
    args = parser.parse_args(argv)

    if args.validate_only:
        validate_only()
        return
    if not args.dataset:
        parser.error("--dataset is required unless --validate-only")
    run_dataset(args.dataset, write_to_neo4j=not args.no_neo4j, full_shacl=args.full_shacl)


if __name__ == "__main__":
    sys.exit(main() or 0)
