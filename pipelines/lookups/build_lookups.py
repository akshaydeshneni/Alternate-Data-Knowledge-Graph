"""Lookup-parquet builders (ticker_to_cik, cusip_lookup).

ticker_to_cik
    Pulled from SEC's ``company_tickers.json`` - one row per public issuer
    with (ticker, cik). Used by ``lei_resolver`` ticker rung.

cusip_lookup
    Built from OpenFIGI's ``mapping`` endpoint. Requires an ``OPENFIGI_API_KEY``
    for the higher rate limit (250 req/min vs. 25). The 13F pipeline reads the
    resulting parquet and gracefully no-ops when missing - so the rest of the
    POC runs even without OpenFIGI access.

cik_to_lei
    Side-effect of ``pipelines.universe.build_universe.build`` - this module
    does not produce it. Append additional CIK->LEI rows manually if you want
    to resolve filer LEIs for institutional 13F holders that aren't in the
    universe seed.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path
from typing import Iterable

import pandas as pd
import requests

LOOKUPS_DIR = Path(os.environ.get("ALTDATA_LOOKUPS_DIR", "/opt/data/staged/lookups"))
SEC_USER_AGENT = os.environ.get("SEC_USER_AGENT", "altdata-kg researcher@example.com")


def build_ticker_to_cik() -> int:
    LOOKUPS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LOOKUPS_DIR / "ticker_to_cik.parquet"

    url = "https://www.sec.gov/files/company_tickers.json"
    resp = requests.get(url, headers={"User-Agent": SEC_USER_AGENT}, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    records = []
    for v in payload.values():
        ticker = (v.get("ticker") or "").upper().strip()
        cik = v.get("cik_str")
        title = v.get("title") or ""
        if not ticker or cik is None:
            continue
        records.append({
            "ticker": ticker,
            "cik": str(cik).zfill(10),
            "title": title,
        })
    df = pd.DataFrame.from_records(records).drop_duplicates("ticker")
    df.to_parquet(out_path, index=False)
    print(f"[lookups] wrote {len(df)} ticker->cik rows to {out_path}")
    return len(df)


def build_cusip_lookup_from_csv(csv_path: str) -> int:
    """Convert a user-supplied CSV (cusip,lei) to parquet.

    Useful when you've already produced a CUSIP->LEI mapping via OpenFIGI or
    another data source and just want to wire it into the pipeline.
    """
    LOOKUPS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LOOKUPS_DIR / "cusip_lookup.parquet"

    df = pd.read_csv(csv_path)
    df.columns = [c.lower().strip() for c in df.columns]
    if "cusip" not in df.columns or "lei" not in df.columns:
        raise SystemExit("CSV must have columns 'cusip' and 'lei' (other columns ignored)")
    df["cusip"] = df["cusip"].astype(str).str.upper().str.strip()
    df["lei"] = df["lei"].astype(str).str.upper().str.strip()
    df = df[df["lei"].str.match(r"^[A-Z0-9]{18}[0-9]{2}$")]
    df = df.drop_duplicates("cusip")
    df.to_parquet(out_path, index=False)
    print(f"[lookups] wrote {len(df)} cusip->lei rows to {out_path}")
    return len(df)


def build_cusip_lookup_via_openfigi(cusips: Iterable[str]) -> int:
    """Resolve a small set of CUSIPs to LEIs using OpenFIGI.

    Args:
        cusips: iterable of CUSIPs (8 or 9 chars). Up to 100 per request.

    Set ``OPENFIGI_API_KEY`` env var for the 250 req/min tier; without it the
    public tier is 25 req/min so this hand-rate-limits to 1 request / 2.5s.
    """
    LOOKUPS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LOOKUPS_DIR / "cusip_lookup.parquet"

    cusips = [c.strip().upper() for c in cusips if c]
    cusips = list(dict.fromkeys(cusips))  # dedup, preserve order
    if not cusips:
        return 0

    api = "https://api.openfigi.com/v3/mapping"
    headers = {"Content-Type": "application/json"}
    api_key = os.environ.get("OPENFIGI_API_KEY")
    if api_key:
        headers["X-OPENFIGI-APIKEY"] = api_key
        delay = 0.0
    else:
        delay = 2.5

    records: list[dict] = []
    for i in range(0, len(cusips), 100):
        batch = cusips[i : i + 100]
        body = [{"idType": "ID_CUSIP", "idValue": c} for c in batch]
        r = requests.post(api, headers=headers, data=json.dumps(body), timeout=30)
        r.raise_for_status()
        for cusip, hit in zip(batch, r.json(), strict=False):
            data = hit.get("data") or []
            if not data:
                continue
            entry = data[0]
            records.append({
                "cusip": cusip,
                "ticker": (entry.get("ticker") or "").upper(),
                "name": entry.get("name") or "",
                "lei": "",   # OpenFIGI does not directly expose LEI - join via name later if you have GLEIF L1
            })
        if delay:
            time.sleep(delay)

    if not records:
        print("[lookups] OpenFIGI returned no mappings")
        return 0

    df = pd.DataFrame.from_records(records).drop_duplicates("cusip")
    df.to_parquet(out_path, index=False)
    print(f"[lookups] wrote {len(df)} cusip->ticker rows to {out_path} (LEI column blank - merge with GLEIF L1)")
    return len(df)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build resolver lookup parquets.")
    parser.add_argument("--ticker-to-cik", action="store_true",
                        help="Pull SEC company_tickers.json into ticker_to_cik.parquet")
    parser.add_argument("--cusip-csv", help="Path to a user-supplied cusip,lei CSV to convert.")
    parser.add_argument("--openfigi-cusips",
                        help="Comma-separated list of CUSIPs to resolve via OpenFIGI.")
    args = parser.parse_args(argv)

    ran = False
    if args.ticker_to_cik:
        build_ticker_to_cik(); ran = True
    if args.cusip_csv:
        build_cusip_lookup_from_csv(args.cusip_csv); ran = True
    if args.openfigi_cusips:
        cusips = [c.strip() for c in args.openfigi_cusips.split(",") if c.strip()]
        build_cusip_lookup_via_openfigi(cusips); ran = True
    if not ran:
        # Default: build ticker_to_cik (no external secrets needed)
        build_ticker_to_cik()


if __name__ == "__main__":
    main()
