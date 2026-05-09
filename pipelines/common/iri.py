"""Canonical IRI minting for graph nodes.

Every node in the graph carries a `uri` property — n10s requires it (Resource
constraint), and downstream MERGE queries key on it. Centralizing IRI shapes
here means every pipeline produces the same identifier for the same logical
entity, which is what makes deduplication via Spark Connector `Match` mode
work.
"""

from __future__ import annotations

import hashlib
import re

ALTDATA_NS = "https://akshaydeshneni.github.io/altdata-kg/ontology#"
LEI_NS = "https://lei.info/"
CIK_NS = "https://www.sec.gov/cgi-bin/browse-edgar?CIK="

_LEI_RE = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")
_CIK_RE = re.compile(r"^[0-9]{1,10}$")
_ACC_RE = re.compile(r"^[0-9]{10}-[0-9]{2}-[0-9]{6}$")


def is_valid_lei(value: str | None) -> bool:
    return bool(value) and bool(_LEI_RE.fullmatch(value))


def normalize_cik(value: str | int | None) -> str | None:
    if value is None or value == "":
        return None
    s = str(value).strip().lstrip("0") or "0"
    if not _CIK_RE.fullmatch(s):
        return None
    return s.zfill(10)


def lei_uri(lei: str) -> str:
    if not is_valid_lei(lei):
        raise ValueError(f"invalid LEI: {lei!r}")
    return f"{LEI_NS}{lei}"


def cik_uri(cik: str) -> str:
    norm = normalize_cik(cik)
    if norm is None:
        raise ValueError(f"invalid CIK: {cik!r}")
    return f"{CIK_NS}{norm}"


def filing_uri(accession: str) -> str:
    if not _ACC_RE.fullmatch(accession or ""):
        raise ValueError(f"invalid accession number: {accession!r}")
    return f"{ALTDATA_NS}filing/{accession}"


def insider_tx_uri(accession: str, idx: int) -> str:
    return f"{ALTDATA_NS}insider-tx/{accession}/{idx}"


def holding_uri(accession: str, cusip: str, idx: int) -> str:
    return f"{ALTDATA_NS}holding/{accession}/{cusip}/{idx}"


def news_article_uri(gkg_record_id: str) -> str:
    return f"{ALTDATA_NS}news/{gkg_record_id}"


def sentiment_signal_uri(lei: str, as_of_date: str) -> str:
    return f"{ALTDATA_NS}sentiment/{lei}/{as_of_date}"


def contract_award_uri(award_id: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", award_id)
    return f"{ALTDATA_NS}award/{safe}"


def facility_uri(os_id: str) -> str:
    return f"{ALTDATA_NS}facility/{os_id}"


def party_uri(cik_or_name: str) -> str:
    """Form 4 reporting persons rarely have LEIs; key on CIK if present, else hash of name."""
    if cik_or_name and _CIK_RE.fullmatch(cik_or_name.lstrip("0") or "0"):
        return f"{ALTDATA_NS}person/cik/{normalize_cik(cik_or_name)}"
    digest = hashlib.sha1(cik_or_name.strip().lower().encode("utf-8")).hexdigest()[:16]
    return f"{ALTDATA_NS}person/sha1/{digest}"


def unresolved_entity_uri(raw_name: str) -> str:
    digest = hashlib.sha1(raw_name.strip().lower().encode("utf-8")).hexdigest()[:16]
    return f"{ALTDATA_NS}unresolved/{digest}"
