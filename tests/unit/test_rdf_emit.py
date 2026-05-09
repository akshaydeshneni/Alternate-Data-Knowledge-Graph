from __future__ import annotations

import datetime as dt

from pipelines.common.rdf_emit import build_graph


def test_legal_entity_emits_required_triples():
    rows = [{
        "uri": "https://lei.info/549300V1Q3OF7HOQTI13",
        "lei": "549300V1Q3OF7HOQTI13",
        "legalName": "ACME CHIPS INC",
        "jurisdiction": "US",
    }]
    g = build_graph(rows, "LegalEntity")
    serialized = g.serialize(format="turtle")
    assert "549300V1Q3OF7HOQTI13" in serialized
    assert "ACME CHIPS INC" in serialized


def test_filing_emits_subclass_label():
    rows = [{
        "uri": "https://akshaydeshneni.github.io/altdata-kg/ontology#filing/0001045810-25-000007",
        "cik": "0001045810",
        "accession": "0001045810-25-000007",
        "formType": "10-K",
        "filedDate": dt.date(2025, 6, 1),
        "filerUri": "https://lei.info/549300V1Q3OF7HOQTI13",
    }]
    g = build_graph(rows, "Filing")
    serialized = g.serialize(format="turtle")
    assert "AnnualReport" in serialized
    assert "Filing" in serialized


def test_sentiment_signal_emits_tone():
    rows = [{
        "uri": "https://akshaydeshneni.github.io/altdata-kg/ontology#sentiment/549300V1Q3OF7HOQTI13/2025-06-01",
        "tone": 2.5,
        "asOfDate": dt.date(2025, 6, 1),
        "polarity": "positive",
        "aboutUri": "https://lei.info/549300V1Q3OF7HOQTI13",
    }]
    g = build_graph(rows, "SentimentSignal")
    serialized = g.serialize(format="turtle")
    assert "2.5" in serialized or "2.5e0" in serialized.lower()
