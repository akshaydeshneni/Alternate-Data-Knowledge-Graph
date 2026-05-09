"""Convert Spark Rows into rdflib triples for SHACL pre-load validation.

Each emitter is a small pure function that takes a dict-like row and returns
a list of triples. The shacl_gate consumes these to build an in-memory graph
per chunk.
"""

from __future__ import annotations

from typing import Iterable

from rdflib import Graph, Literal, Namespace, URIRef
from rdflib.namespace import RDF, RDFS, XSD

ALTDATA = Namespace("https://akshaydeshneni.github.io/altdata-kg/ontology#")
FIBO_LP = Namespace("https://spec.edmcouncil.org/fibo/ontology/BE/LegalEntities/LegalPersons/")
FIBO_PTY = Namespace("https://spec.edmcouncil.org/fibo/ontology/FND/Parties/Parties/")
PROV = Namespace("http://www.w3.org/ns/prov#")


def emit_legal_entity(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, FIBO_LP.LegalEntity
    if row.get("lei"):
        yield uri, ALTDATA.lei, Literal(row["lei"], datatype=XSD.string)
    if row.get("legalName"):
        yield uri, ALTDATA.legalName, Literal(row["legalName"], datatype=XSD.string)
        yield uri, RDFS.label, Literal(row["legalName"])
    if row.get("jurisdiction"):
        yield uri, ALTDATA.jurisdiction, Literal(row["jurisdiction"], datatype=XSD.string)
    if row.get("ticker"):
        yield uri, ALTDATA.ticker, Literal(row["ticker"], datatype=XSD.string)


def emit_filing(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    form_class = {
        "10-K": ALTDATA.AnnualReport,
        "10-K/A": ALTDATA.AnnualReport,
        "10-Q": ALTDATA.QuarterlyReport,
        "10-Q/A": ALTDATA.QuarterlyReport,
        "8-K":  ALTDATA.CurrentReport,
        "8-K/A": ALTDATA.CurrentReport,
        "4":    ALTDATA.InsiderFiling,
        "4/A":  ALTDATA.InsiderFiling,
        "13F-HR": ALTDATA.HoldingsFiling,
        "13F-HR/A": ALTDATA.HoldingsFiling,
    }.get(row["formType"], ALTDATA.Filing)
    yield uri, RDF.type, form_class
    yield uri, RDF.type, ALTDATA.Filing
    yield uri, ALTDATA.cik, Literal(row["cik"], datatype=XSD.string)
    yield uri, ALTDATA.accession, Literal(row["accession"], datatype=XSD.string)
    yield uri, ALTDATA.formType, Literal(row["formType"], datatype=XSD.string)
    yield uri, ALTDATA.filedDate, Literal(str(row["filedDate"]), datatype=XSD.date)
    if row.get("primaryDocUrl"):
        yield uri, ALTDATA.primaryDocUrl, Literal(row["primaryDocUrl"], datatype=XSD.anyURI)
    if row.get("filerUri"):
        yield uri, ALTDATA.filedBy, URIRef(row["filerUri"])


def emit_insider_transaction(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.InsiderTransaction
    yield uri, ALTDATA.transactionDate, Literal(str(row["transactionDate"]), datatype=XSD.date)
    yield uri, ALTDATA.transactionCode, Literal(row["transactionCode"], datatype=XSD.string)
    yield uri, ALTDATA.transactionShares, Literal(str(row["transactionShares"]), datatype=XSD.decimal)
    if row.get("transactionPrice") is not None:
        yield uri, ALTDATA.transactionPrice, Literal(str(row["transactionPrice"]), datatype=XSD.decimal)
    yield uri, ALTDATA.acquiredDisposed, Literal(row["acquiredDisposed"], datatype=XSD.string)
    if row.get("insiderUri"):
        yield uri, ALTDATA.byInsider, URIRef(row["insiderUri"])
    if row.get("issuerUri"):
        yield uri, ALTDATA.ofIssuer, URIRef(row["issuerUri"])


def emit_holding(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.Holding
    yield uri, ALTDATA.asOfDate, Literal(str(row["asOfDate"]), datatype=XSD.date)
    yield uri, ALTDATA.shares, Literal(str(row["shares"]), datatype=XSD.decimal)
    if row.get("marketValue") is not None:
        yield uri, ALTDATA.marketValue, Literal(str(row["marketValue"]), datatype=XSD.decimal)


def emit_news_article(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.NewsArticle
    yield uri, RDF.type, PROV.Entity
    yield uri, ALTDATA.gkgRecordId, Literal(row["gkgRecordId"], datatype=XSD.string)
    yield uri, ALTDATA.sourceUrl, Literal(row["sourceUrl"], datatype=XSD.anyURI)
    yield uri, ALTDATA.publishedAt, Literal(row["publishedAt"], datatype=XSD.dateTime)


def emit_sentiment_signal(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.SentimentSignal
    yield uri, RDF.type, ALTDATA.Signal
    yield uri, ALTDATA.tone, Literal(float(row["tone"]), datatype=XSD.decimal)
    yield uri, ALTDATA.asOfDate, Literal(str(row["asOfDate"]), datatype=XSD.date)
    if row.get("polarity"):
        yield uri, ALTDATA.polarity, Literal(row["polarity"], datatype=XSD.string)
    if row.get("aboutUri"):
        yield uri, ALTDATA.about, URIRef(row["aboutUri"])


def emit_contract_award(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.ContractAward
    yield uri, ALTDATA.naics, Literal(row["naics"], datatype=XSD.string)
    if row.get("psc"):
        yield uri, ALTDATA.psc, Literal(row["psc"], datatype=XSD.string)
    yield uri, ALTDATA.totalObligated, Literal(str(row["totalObligated"]), datatype=XSD.decimal)
    yield uri, ALTDATA.periodOfPerformanceStart, Literal(str(row["periodOfPerformanceStart"]), datatype=XSD.date)
    if row.get("awardedToUri"):
        yield uri, ALTDATA.awardedTo, URIRef(row["awardedToUri"])


def emit_facility(row: dict) -> Iterable[tuple]:
    uri = URIRef(row["uri"])
    yield uri, RDF.type, ALTDATA.Facility
    yield uri, ALTDATA.osId, Literal(row["osId"], datatype=XSD.string)
    yield uri, ALTDATA.country, Literal(row["country"], datatype=XSD.string)
    if row.get("name"):
        yield uri, RDFS.label, Literal(row["name"])
    if row.get("lat") is not None:
        yield uri, ALTDATA.lat, Literal(float(row["lat"]), datatype=XSD.decimal)
    if row.get("lon") is not None:
        yield uri, ALTDATA.lon, Literal(float(row["lon"]), datatype=XSD.decimal)


EMITTERS = {
    "LegalEntity": emit_legal_entity,
    "Filing": emit_filing,
    "InsiderTransaction": emit_insider_transaction,
    "Holding": emit_holding,
    "NewsArticle": emit_news_article,
    "SentimentSignal": emit_sentiment_signal,
    "ContractAward": emit_contract_award,
    "Facility": emit_facility,
}


def build_graph(rows: Iterable[dict], emitter_name: str) -> Graph:
    g = Graph()
    g.bind("altdata", ALTDATA)
    g.bind("fibo-be-le-lp", FIBO_LP)
    emit = EMITTERS[emitter_name]
    for row in rows:
        for triple in emit(row):
            g.add(triple)
    return g
