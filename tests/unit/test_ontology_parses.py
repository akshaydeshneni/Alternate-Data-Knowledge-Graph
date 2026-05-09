"""Cheap structural checks: every .ttl file in ontology/ must parse,
and the SHACL shapes file must be loadable by pyshacl."""

from __future__ import annotations

from pathlib import Path

import pyshacl
import rdflib

ROOT = Path(__file__).resolve().parents[2]
ONT = ROOT / "ontology"


def test_altdata_ttl_parses():
    g = rdflib.Graph()
    g.parse(ONT / "altdata.ttl", format="turtle")
    assert len(g) > 0


def test_prefixes_ttl_parses():
    g = rdflib.Graph()
    g.parse(ONT / "prefixes.ttl", format="turtle")
    # prefixes-only file may have zero triples; just assert no parse error
    _ = g


def test_shapes_ttl_loadable_by_pyshacl():
    shapes_text = (ONT / "shapes.ttl").read_text()
    data_graph = rdflib.Graph()  # empty
    conforms, _, msg = pyshacl.validate(
        data_graph=data_graph, shacl_graph=shapes_text, shacl_graph_format="turtle",
        inference="rdfs", advanced=True,
    )
    assert conforms, msg
