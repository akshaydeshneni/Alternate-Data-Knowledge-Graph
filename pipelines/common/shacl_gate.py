"""SHACL pre-load validation for Spark DataFrames.

Workflow:
  1. Sample the DataFrame (default 100% for small datasets, 10% stratified for very large ones).
  2. Convert each chunk of rows to an rdflib graph via rdf_emit.
  3. Run pyshacl with rdfs inference + advanced features.
  4. Map failing focusNode URIs back to source rows; split into valid / rejected.
  5. Persist rejected rows + a JSON conformance report under data/rejected/<dataset>/<run>/.
  6. Fail the job if rejection rate exceeds the configured threshold.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from itertools import islice
from pathlib import Path
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipelines.common.rdf_emit import build_graph

SHAPES_PATH = os.environ.get("ALTDATA_SHAPES_PATH", "/opt/ontology/shapes.ttl")
REJECTED_DIR = os.environ.get("ALTDATA_REJECTED_DIR", "/opt/data/rejected")


@dataclass(frozen=True)
class GateResult:
    valid: DataFrame
    rejected: DataFrame
    n_total: int
    n_rejected: int
    report_path: str

    @property
    def rejection_rate(self) -> float:
        return self.n_rejected / self.n_total if self.n_total else 0.0


def _load_shapes_text() -> str:
    return Path(SHAPES_PATH).read_text()


def _validate_chunk(rows: list[dict], emitter: str, shapes_text: str) -> tuple[set[str], list[dict]]:
    """Return (failing_uris, raw violation records) for a chunk."""
    import pyshacl
    import rdflib

    data_graph = build_graph(rows, emitter)
    shapes_graph = rdflib.Graph().parse(data=shapes_text, format="turtle")

    conforms, results_graph, _ = pyshacl.validate(
        data_graph=data_graph,
        shacl_graph=shapes_graph,
        inference="rdfs",
        advanced=True,
        meta_shacl=False,
        debug=False,
    )

    if conforms:
        return set(), []

    failing_uris: set[str] = set()
    records: list[dict] = []
    for r in results_graph.subjects(predicate=rdflib.RDF.type, object=rdflib.URIRef("http://www.w3.org/ns/shacl#ValidationResult")):
        focus = next(results_graph.objects(r, rdflib.URIRef("http://www.w3.org/ns/shacl#focusNode")), None)
        message = next(results_graph.objects(r, rdflib.URIRef("http://www.w3.org/ns/shacl#resultMessage")), None)
        path = next(results_graph.objects(r, rdflib.URIRef("http://www.w3.org/ns/shacl#resultPath")), None)
        severity = next(results_graph.objects(r, rdflib.URIRef("http://www.w3.org/ns/shacl#resultSeverity")), None)
        if focus:
            failing_uris.add(str(focus))
        records.append({
            "focusNode": str(focus) if focus else None,
            "resultPath": str(path) if path else None,
            "resultMessage": str(message) if message else None,
            "severity": str(severity) if severity else None,
        })
    return failing_uris, records


def validate(
    df: DataFrame,
    *,
    emitter: str,
    dataset: str,
    chunk_size: int = 5_000,
    sample_fraction: float | None = None,
    rejection_threshold: float = 0.01,
    full_shacl: bool = False,
) -> GateResult:
    """Validate ``df`` against the project shapes.

    Required columns: at minimum ``uri`` plus whatever the chosen emitter
    consumes. Caller controls cardinality of incoming rows.
    """
    if not full_shacl and sample_fraction is not None and 0 < sample_fraction < 1:
        sampled = df.sample(withReplacement=False, fraction=sample_fraction, seed=42)
    else:
        sampled = df

    n_total = sampled.count()
    if n_total == 0:
        return GateResult(valid=df, rejected=df.limit(0), n_total=0, n_rejected=0, report_path="")

    shapes_text = _load_shapes_text()
    failing: set[str] = set()
    all_records: list[dict] = []

    iterator = sampled.toLocalIterator()
    while True:
        chunk = [row.asDict(recursive=True) for row in islice(iterator, chunk_size)]
        if not chunk:
            break
        bad, records = _validate_chunk(chunk, emitter, shapes_text)
        failing.update(bad)
        all_records.extend(records)

    failing_list = list(failing)
    if failing_list:
        rejected = df.where(F.col("uri").isin(failing_list))
        valid = df.where(~F.col("uri").isin(failing_list))
    else:
        rejected = df.limit(0)
        valid = df

    run_id = time.strftime("%Y%m%dT%H%M%S")
    out_dir = Path(REJECTED_DIR) / dataset / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    report_path = str(out_dir / "report.json")
    with open(report_path, "w") as fh:
        json.dump({
            "dataset": dataset,
            "emitter": emitter,
            "n_total": n_total,
            "n_rejected": len(failing_list),
            "rejection_rate": (len(failing_list) / n_total) if n_total else 0.0,
            "violations": all_records[:1000],
        }, fh, indent=2)

    if rejected.limit(1).count() > 0:
        rejected.write.mode("overwrite").parquet(str(out_dir / "rejected.parquet"))

    rate = len(failing_list) / n_total if n_total else 0.0
    if rate > rejection_threshold:
        raise RuntimeError(
            f"SHACL gate: rejection rate {rate:.2%} exceeds threshold {rejection_threshold:.2%} "
            f"(dataset={dataset}, n_rejected={len(failing_list)} of {n_total}). "
            f"See {report_path}"
        )

    return GateResult(valid=valid, rejected=rejected,
                      n_total=n_total, n_rejected=len(failing_list),
                      report_path=report_path)
