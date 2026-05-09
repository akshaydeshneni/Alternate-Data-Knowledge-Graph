# SHACL validation

We run SHACL twice on every dataset:

1. **Pre-load**, in Spark, via [`pyshacl`](https://pypi.org/project/pyshacl/) → catches bad rows cheaply, before they hit Neo4j.
2. **Post-load**, in Neo4j, via `n10s.validation.shacl.validate()` → catches cross-row invariants that only manifest after the load.

## Pre-load (`pipelines/common/shacl_gate.py`)

`validate(df, emitter, dataset, ...)` does the following:

1. Sample (default 100% for small datasets, 10% stratified for high-volume ones; `--full-shacl` opts into full validation).
2. Iterate the DataFrame in chunks of 5,000 rows on the driver. Each chunk is converted to an in-memory `rdflib.Graph` via the per-class emitters in [`pipelines/common/rdf_emit.py`](../pipelines/common/rdf_emit.py).
3. Call `pyshacl.validate(data_graph, shacl_graph, inference="rdfs", advanced=True)`.
4. Parse the conformance report; pull every failing `sh:focusNode` URI.
5. Split the original DataFrame into `valid` and `rejected` by URI membership.
6. Persist the rejected rows as parquet under `data/rejected/<dataset>/<run>/rejected.parquet` plus a JSON conformance summary at `report.json`.
7. If the rejection rate exceeds the configured threshold (default 1%), the gate raises - **the job fails**. This makes data-quality regressions visible in CI.

## Post-load (Neo4j)

After every dataset load, the orchestrator calls:

```cypher
CALL n10s.validation.shacl.validate()
YIELD focusNode, shapeId, severity, propertyShape, resultMessage
RETURN severity, count(*) AS n
ORDER BY severity;
```

Any row with `severity = sh:Violation` fails the orchestrator step. The CI smoke workflow asserts an empty violation set on the sample fixture.

## Why both layers

- pyshacl pre-load is **per-row**: it can flag "this `Filing` has no `formType`" or "this `LegalEntity` has an LEI that fails the ISO 17442 regex".
- Neo4j post-load is **graph-resident**: it can enforce "every `Filing` must point at a `LegalEntity` that exists in the graph" and similar shape-of-the-graph invariants.

Running both is cheap (the post-load query is fast against indexed `Resource(uri)`) and catches different bug classes.

## Adjusting thresholds

`shacl_gate.validate(...)` takes a `rejection_threshold` (fraction). Tighten it for clean datasets (we use `0.0` for GLEIF L1 because every LEI must conform) and loosen it for noisy text-heavy ones (we use `0.05` for GDELT).

## Inspecting failures

```bash
ls data/rejected/<dataset>/<run>/
cat data/rejected/<dataset>/<run>/report.json | jq '.violations[:5]'
```
