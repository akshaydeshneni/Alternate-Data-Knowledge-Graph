# Architecture

## Components

| Component | Container | Responsibility |
|---|---|---|
| Neo4j 5 + n10s + apoc | `altdata-neo4j` | Graph DB, ontology import, SHACL post-load validation |
| Spark master | `altdata-spark-master` | Cluster coordinator |
| Spark worker | `altdata-spark-worker` | Pipeline execution |
| Jupyter (PySpark) | `altdata-jupyter` | Interactive notebooks + pipeline driver, ships with the Neo4j connector + spark-xml jars pre-installed |
| MinIO (optional, `--profile storage`) | `altdata-minio` | s3a-compatible staging if you want to demo cloud reads |

All containers join the user-defined bridge network `kgnet` so they reach each other by service name (`bolt://neo4j:7687`, `spark://spark-master:7077`).

## Dataflow

```
download scripts   →   data/raw/<dataset>/         (gitignored)
                            │
                            ▼
PySpark ingest_*.py    read raw → apply schema → cleanse
                            │
                            ▼
common/lei_resolver        LEI > CIK > ticker > UEI > fuzzy → entity_uri
                            │
                            ▼
universe filter           join broadcast(universe.lei) → in-scope rows only
                            │
                            ▼
common/shacl_gate          rdf_emit → pyshacl chunked → split valid/rejected
                            │                    └ rejects → data/rejected/
                            ▼
common/neo4j_writer        connector format(...).option(...).save()
                            │
                            ▼
                    Neo4j (n10s-mapped labels)
                            │
                            ▼
n10s.validation.shacl.validate()      ← orchestrator post-step
```

## Why two SHACL layers

- **Pre-load (pyshacl in Spark)** catches bad rows cheaply, before they hit the database. Failures land in `data/rejected/<dataset>/<run>/{rejected.parquet,report.json}` so you can iterate without a round-trip through Neo4j.
- **Post-load (n10s.validation.shacl.validate())** catches invariants that only make sense once cross-row joins exist - e.g., "every Filing must point at an existing LegalEntity node". This is the gate that fails the orchestrator step.

## Why a `:Resource` super-label

n10s requires nodes that participate in RDF semantics to share a `:Resource` super-label so the unique-URI constraint can apply uniformly. Every node we write is `:<DomainLabel>:Resource`, e.g. `:LegalEntity:Resource`, `:Filing:AnnualReport:Resource`. n10s's `applyNeo4jNaming:true` keeps the user-facing labels readable.

## Connector write modes

We use two patterns:
- `labels` mode for nodes (with `node.keys` for MERGE).
- `relationship` mode with `relationship.save.strategy=keys` and `relationship.{source,target}.save.mode=Match` for edges - this requires endpoints to already exist in the graph (which is why the orchestrator runs `gleif → edgar → ...` rather than parallel) and is much faster than `Overwrite`.

For the largest writes (Form 13F, USAspending) the `query` mode escape hatch wraps `apoc.periodic.iterate` to bypass per-batch transaction limits.

## Pinned versions

- Spark 3.5.x (Scala 2.12) - matches `bitnami/spark:3.5.1`.
- Neo4j Spark Connector `5.3.2_for_spark_3` - the latest 2.12 build.
- Neo4j 5.20 + n10s 5.x - n10s ships with `NEO4J_PLUGINS=["apoc","n10s"]` and auto-resolves to a matching version.
- FIBO 2025-Q4 Production - cached locally to avoid runtime EDM HTTP fetches and version drift.
