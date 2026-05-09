# CLAUDE.md — project memory

Resume notes for future Claude Code sessions. Written 2026-05-09.

## What this is

A FIBO-aligned knowledge graph POC for the **semiconductor industry**. Ingests seven open alternate-data sources, validates with SHACL, loads into Neo4j via the Neo4j Spark Connector. Runs locally via Docker Compose.

Public repo: <https://github.com/akshaydeshneni/Alternate-Data-Knowledge-Graph>.

**Comprehensive doc lives at [docs/PROJECT.md](docs/PROJECT.md).** Read that first for any non-trivial change — it has the full per-step code lineage, dataset attribute definitions, and design rationale.

## Status

- Repo is feature-complete and code is syntactically clean (all `.py` and `.sh` pass syntax checks).
- Has not yet been run end-to-end on the live stack — there's no observed evidence that Neo4j writes, spark-xml on real Form 4 bodies, or the GDELT TB-scale window actually work without surprises. Plan on `make up && make ontology && make ingest DATASET=gleif-lookup && make ingest DATASET=universe` as the first reality check (~10 min).
- Unit tests + IRI/seed sanity checks pass without Docker.
- CI workflows (`.github/workflows/ci.yml` + `smoke.yml`) exist but have not been observed green on GitHub Actions yet — I expect them to pass but flag any flakes early.

## Stack snapshot (pinned)

| | Version | Notes |
|---|---|---|
| Neo4j | 5.20-community | n10s + apoc auto-loaded via `NEO4J_PLUGINS` |
| Spark | 3.5.1 (Bitnami) | Scala 2.12 |
| Neo4j Spark Connector | `org.neo4j:neo4j-connector-apache-spark_2.12:5.3.2_for_spark_3` | Pre-installed in Jupyter image |
| spark-xml | `com.databricks:spark-xml_2.12:0.18.0` | Form 4 / 13F |
| FIBO | 2025-Q4 Production | 11-module subset cached in `ontology/fibo/` |
| Python | 3.10 / 3.11 | Local dev OK on 3.9 for syntax only |

Don't bump connector or Spark independently — they must agree on Scala version.

## Pipeline dependency order (critical)

```
lookups -> gleif-lookup -> universe -> gleif -> edgar -> form4 -> form13f -> gdelt -> usaspending -> opensupplyhub
```

Encoded in `make ingest-all` and `scripts/bootstrap.sh`. Why this order is non-negotiable:

- `lookups` builds `ticker_to_cik.parquet` (resolver dep).
- `gleif-lookup` builds `lei_l1.parquet` (resolver fuzzy-match dep).
- `universe` resolves the seed -> writes `universe.parquet` AND `cik_to_lei.parquet` as a side effect. Every downstream pipeline filters on `universe.lei`.
- `gleif` (universe-filtered L1 + L2) must run before edgar/form4/13f/gdelt/usaspending/opensupplyhub because their relationship writes use `relationship.{source,target}.save.mode=Match` — endpoints must already exist as `:LegalEntity:Resource` nodes.

If you add a new dataset, slot it after `gleif`.

## Key files (map)

- **[docs/PROJECT.md](docs/PROJECT.md)** — full design doc. Always update if you change architecture, datasets, file structure, or runbook.
- **[README.md](README.md)** — entry-point overview + per-file map.
- **[Makefile](Makefile)** — every operator command. Source of truth for "how to run X".
- **[scripts/bootstrap.sh](scripts/bootstrap.sh)** — one-shot end-to-end. Idempotent.
- **[pipelines/orchestrate.py](pipelines/orchestrate.py)** — CLI dispatcher. New datasets must register here.
- **[pipelines/common/](pipelines/common/)** — shared modules. Touch with care; every pipeline depends on these.
  - `iri.py` — IRI minting. Don't change shapes — that breaks dedup across runs.
  - `lei_resolver.py` — fallback chain. Adding a rung means adding a lookup parquet builder.
  - `shacl_gate.py` — chunked validator. Threshold knob is `rejection_threshold` per call.
  - `neo4j_writer.py` — connector wrappers. Three modes only: nodes / relationships / query.
  - `rdf_emit.py` — Spark Row -> rdflib. New emitter = new entry in `EMITTERS` dict.
- **[ontology/altdata.ttl](ontology/altdata.ttl)** — project ontology. Sub-class new things from FIBO concepts.
- **[ontology/shapes.ttl](ontology/shapes.ttl)** — SHACL constraints. Add a shape per new class.
- **[pipelines/universe/seed_semiconductors.csv](pipelines/universe/seed_semiconductors.csv)** — the ~80-row curated universe. Edit this to scope.

## Conventions / non-obvious things

1. **Every node has a `:Resource` super-label** so n10s's unique-URI constraint applies uniformly. Composite labels like `:LegalEntity:SemiconductorCompany:Resource`.
2. **`uri` is the MERGE key for every node.** `node.keys=uri` in connector calls. Don't add a different primary key.
3. **`applyNeo4jNaming:true`** in `n10s.graphconfig.init` keeps labels readable (`LegalEntity` not `fiboBeLeLp__LegalEntity`).
4. **The universe filter is broadcast-joined.** `F.broadcast(universe.lei)` — don't change to a regular join, breaks at scale.
5. **SHACL runs twice** — pre-load (pyshacl in Spark, per-row) and post-load (n10s in Neo4j, graph-resident). Both must pass.
6. **Form 4 has issuer + reporter, both with CIKs.** Issuer goes to `:LegalEntity` (universe filter), reporter goes to `:Party` (CIK-keyed, no universe filter — they're individuals not companies).
7. **GDELT entity match uses word tokens, not substring.** Critical bug we already fixed — see test `tests/unit/test_gdelt_matcher.py`. Don't regress to `name in org_upper`.
8. **Sentiment is daily-aggregated** per `(LegalEntity, asOfDate)`, not per-mention. Keeps node count bounded.
9. **`relationship.save.strategy=keys` with `Match` endpoints** — much faster than `Overwrite`, but requires endpoints to already exist. This is why pipeline order matters.
10. **`SEC_USER_AGENT` is mandatory** — SEC requires `Name email@example.com` on every EDGAR request, ≤10 req/s.

## Known landmines (don't re-introduce)

These were bugs we fixed — track them in case they come back:

| Symptom | Real fix |
|---|---|
| EDGAR `master.idx` reader returns 0 rows | The 11-line plain-text header isn't comments. Use `spark.read.text + filter ^[0-9]+\\|`, not `option("comment", "#")`. |
| GDELT matches "INTEL" against "INTELLIGENT MACHINES" | Token-set matching with generic-suffix stripping (CORP/INC/LTD/...). Test asserts the counter-example. |
| Universe build fails with empty `lei_l1.parquet` | Resolver fuzzy rung needs `gleif-lookup` to run first. `make ingest-all` order has this baked in. |
| Form 13F path regex doesn't match | Path is `data/raw/form13f/<filerCik>/<accession>/infoTable.xml`. Regex is `r"form13f/([0-9]{1,10})/"`. |
| `download_usaspending.sh` errors with KeyError | API response shape varies. Use `dict.get(...)` with fallbacks (`file_url` OR `url`, etc.). |
| CI smoke fails on `n10s.onto.import.inline` | That procedure is version-dependent. Smoke validates n10s + SHACL infra works, NOT ontology import. |

## How to run / verify

**Single command (recommended):**
```bash
cp .env.example .env && $EDITOR .env   # NEO4J_PASSWORD, JUPYTER_TOKEN, SEC_USER_AGENT
make bootstrap-quick                    # ~30 min, smaller windows
```

**Step-by-step (debugging):** see [docs/PROJECT.md §5.2](docs/PROJECT.md#52-step-by-step-recommended-for-development--debugging).

**Verify after a run:**
- `make validate` returns zero `Violation` rows.
- Neo4j browser at <http://localhost:7474> shows `:SemiconductorCompany`, `:Filing`, `:InsiderTransaction`, etc.
- `notebooks/02_alpha_queries.ipynb` returns non-empty rows for at least Q4 (CHIPS Act) and Q8 (composite signal).

## Out of scope (per design)

- Time-versioned (bitemporal) graph
- FIBO Loans / Derivatives / Indices modules
- Production-grade entity resolution (recordlinkage with multi-attribute blocking)
- Bulk CUSIP→LEI resolution (gated behind OpenFIGI; pipeline gracefully no-ops without it)
- Streaming ingestion (orchestrator is batch-mode)

## When making changes

- **Edit code or ontology** → run `make test` (unit tests, no Docker needed).
- **Edit the SHACL shapes** → also re-run pre-load gate against staged data; bump `rejection_threshold` only with justification in the doc.
- **Add a new dataset** → register in `pipelines/orchestrate.py`, add to `Makefile` ingest-all, add a SHACL shape if it introduces a new class, document in `docs/PROJECT.md` §3.
- **Change pipeline order** → update `Makefile`, `scripts/bootstrap.sh`, AND `docs/PROJECT.md` §1.4.
- **Bump Spark or connector** → ensure Scala version matches. Bitnami `spark:3.5.x` ships 2.12; the connector and spark-xml jars must be `_2.12`.

## Helpful commands

```bash
make ps                     # what's running
make logs SVC=neo4j         # tail one container
make clean                  # wipe staged/curated/rejected (keeps raw/)
make down                   # stop + remove volumes (full reset)
docker compose exec neo4j cypher-shell -u neo4j -p $NEO4J_PASSWORD   # interactive Cypher
docker compose exec jupyter python -c "import pyspark; print(pyspark.__version__)"
```
