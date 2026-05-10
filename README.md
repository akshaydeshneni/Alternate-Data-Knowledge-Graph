# Alternate-Data Knowledge Graph

A FIBO-aligned knowledge graph for the **semiconductor industry**, built from open alternate-data sources, validated with SHACL, and loaded into Neo4j via the Neo4j Spark Connector.

[`deck/AltData-KG-Semiconductors.pptx`](deck/AltData-KG-Semiconductors.pptx) — open in PowerPoint, Keynote, or Google Slides.

> 📘 Full project documentation: [docs/PROJECT.md](docs/PROJECT.md). For a one-shot end-to-end run, jump to [§5 How to run](docs/PROJECT.md#5-how-to-run) or just `cp .env.example .env && $EDITOR .env && make bootstrap`.

The graph answers questions like:

- Which fabless designers depend disproportionately on a single foundry?
- Which equipment makers are seeing insider buying clusters at the start of a capex cycle?
- Who's been the biggest CHIPS Act beneficiary, rolled up to ultimate parent?
- Whose 8-K filings produced the sharpest sentiment shocks?
- Who has the deepest 2-hop exposure to Taiwan-based facilities?

See [`docs/cypher_cookbook.md`](docs/cypher_cookbook.md) for the full set.

## Stack

| Component | Version | Why |
|---|---|---|
| Neo4j Community | 5.20 | Graph DB |
| n10s (neosemantics) | 5.x | RDF / OWL / SHACL toolkit for Neo4j |
| Apache Spark | 3.5.1 | Pipeline runtime |
| Neo4j Spark Connector | 5.3.2 (Spark 3, Scala 2.12) | Batched MERGE writes |
| spark-xml | 0.18.0 | Form 4 / 13F XBRL parsing |
| pyshacl | 0.26+ | Pre-load SHACL validation |
| FIBO | 2025-Q4 Production | Ontology base (11-module subset) |

## Datasets in scope

| Dataset | Source | Contribution to graph |
|---|---|---|
| GLEIF L1 / L2 | goldencopy.gleif.org | LEI entity backbone + parent rollups |
| SEC EDGAR | sec.gov/Archives | 10-K / 10-Q / 8-K filings |
| Form 4 | EDGAR | Insider transactions |
| Form 13F-HR | EDGAR | Institutional holdings |
| GDELT GKG 2.0 | data.gdeltproject.org | News + sentiment signals |
| USAspending | files.usaspending.gov | CHIPS Act / federal contracts |
| OpenSupplyHub | opensupplyhub.org | Production facilities |

Every dataset is filtered to a curated **semi universe** (~80 public companies, see [`pipelines/universe/seed_semiconductors.csv`](pipelines/universe/seed_semiconductors.csv)) before SHACL validation and Neo4j load.

## How to run it

### 0. Prereqs

- Docker Desktop (or compatible) with **≥ 8 GB RAM** allotted.
- ~5 GB free disk for the demo subset, ~50 GB if you run every dataset full-volume.
- A name + email for `SEC_USER_AGENT` (SEC requires it on every EDGAR request).

### 1. Configure environment

```bash
cp .env.example .env
$EDITOR .env
```

Set at minimum:
- `NEO4J_PASSWORD` — anything (used by Neo4j auth and by Spark writers).
- `JUPYTER_TOKEN` — anything (used to access the notebook UI).
- `SEC_USER_AGENT="Your Name your.email@example.com"` — required for EDGAR downloads.

### 2. Cache the FIBO ontology modules locally

```bash
scripts/download_fibo.sh
```

This pulls the 11-module FIBO 2025-Q4 subset into `ontology/fibo/` so n10s can load it via `file://` (no runtime EDM HTTP fetches).

### 3. Bring up the stack

```bash
make up
```

Starts four containers on the `kgnet` bridge network:
- `altdata-neo4j` (Neo4j 5.20 + apoc + n10s) — http://localhost:7474, bolt://localhost:7687
- `altdata-spark-master` — http://localhost:8080
- `altdata-spark-worker`
- `altdata-jupyter` — http://localhost:8888 (token = `JUPYTER_TOKEN`)

`scripts/healthcheck.sh` runs at the end and prints the URLs.

### 4. Bootstrap the graph: ontology + SHACL shapes

```bash
make ontology
```

Runs three Cypher scripts via `cypher-shell` inside the Neo4j container:
1. [scripts/bootstrap_neo4j.cypher](scripts/bootstrap_neo4j.cypher) — creates the `:Resource(uri)` uniqueness constraint, calls `n10s.graphconfig.init`, registers all FIBO + altdata namespace prefixes.
2. [scripts/load_ontology.cypher](scripts/load_ontology.cypher) — calls `n10s.onto.import.fetch('file:///ontology/...')` for each FIBO module + the altdata extension.
3. [scripts/load_shapes.cypher](scripts/load_shapes.cypher) — loads SHACL shapes via `n10s.validation.shacl.import.fetch` and runs an empty-graph smoke check.

### 5. Pull GLEIF + build resolver lookups

```bash
scripts/download_gleif.sh                                         # ~1.5 GB, 5 min
make lookups                                                      # SEC ticker -> CIK
make ingest DATASET=gleif-lookup                                  # builds lei_l1.parquet
```

`gleif-lookup` reads GLEIF L1 raw and writes `data/staged/lookups/lei_l1.parquet` — the resolver fuzzy-match table. **No graph touch yet.**

### 6. Build the semiconductor universe

```bash
make universe
```

Reads [pipelines/universe/seed_semiconductors.csv](pipelines/universe/seed_semiconductors.csv) (~80 curated public semis), resolves each row to an LEI via the standard fallback chain (uses `lei_l1.parquet` from step 5), writes `data/staged/universe/semiconductors.parquet`, emits `data/staged/lookups/cik_to_lei.parquet` as a side effect, and loads the rows into Neo4j as `:LegalEntity:SemiconductorCompany:Resource` nodes. **Every other pipeline filters its raw rows against this universe.**

### 7. Pull remaining raw data

Each download script is idempotent (skips already-cached files) and respects upstream rate limits.

```bash
scripts/download_edgar_index.sh 8                                 # last 8 quarters of master.idx
scripts/download_form4.sh --since 2024-01-01                      # universe-CIK Form 4 XML bodies
scripts/download_form13f.sh                                       # see scripts/13f_filer_ciks.txt for the holders tracked
scripts/download_gdelt_window.sh --from 2025-04-01 --to 2025-05-01 # 30-day GKG window
scripts/download_usaspending.sh 2024-01-01 2025-12-31             # CHIPS-relevant NAICS codes
scripts/download_opensupplyhub.sh                                 # facility CSVs per hub country
```

Output goes to `data/raw/<dataset>/...` (gitignored).

### 8. Ingest every dataset into the graph

```bash
make ingest-all
```

Runs every pipeline in dependency order: `lookups → gleif-lookup → universe → gleif → edgar → form4 → form13f → gdelt → usaspending → opensupplyhub`. Order matters because relationship writes use `relationship.{source,target}.save.mode=Match` — endpoints must already exist, and the universe builder needs `lei_l1.parquet` from `gleif-lookup` to resolve seed names to LEIs.

To run a single dataset:

```bash
make ingest DATASET=gleif      # or lookups, gleif-lookup, universe, edgar, form4, form13f, gdelt, usaspending, opensupplyhub
```

Each pipeline:
1. Reads raw with PySpark.
2. Cleanses (regex validation, date normalization, deduplication).
3. Resolves entities to LEI via [pipelines/common/lei_resolver.py](pipelines/common/lei_resolver.py).
4. Filters to the universe.
5. Runs [pyshacl](pipelines/common/shacl_gate.py) — bad rows go to `data/rejected/<dataset>/<run>/`.
6. Loads into Neo4j via the connector ([pipelines/common/neo4j_writer.py](pipelines/common/neo4j_writer.py)).

### 9. Validate the graph end-to-end

```bash
make validate
```

Re-runs `n10s.validation.shacl.validate()` in Neo4j. A clean run prints zero `Violation` rows.

### 10. Open the demo notebook

```bash
make demo
```

Prints the Jupyter URL — open [notebooks/02_alpha_queries.ipynb](notebooks/02_alpha_queries.ipynb) and execute the eight cookbook cells.

### Reset

```bash
make down                                       # tears down containers + volumes
rm -rf data/raw data/staged data/rejected       # to wipe local cache as well
```

## Architecture

```
┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐
│  download  │→ │ PySpark    │→ │ universe   │→ │  pyshacl   │→ │ Neo4j      │
│  scripts   │  │ cleanse +  │  │ filter     │  │ pre-load   │  │ Spark      │
│            │  │ resolve    │  │            │  │ gate       │  │ Connector  │
└────────────┘  └────────────┘  └────────────┘  └────────────┘  └─────┬──────┘
                                                                      │
                                                              ┌───────▼──────┐
                                                              │   Neo4j 5    │
                                                              │ + n10s + apoc│
                                                              └───────┬──────┘
                                                                      │
                                                              ┌───────▼──────┐
                                                              │ n10s.shacl   │
                                                              │   validate() │
                                                              └──────────────┘
```

See [`docs/architecture.md`](docs/architecture.md) for component-level detail.

## What every file does

### Top-level

| File | Purpose |
|---|---|
| [README.md](README.md) | This file. Project overview, how to run, file map. |
| [Makefile](Makefile) | All operator commands (`up`, `down`, `ontology`, `universe`, `ingest`, `ingest-all`, `validate`, `demo`, `test`, `smoke`, `lint`, `fmt`, `clean`). |
| [docker-compose.yml](docker-compose.yml) | Orchestrates Neo4j + Spark (master/worker) + Jupyter on the `kgnet` bridge network. MinIO is gated behind `--profile storage`. |
| [pyproject.toml](pyproject.toml) | Python package metadata: declares deps (pyspark, neo4j, rdflib, pyshacl, rapidfuzz, …), entry point `altdata-kg`, ruff/pytest config. |
| [.env.example](.env.example) | Template for required env vars. Copy to `.env` and fill in. |
| [.gitignore](.gitignore) | Excludes `data/{raw,staged,curated,rejected}/`, `.venv`, build artifacts, Neo4j volumes. |
| [LICENSE](LICENSE) | MIT. |

### `docker/` — custom Jupyter image

| File | Purpose |
|---|---|
| [docker/jupyter/Dockerfile](docker/jupyter/Dockerfile) | Extends `jupyter/pyspark-notebook:spark-3.5.1`, pre-installs the Neo4j Spark Connector jar (5.3.2_for_spark_3) and spark-xml jar (0.18.0) so PySpark and notebooks work without `--packages`. |
| [docker/jupyter/requirements.txt](docker/jupyter/requirements.txt) | Python deps installed into the Jupyter image (rdflib, pyshacl, neo4j driver, rapidfuzz, …). |

### `ontology/` — FIBO + project ontology + SHACL shapes

| File | Purpose |
|---|---|
| [ontology/prefixes.ttl](ontology/prefixes.ttl) | Centralized RDF prefix bindings shared across files. |
| [ontology/altdata.ttl](ontology/altdata.ttl) | Project ontology extending FIBO with `Filing`, `InsiderTransaction`, `Holding`, `NewsArticle`, `SentimentSignal`, `ContractAward`, `Facility`, plus the `SemiconductorCompany` industry tag. |
| [ontology/shapes.ttl](ontology/shapes.ttl) | SHACL shapes used by both pyshacl (pre-load) and `n10s.validation.shacl.validate()` (post-load). LEI regex, NAICS pattern, tone bounds, date types, etc. |
| [ontology/fibo/](ontology/fibo/) | Cached FIBO 2025-Q4 modules (populated by `scripts/download_fibo.sh`). 11 modules: LegalPersons, LEIEntities, FormalBusinessOrganizations, Corporations, FinancialServicesEntities, RegulatoryAgencies, Equities, Bonds, FormalOrganizations, Parties, Relations. |
| [ontology/README.md](ontology/README.md) | FIBO subset rationale + altdata extension notes. |

### `scripts/` — Cypher bootstrap + raw-data downloads

| File | Purpose |
|---|---|
| [scripts/bootstrap_neo4j.cypher](scripts/bootstrap_neo4j.cypher) | One-time Neo4j setup: uniqueness constraint on `:Resource(uri)`, `n10s.graphconfig.init`, namespace prefixes. |
| [scripts/load_ontology.cypher](scripts/load_ontology.cypher) | Loads each cached FIBO module + `altdata.ttl` via `n10s.onto.import.fetch`. |
| [scripts/load_shapes.cypher](scripts/load_shapes.cypher) | Loads SHACL shapes via `n10s.validation.shacl.import.fetch` and runs a smoke validate. |
| [scripts/healthcheck.sh](scripts/healthcheck.sh) | Polls Neo4j / Spark / Jupyter HTTP endpoints; prints URLs when ready. |
| [scripts/download_fibo.sh](scripts/download_fibo.sh) | Caches the FIBO module subset into `ontology/fibo/`. Idempotent. |
| [scripts/download_gleif.sh](scripts/download_gleif.sh) | Resolves the latest GLEIF golden-copy publication via the GLEIF API and downloads L1 + L2 CSVs into `data/raw/gleif/`. |
| [scripts/download_edgar_index.sh](scripts/download_edgar_index.sh) | Pulls the last N quarters of EDGAR `master.idx` into `data/raw/edgar/master/` with the required `User-Agent` header. |
| [scripts/download_form4.sh](scripts/download_form4.sh) | For each universe CIK, finds Form 4 accessions in the master index and downloads the primary XML body. |
| [scripts/download_form13f.sh](scripts/download_form13f.sh) | Downloads `infoTable.xml` for the institutional filers listed in `scripts/13f_filer_ciks.txt`. |
| [scripts/13f_filer_ciks.txt](scripts/13f_filer_ciks.txt) | Curated list of top 13F filers (Berkshire, BlackRock, Vanguard, Citadel, …). |
| [scripts/download_gdelt_window.sh](scripts/download_gdelt_window.sh) | Resolves GDELT 2.0 GKG files for `--from`/`--to` and downloads each. |
| [scripts/download_usaspending.sh](scripts/download_usaspending.sh) | POSTs to USAspending bulk-download API with semi NAICS codes; polls until ready and unzips into `data/raw/usaspending/`. |
| [scripts/download_opensupplyhub.sh](scripts/download_opensupplyhub.sh) | Pulls facility CSVs from the OpenSupplyHub public endpoint, one per manufacturing-hub country. |

### `pipelines/` — PySpark ingestion code

#### `pipelines/common/` — shared modules

| File | Purpose |
|---|---|
| [pipelines/common/iri.py](pipelines/common/iri.py) | Canonical IRI minting for every node type. Centralizing here means deduplication via Spark `Match` mode actually works. |
| [pipelines/common/spark_session.py](pipelines/common/spark_session.py) | `SparkSession` factory pre-wired with the Neo4j connector + spark-xml package coordinates. |
| [pipelines/common/neo4j_writer.py](pipelines/common/neo4j_writer.py) | Thin wrappers over the Neo4j Spark Connector encoding the project's write conventions: `write_nodes`, `write_relationships` (with `relationship.save.strategy=keys`), `write_query` (escape hatch for `apoc.periodic.iterate`). |
| [pipelines/common/lei_resolver.py](pipelines/common/lei_resolver.py) | LEI fallback chain: direct LEI → CIK → ticker → UEI → fuzzy-name match (rapidfuzz, country-blocked) → unresolved bucket. Adds `entity_uri`, `lei`, `resolution_method`, `resolution_confidence` columns. |
| [pipelines/common/rdf_emit.py](pipelines/common/rdf_emit.py) | Per-class emitter functions converting Spark Rows → rdflib triples for the SHACL gate. |
| [pipelines/common/shacl_gate.py](pipelines/common/shacl_gate.py) | Pre-load SHACL validator. Chunks DataFrames, runs `pyshacl.validate(...)`, splits valid/rejected, persists rejects + JSON report, fails the job if rejection rate exceeds threshold. |

#### Per-dataset pipelines

| File | Purpose |
|---|---|
| [pipelines/universe/build_universe.py](pipelines/universe/build_universe.py) | Reads the curated semi seed CSV, resolves to LEIs, writes the universe lookup parquet, loads `:SemiconductorCompany` nodes. Every other pipeline depends on this. |
| [pipelines/universe/seed_semiconductors.csv](pipelines/universe/seed_semiconductors.csv) | The ~80-row curated list of public semi designers/foundries/IDMs/equipment makers/OSAT/EDA. Edit to expand or scope down. |
| [pipelines/gleif/ingest_lei_l1.py](pipelines/gleif/ingest_lei_l1.py) | GLEIF Level 1 (entity records). Writes the full lookup parquet (~2.7M rows for the resolver) but only loads universe-member LEIs into Neo4j. |
| [pipelines/gleif/ingest_lei_l2.py](pipelines/gleif/ingest_lei_l2.py) | GLEIF Level 2 (parent/ultimate-parent edges) filtered to relationships touching the universe. |
| [pipelines/edgar/ingest_filings.py](pipelines/edgar/ingest_filings.py) | Parses `master.idx`, filters to 10-K/10-Q/8-K + universe CIK, writes `:Filing` nodes (subtyped `:AnnualReport`/`:QuarterlyReport`/`:CurrentReport`) with `:FILED_BY` edges. |
| [pipelines/form4/ingest_form4.py](pipelines/form4/ingest_form4.py) | Reads Form 4 XBRL with spark-xml, explodes `nonDerivativeTransaction` rows, writes `:InsiderTransaction` nodes + `:BY_INSIDER` and `:OF_ISSUER` edges. |
| [pipelines/form13f/ingest_form13f.py](pipelines/form13f/ingest_form13f.py) | Reads `infoTable.xml`, resolves CUSIP→LEI, filters to universe issuers, writes `:HOLDS` edges with shares + market value. |
| [pipelines/gdelt/ingest_gkg.py](pipelines/gdelt/ingest_gkg.py) | Parses GDELT GKG TSVs, explodes `V2Organizations`, matches universe via legalName/ticker, writes `:NewsArticle` + `:MENTIONS` and aggregates daily `:SentimentSignal` per entity. |
| [pipelines/usaspending/ingest_awards.py](pipelines/usaspending/ingest_awards.py) | Filters bulk-download CSV to semi NAICS codes (334413/333242/334412/...), resolves UEI→LEI, writes `:ContractAward` nodes + `:AWARDED_TO` edges. |
| [pipelines/opensupplyhub/ingest_facilities.py](pipelines/opensupplyhub/ingest_facilities.py) | Filters facility records to manufacturing-hub countries with semi-relevant names, writes `:Facility` nodes + `:OPERATES` edges. |
| [pipelines/orchestrate.py](pipelines/orchestrate.py) | CLI dispatcher (`python -m pipelines.orchestrate --dataset gleif`). Used by every Make target. |

### `notebooks/`

| File | Purpose |
|---|---|
| [notebooks/00_setup_and_ontology.ipynb](notebooks/00_setup_and_ontology.ipynb) | Verifies the stack is healthy and the ontology loaded. Run after `make up && make ontology`. |
| [notebooks/02_alpha_queries.ipynb](notebooks/02_alpha_queries.ipynb) | The demo: runs all eight cookbook queries against the loaded graph. |

### `tests/`

| File | Purpose |
|---|---|
| [tests/conftest.py](tests/conftest.py) | Session-scoped `spark` fixture (`local[2]`) for unit tests. |
| [tests/unit/test_iri.py](tests/unit/test_iri.py) | LEI/CIK/accession validation + IRI minting. |
| [tests/unit/test_rdf_emit.py](tests/unit/test_rdf_emit.py) | Spark Row → rdflib triples round-trip per emitter class. |
| [tests/unit/test_ontology_parses.py](tests/unit/test_ontology_parses.py) | Cheap structural checks: every `.ttl` parses and `shapes.ttl` is loadable by pyshacl. |
| [tests/unit/test_lei_resolver.py](tests/unit/test_lei_resolver.py) | Each rung of the LEI fallback chain + the unresolved bucket. |
| [tests/unit/test_edgar_cleanse.py](tests/unit/test_edgar_cleanse.py) | EDGAR `cleanse` zero-pads CIK and extracts accession; rejects malformed rows. |
| [tests/unit/test_universe_seed.py](tests/unit/test_universe_seed.py) | The semi seed has expected columns, valid segments, and sensible row count. |
| [tests/integration/test_neo4j_smoke.py](tests/integration/test_neo4j_smoke.py) | Live-Neo4j smoke: n10s procedures present, `:Resource(uri)` constraint exists, SHACL validate runs. Skips when Neo4j isn't reachable. |

### `.github/workflows/`

| File | Purpose |
|---|---|
| [.github/workflows/ci.yml](.github/workflows/ci.yml) | Lint + unit tests on Python 3.10 and 3.11; ontology + shapes parse check. |
| [.github/workflows/smoke.yml](.github/workflows/smoke.yml) | Spins up `services: neo4j:` with apoc + n10s, loads `altdata.ttl` + `shapes.ttl` inline, asserts SHACL clean on an empty graph. |

### `docs/`

| File | Purpose |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Component map + dataflow + version pins. |
| [docs/ontology.md](docs/ontology.md) | Why the FIBO subset, schema diagram, why the `:Resource` super-label, SHACL shape catalogue. |
| [docs/shacl.md](docs/shacl.md) | Pre-load and post-load SHACL flow, threshold knobs, how to inspect failures. |
| [docs/cypher_cookbook.md](docs/cypher_cookbook.md) | The eight industry-insight queries with full Cypher. |
| [docs/runbook.md](docs/runbook.md) | First-time setup, common issues, reset procedure. |

### `data/` (gitignored except `samples/`)

| Path | Purpose |
|---|---|
| `data/raw/<dataset>/` | Untouched downloads. |
| `data/staged/<dataset>/` | Spark-cleansed parquet. |
| `data/staged/lookups/` | LEI / CIK / ticker / UEI lookup parquets used by `lei_resolver`. |
| `data/staged/universe/semiconductors.parquet` | The semi universe — broadcast to every pipeline. |
| `data/curated/` | Optional Turtle output for `n10s.rdf.import.fetch` round-trips. |
| `data/rejected/<dataset>/<run>/` | SHACL-rejected rows + JSON conformance report. |
| `data/samples/` | Tiny committed fixtures for tests / CI. |

## License

MIT - see [LICENSE](LICENSE).
