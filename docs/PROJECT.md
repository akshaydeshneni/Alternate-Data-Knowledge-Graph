# Alternate-Data Knowledge Graph — Project Documentation

A FIBO-aligned knowledge graph for the **semiconductor industry**, built from open alternate-data sources, validated with SHACL, and loaded into Neo4j via the Neo4j Spark Connector.

This document is the single reference for how the system is designed, what it ingests, what every file does, and how to run it. For shorter onboarding read [README.md](../README.md); for the eight demo queries see [cypher_cookbook.md](cypher_cookbook.md); for operational gotchas see [runbook.md](runbook.md).

---

## Table of contents

1. [Architecture and design](#1-architecture-and-design)
2. [Tech stack](#2-tech-stack)
3. [Datasets — sources, attributes, meaning](#3-datasets--sources-attributes-meaning)
4. [File-by-file map](#4-file-by-file-map)
5. [How to run](#5-how-to-run)
6. [Design choices and rationale](#6-design-choices-and-rationale)

---

## 1. Architecture and design

### 1.1 Goal

Build a graph that lets you ask buy-side, semiconductor-specific questions like:

- *Which fabless designers depend disproportionately on a single foundry?*
- *Which equipment makers are seeing insider buying clusters at the start of a capex cycle?*
- *Who's been the biggest CHIPS Act beneficiary, rolled up to ultimate parent?*
- *Whose 8-K filings produced the sharpest sentiment shocks?*

The graph fuses seven open data sources into a single FIBO-aligned model.

### 1.2 High-level architecture

```
                  ┌────────────┐
                  │  scripts/  │   raw download (idempotent + rate-limited)
                  │ download_* │
                  └─────┬──────┘
                        │ data/raw/<dataset>/...
                        ▼
                  ┌────────────────┐
                  │  PySpark       │   schema, cleanse, dedup
                  │  ingest_*.py   │
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │  lei_resolver  │   LEI > CIK > ticker > UEI > fuzzy → entity_uri
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │ universe filter│   broadcast(universe.lei) - keep in-scope only
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │  shacl_gate    │   pyshacl, chunked; rejects -> data/rejected/
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │  neo4j_writer  │   Neo4j Spark Connector batched MERGE
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │  Neo4j 5       │   :LegalEntity:Resource, :Filing:Resource, ...
                  │  + n10s + apoc │
                  └─────┬──────────┘
                        │
                        ▼
                  ┌────────────────┐
                  │ n10s.shacl.    │   post-load graph-resident invariants
                  │  validate()    │
                  └────────────────┘
```

### 1.3 End-to-end pipeline lineage

The orchestrator runs **ten** pipeline steps in dependency order. Each step is reachable as a `make` target or as `python -m pipelines.orchestrate --dataset <name>`. Below is the complete code lineage — each step lists the files it touches in order, so you can trace any data point from CSV/XML byte to Neo4j node.

#### Step 0 — `make ontology`

| File | What happens |
|---|---|
| [scripts/download_fibo.sh](../scripts/download_fibo.sh) | Caches the 11 FIBO 2025-Q4 modules into `ontology/fibo/`. |
| [scripts/bootstrap_neo4j.cypher](../scripts/bootstrap_neo4j.cypher) | Creates `:Resource(uri)` constraint, calls `n10s.graphconfig.init`, registers FIBO + altdata namespace prefixes. |
| [scripts/load_ontology.cypher](../scripts/load_ontology.cypher) | Imports each cached FIBO module + [ontology/altdata.ttl](../ontology/altdata.ttl) via `n10s.onto.import.fetch`. |
| [scripts/load_shapes.cypher](../scripts/load_shapes.cypher) | Imports [ontology/shapes.ttl](../ontology/shapes.ttl) via `n10s.validation.shacl.import.fetch`. |

After this step Neo4j knows the schema (FIBO classes + altdata extensions) and the SHACL constraints.

#### Step 1 — `make ingest DATASET=lookups`

| File | What happens |
|---|---|
| [pipelines/orchestrate.py](../pipelines/orchestrate.py) → `run_dataset("lookups")` | Dispatches to `build_ticker_to_cik`. |
| [pipelines/lookups/build_lookups.py](../pipelines/lookups/build_lookups.py) → `build_ticker_to_cik` | GETs `https://www.sec.gov/files/company_tickers.json` with `User-Agent: $SEC_USER_AGENT`, normalizes the `(ticker, cik, title)` triples, writes `data/staged/lookups/ticker_to_cik.parquet`. |

#### Step 2 — `make ingest DATASET=gleif-lookup`

| File | What happens |
|---|---|
| [scripts/download_gleif.sh](../scripts/download_gleif.sh) | Resolves the latest GLEIF golden-copy publication via the GLEIF API and downloads L1 CSV (`lei2.csv`) + L2 CSV (`lei2-rr.csv`) into `data/raw/gleif/`. |
| [pipelines/orchestrate.py](../pipelines/orchestrate.py) → `run_dataset("gleif-lookup")` | Dispatches to `build_lookup`. |
| [pipelines/gleif/ingest_lei_l1.py](../pipelines/gleif/ingest_lei_l1.py) → `build_lookup` | Reads the L1 CSV via PySpark, validates LEIs against ISO 17442 regex, dedups, writes `data/staged/lookups/lei_l1.parquet` (~2.7M rows). **No graph touch.** |

After this step the resolver's fuzzy-name lookup table exists.

#### Step 3 — `make ingest DATASET=universe`

| File | What happens |
|---|---|
| [pipelines/universe/seed_semiconductors.csv](../pipelines/universe/seed_semiconductors.csv) | Curated 78-row CSV: legalName, ticker, cik (where known), country, segment, subsegment. |
| [pipelines/universe/build_universe.py](../pipelines/universe/build_universe.py) → `build` | Reads the seed, calls `lei_resolver.resolve_to_lei`. |
| [pipelines/common/lei_resolver.py](../pipelines/common/lei_resolver.py) → `resolve_to_lei` | Runs the fallback chain: direct LEI → CIK→LEI (no parquet yet, skipped) → ticker→CIK→LEI (uses `ticker_to_cik.parquet` from step 1) → UEI → fuzzy name match against `lei_l1.parquet` from step 2. Adds `entity_uri`, `lei`, `resolution_method`, `resolution_confidence` columns. |
| `build_universe.py` (continued) | Writes `data/staged/universe/semiconductors.parquet`, **emits `data/staged/lookups/cik_to_lei.parquet` as a side effect** for downstream pipelines, calls `neo4j_writer.write_nodes` with labels `:LegalEntity:SemiconductorCompany:Resource`. |
| [pipelines/common/neo4j_writer.py](../pipelines/common/neo4j_writer.py) → `write_nodes` | Connector write with `node.keys=uri`, `batch.size=10000`. |

#### Step 4 — `make ingest DATASET=gleif`

| File | What happens |
|---|---|
| [pipelines/orchestrate.py](../pipelines/orchestrate.py) → `run_dataset("gleif")` | Calls `load_universe_subset` then `ingest_lei_l2.run`. |
| [pipelines/gleif/ingest_lei_l1.py](../pipelines/gleif/ingest_lei_l1.py) → `load_universe_subset` | Reads `lei_l1.parquet` joined to `universe.lei`, validates with SHACL gate, writes `:LegalEntity:Resource` nodes for every universe member. |
| [pipelines/gleif/ingest_lei_l2.py](../pipelines/gleif/ingest_lei_l2.py) → `run` | Reads L2 raw (`lei2-rr.csv`), filters to relationships touching universe LEIs, writes `:HAS_PARENT` edges. |
| [pipelines/common/shacl_gate.py](../pipelines/common/shacl_gate.py) → `validate` | Iterates DataFrame in 5k-row chunks, builds rdflib graph via [rdf_emit.py](../pipelines/common/rdf_emit.py) `emit_legal_entity`, runs `pyshacl.validate(...)`. Failed URIs → `data/rejected/gleif_l1/<run>/`. |

#### Step 5 — `make ingest DATASET=edgar`

| File | What happens |
|---|---|
| [scripts/download_edgar_index.sh](../scripts/download_edgar_index.sh) | Pulls last N quarters of EDGAR `master.idx` into `data/raw/edgar/master/`. Honors SEC's `User-Agent` requirement and 10 req/s limit. |
| [pipelines/edgar/ingest_filings.py](../pipelines/edgar/ingest_filings.py) → `read_master_idx` | `spark.read.text(...)` + filter to lines matching `^\d+\|`, parses the 5-column pipe-delim format. |
| `ingest_filings.py` → `cleanse` | Zero-pads CIK to 10 digits, parses filedDate, extracts the `0001045810-25-000007` accession from filename, validates against regex, dedups. |
| `ingest_filings.py` → `attach_universe` | `df.join(broadcast(universe), on='cik', how='inner')` — keeps only universe-issuer filings. |
| `ingest_filings.py` → `to_graph_rows` | Mints filing IRIs (`altdata:filing/<accession>`), constructs filer URIs (`https://lei.info/<lei>`). |
| [pipelines/common/shacl_gate.py](../pipelines/common/shacl_gate.py) → `validate(emitter='Filing')` | Per-row SHACL using [rdf_emit.py](../pipelines/common/rdf_emit.py) `emit_filing`. |
| [pipelines/common/neo4j_writer.py](../pipelines/common/neo4j_writer.py) → `write_nodes` (per-form-type label set) + `write_relationships` (`FILED_BY`) | Loads `:Filing:AnnualReport:Resource` / `:Filing:QuarterlyReport:Resource` / `:Filing:CurrentReport:Resource` nodes and `:FILED_BY` edges. |

#### Step 6 — `make ingest DATASET=form4`

| File | What happens |
|---|---|
| [scripts/download_form4.sh](../scripts/download_form4.sh) | For each universe CIK, finds Form 4 accessions in the master index (filtered to `--since` date), downloads `primary_doc.xml` for each into `data/raw/form4/`. |
| [pipelines/form4/ingest_form4.py](../pipelines/form4/ingest_form4.py) → `read_form4_xml` | spark-xml read with `rowTag=ownershipDocument`. |
| `ingest_form4.py` → `explode_transactions` | Explodes `nonDerivativeTable.nonDerivativeTransaction` into one row per transaction. |
| `ingest_form4.py` → `cleanse` | Drops null transactions, parses dates and decimals, validates `acquiredDisposed ∈ {A, D}`. |
| `ingest_form4.py` → `attach_universe` | Filters to universe-issuer filings via `cik`. |
| SHACL gate + Neo4j write | `:InsiderTransaction:Resource` nodes + `:Party:Resource` for the reporter + `:BY_INSIDER` and `:OF_ISSUER` edges. |

#### Step 7 — `make ingest DATASET=form13f`

| File | What happens |
|---|---|
| [scripts/download_form13f.sh](../scripts/download_form13f.sh) | For each filer CIK in `scripts/13f_filer_ciks.txt`, downloads `infoTable.xml` for each 13F-HR accession in the master index. |
| [pipelines/form13f/ingest_form13f.py](../pipelines/form13f/ingest_form13f.py) → `read_13f_xml` | spark-xml read with `rowTag=infoTable`. |
| `ingest_form13f.py` → `explode_positions` | Flattens `shrsOrPrnAmt.sshPrnamt` etc. |
| `ingest_form13f.py` → `attach_filer_and_universe` | Joins CUSIP→LEI (gracefully no-ops if `cusip_lookup.parquet` missing), then filters to universe issuers. |
| `ingest_form13f.py` → `attach_filer_lei` | Resolves filer CIK→LEI from `cik_to_lei.parquet`. |
| SHACL gate + Neo4j write | `:HOLDS` edges with `asOfDate, shares, marketValue` properties. |

#### Step 8 — `make ingest DATASET=gdelt`

| File | What happens |
|---|---|
| [scripts/download_gdelt_window.sh](../scripts/download_gdelt_window.sh) | Resolves GDELT 2.0 GKG files for `--from`/`--to` from the master file list, downloads each into `data/raw/gdelt/`. |
| [pipelines/gdelt/ingest_gkg.py](../pipelines/gdelt/ingest_gkg.py) → `read_gkg` | spark.read.csv with `sep="\t"`, no header, 27-column GDELT 2.1 schema. |
| `ingest_gkg.py` → `to_articles` | Projects out `gkgRecordId`, `publishedAt` (from `DATE`), `sourceUrl` (from `DocumentIdentifier`), `orgs` (from `V2Organizations`), `tone` (first comma-separated value of `V2Tone`). |
| `ingest_gkg.py` → `explode_orgs` | Splits `orgs` on `;`, takes the part before the comma (offset is dropped). |
| `ingest_gkg.py` → `match_universe` | **Word-token matcher** — drops corporate suffixes (CORP/INC/LTD/...), then matches `key_tokens.issubset(article_tokens)` or `ticker in article_tokens`. Avoids INTEL→INTELLIGENT collisions. |
| `ingest_gkg.py` → `to_article_nodes` / `to_mentions` / `to_sentiment_signals` | Builds three DataFrames: per-article, per-mention, per-day aggregated sentiment. |
| SHACL gate + Neo4j write | `:NewsArticle:Resource` nodes, `:MENTIONS` edges, `:SentimentSignal:Signal:Resource` nodes (one per `(LegalEntity, asOfDate)`), `:ABOUT` edges. |

#### Step 9 — `make ingest DATASET=usaspending`

| File | What happens |
|---|---|
| [scripts/download_usaspending.sh](../scripts/download_usaspending.sh) | POSTs to `api.usaspending.gov/api/v2/bulk_download/awards/` with NAICS 334413/333242/334412 filters; polls status; unzips into `data/raw/usaspending/`. |
| [pipelines/usaspending/ingest_awards.py](../pipelines/usaspending/ingest_awards.py) → `read_awards` / `cleanse` | CSV read; renames USAspending columns to project canonical names; filters to semi NAICS; casts numeric fields. |
| `ingest_awards.py` → `resolve_to_lei` | Calls [lei_resolver](../pipelines/common/lei_resolver.py) with `name_col + uei_col + country_col`. |
| `ingest_awards.py` → `filter_universe` | Joins on `lei` against `universe.parquet`. |
| SHACL gate + Neo4j write | `:ContractAward:Resource` nodes + `:AWARDED_TO` edges. |

#### Step 10 — `make ingest DATASET=opensupplyhub`

| File | What happens |
|---|---|
| [scripts/download_opensupplyhub.sh](../scripts/download_opensupplyhub.sh) | Downloads facility CSVs per manufacturing-hub country (TW, KR, CN, JP, US, DE, IL, SG, MY, PH, TH, VN). |
| [pipelines/opensupplyhub/ingest_facilities.py](../pipelines/opensupplyhub/ingest_facilities.py) → `cleanse` / `filter_semi_relevant` | Normalizes os_id, country to ISO-2, filters to hub countries with semiconductor-relevant name hints (FAB, FOUNDRY, WAFER, ...). |
| `ingest_facilities.py` → `attach_operator` | UDF substring-matches contributors / facility name against universe legalName / ticker. |
| SHACL gate + Neo4j write | `:Facility:Resource` nodes + `:OPERATES` edges (when an operator was matched). |

#### Step 11 — `make validate`

| File | What happens |
|---|---|
| Neo4j (via `cypher-shell`) | `CALL n10s.validation.shacl.validate() YIELD severity, count(*)` — graph-resident SHACL pass over everything just loaded. Any `Violation` rows fail the step. |

### 1.4 Why this dependency order is non-negotiable

- `lookups` and `gleif-lookup` must run **before** `universe` because the resolver's ticker and fuzzy-name rungs depend on those parquets.
- `universe` must run **before** every other dataset pipeline because each one filters its raw rows against `data/staged/universe/semiconductors.parquet`.
- `gleif` (universe-filtered L1 graph load + L2 relationships) must run **before** `edgar`, `form4`, `form13f`, `gdelt`, `usaspending`, `opensupplyhub` because their relationship writes use Neo4j Spark Connector `relationship.{source,target}.save.mode=Match`, which requires the `:LegalEntity` endpoint nodes to already exist in Neo4j.

`make ingest-all` and [scripts/bootstrap.sh](../scripts/bootstrap.sh) encode this order.

### 1.5 Two-layer SHACL validation

Every dataset gets validated **twice**:

1. **Pre-load (Spark, [shacl_gate.py](../pipelines/common/shacl_gate.py))** — chunks the DataFrame, converts each chunk to an rdflib graph via [rdf_emit.py](../pipelines/common/rdf_emit.py), runs `pyshacl.validate`, splits valid/rejected, persists rejected rows + JSON conformance report. Catches per-row issues (bad LEI format, missing required field, out-of-range tone) cheaply, before they hit Neo4j.
2. **Post-load (Neo4j, `n10s.validation.shacl.validate()`)** — runs after every dataset. Catches graph-resident invariants — for example, "every `Filing` must point at a `LegalEntity` that exists in the graph". These are invariants you can only check once cross-row joins exist.

If either layer fails, the orchestrator step fails. CI smoke (`.github/workflows/smoke.yml`) asserts an empty violation set on the sample fixture.

---

## 2. Tech stack

| Layer | Component | Version | Role |
|---|---|---|---|
| **Graph DB** | Neo4j Community | 5.20 | Property graph, Cypher engine. Community is sufficient — POC doesn't need RBAC or multi-DB. |
| **Graph plugins** | n10s (neosemantics) | 5.x (matches Neo4j minor) | RDF / OWL / SKOS / SHACL toolkit. Imports the FIBO ontology, validates SHACL. |
| **Graph plugins** | apoc | 5.x | Required by some n10s features and for `apoc.periodic.iterate` batched writes. |
| **Compute** | Apache Spark | 3.5.1 (Bitnami image) | PySpark pipeline runtime. |
| **Connector** | Neo4j Spark Connector | 5.3.2 (Spark 3, Scala 2.12) | Bidirectional Spark ↔ Neo4j. We use it for batched node + relationship writes (`relationship.save.strategy=keys`). |
| **XML reader** | spark-xml | 0.18.0 | Form 4 + Form 13F XBRL parsing inside PySpark. |
| **Ontology toolchain** | rdflib | 7.x | Build rdflib graphs in the Spark driver for chunked SHACL. |
| **SHACL** | pyshacl | 0.26+ | Pre-load constraint validation. |
| **Ontology base** | FIBO 2025-Q4 Production | — | 11-module subset, cached locally as Turtle. |
| **Notebook UI** | Jupyter (PySpark) | jupyter/pyspark-notebook:spark-3.5.1 | Demo notebook + ad-hoc analysis. Custom image pre-installs the connector + spark-xml jars. |
| **Driver code** | Python | 3.10 / 3.11 | All pipelines, orchestrator, SHACL gate. |
| **Helpers** | rapidfuzz | 3.6+ | Fuzzy name matching in the LEI resolver. |
| **Helpers** | pandas + pyarrow | 2.x / 15-19 | Lookup-parquet building (`build_lookups.py`), pyspark `pandas_udf`. |
| **Container runtime** | Docker Compose | 2.x | Brings up Neo4j + Spark master/worker + Jupyter (+ optional MinIO). |
| **CI** | GitHub Actions | — | Lint + unit tests on Python 3.10/3.11; smoke on a live Neo4j 5.20 service. |
| **Optional storage** | MinIO | RELEASE.2024-12-13 | s3a-compatible object store, off by default (`--profile storage`). |

### Pinned package coordinates

```text
org.neo4j:neo4j-connector-apache-spark_2.12:5.3.2_for_spark_3
com.databricks:spark-xml_2.12:0.18.0
neo4j:5.20-community
bitnami/spark:3.5.1
jupyter/pyspark-notebook:spark-3.5.1
```

Pinning matters: Spark 3.5 ships Scala 2.12, so the connector and spark-xml jars must be the `_2.12` builds. n10s + apoc are version-matched to Neo4j by the `NEO4J_PLUGINS` env var.

---

## 3. Datasets — sources, attributes, meaning

Every dataset is filtered to the curated **semi universe** (~80 public companies in [pipelines/universe/seed_semiconductors.csv](../pipelines/universe/seed_semiconductors.csv)) before SHACL validation and Neo4j load.

### 3.1 Universe seed

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| Curated CSV in this repo | CSV | 78 rows | n/a | manual |

| Column | Meaning |
|---|---|
| `legalName` | Canonical legal name (uppercase). Used for fuzzy match against GLEIF L1. |
| `ticker` | Equity ticker symbol or local-exchange equivalent (e.g. `TSM`, `005930KS`, `1347HK`). |
| `cik` | SEC Central Index Key, 10-digit zero-padded (blank for non-SEC issuers and entities I couldn't verify with high confidence). |
| `country` | ISO 3166-1 alpha-2 country code. |
| `segment` | One of `Designer`, `Foundry`, `IDM`, `Equipment`, `Materials`, `OSAT`, `EDA`. Used by the cookbook queries to scope each insight. |
| `subsegment` | Finer-grained label (`GPU`, `LeadingEdge`, `Memory`, `Lithography`, ...). |

### 3.2 GLEIF Level 1 (legal-entity records)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| `goldencopy.gleif.org/api/v2/concatenated-files/lei2/latest` | CSV (in zip) | ~2.7M rows, ~1.5 GB unzipped | None published | Daily |

GLEIF (Global Legal Entity Identifier Foundation) maintains the ISO 17442 LEI registry. Every globally-registered legal entity gets a 20-character alphanumeric LEI.

| Column (canonical) | Meaning | Used as |
|---|---|---|
| `LEI` | ISO 17442 identifier, regex `^[A-Z0-9]{18}[0-9]{2}$` | Primary key for every `:LegalEntity` node. |
| `Entity.LegalName` | Legal name as registered with the LOU | `legalName` property + fuzzy-match anchor. |
| `Entity.LegalAddress.Country` | ISO-2 country | Country-prefix blocking for fuzzy match. |
| `Entity.LegalJurisdiction` | e.g. `US-DE` | `jurisdiction` property. |
| `Entity.EntityStatus` | `ACTIVE` / `INACTIVE` | `status` property. |
| `Registration.RegistrationStatus` | `ISSUED` / `LAPSED` / `RETIRED` etc. | `registrationStatus` property. |

### 3.3 GLEIF Level 2 (parent / ultimate-parent relationships)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| Same API as L1, `rr` file | CSV (in zip) | ~2.5M edges | None | Daily |

| Column | Meaning | Used as |
|---|---|---|
| `Relationship.StartNode.NodeID` | Child LEI | `:HAS_PARENT` source |
| `Relationship.EndNode.NodeID` | Parent LEI | `:HAS_PARENT` target |
| `Relationship.RelationshipType` | `IS_DIRECTLY_CONSOLIDATED_BY` or `IS_ULTIMATELY_CONSOLIDATED_BY` | Edge `type` property |
| `Relationship.RelationshipStatus` | `ACTIVE` / `INACTIVE` | Edge `status` property |
| `Relationship...StartDate` | When the relationship became valid | Edge `startDate` |

### 3.4 SEC EDGAR filings (10-K / 10-Q / 8-K)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| `sec.gov/Archives/edgar/full-index/<YYYY>/QTR<n>/master.idx` | Pipe-delimited text with 11-line header | ~500k filings/quarter (all forms); ~5k after universe + form-type filter, last 8 quarters | 10 req/s, mandatory `User-Agent: name email@example.com` | Daily |

| Column (parsed) | Meaning |
|---|---|
| `cik` | Filer's SEC CIK (zero-padded to 10). |
| `company` | Company name as it appeared on the filing (raw, not canonical). |
| `formType` | `10-K`, `10-K/A`, `10-Q`, `10-Q/A`, `8-K`, `8-K/A`. |
| `filedDate` | Filing date (UTC). |
| `filename` | Path under `sec.gov/Archives/...`; the accession number `0001045810-25-000007` is extracted from it. |
| **Derived** `accession` | The 18-character accession number — primary key for `:Filing` nodes. |
| **Derived** `primaryDocUrl` | Full URL to the filing index page. |

10-K = annual report, 10-Q = quarterly, 8-K = current report (material events).

### 3.5 SEC Form 4 (insider transactions)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| EDGAR full-index → per-filing `primary_doc.xml` | XBRL/XML | ~500k Form 4 filings/year (all issuers); ~5–10k after universe filter, 24-month window | 10 req/s + UA | Daily |

Form 4 is filed when an insider buys or sells the issuer's securities. Each filing contains one or more transactions.

| XPath / field | Meaning | Used as |
|---|---|---|
| `issuer/issuerCik` | Issuing company's CIK | universe filter key |
| `issuer/issuerName` | Issuer name | (kept for human readability) |
| `reportingOwner/reportingOwnerId/rptOwnerCik` | Insider's CIK | builds `:Party` node |
| `reportingOwner/reportingOwnerId/rptOwnerName` | Insider's name | `:Party.legalName` |
| `nonDerivativeTable/nonDerivativeTransaction/transactionDate/value` | Transaction date | `:InsiderTransaction.transactionDate` |
| `.../transactionCoding/transactionCode` | One of P/S/A/D/F/M/G/I/J/K/L/U/V/W/X/Z (purchase / sale / award / disposed / payment of tax / 5500 ESPP / etc.) | `:InsiderTransaction.transactionCode` |
| `.../transactionAmounts/transactionShares/value` | Share count | `:InsiderTransaction.transactionShares` |
| `.../transactionAmounts/transactionPricePerShare/value` | Price per share | `:InsiderTransaction.transactionPrice` |
| `.../transactionAmounts/transactionAcquiredDisposedCode/value` | `A` (acquired) or `D` (disposed) | `:InsiderTransaction.acquiredDisposed` |
| `.../securityTitle/value` | e.g. "Common Stock" | `:InsiderTransaction.securityTitle` |

### 3.6 SEC Form 13F-HR (institutional holdings)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| EDGAR per-filing `infoTable.xml` | XBRL/XML | ~5k filers × 4 quarters × ~500 holdings ≈ 10M position-rows/year industry-wide; ~50–100k after universe filter | 10 req/s + UA | Quarterly (45-day delay) |

13F is filed by institutional investment managers with > $100M AUM. One row per held security.

| Field | Meaning | Used as |
|---|---|---|
| `nameOfIssuer` | Issuer name | (kept for diagnostics) |
| `titleOfClass` | e.g. "COMMON STOCK" | `securityClass` (kept) |
| `cusip` | 9-character CUSIP | Maps to issuer LEI via OpenFIGI lookup |
| `value` | Position value (in thousands USD on older filings, USD on newer) | `:HOLDS.marketValue` |
| `shrsOrPrnAmt/sshPrnamt` | Share count | `:HOLDS.shares` |
| `shrsOrPrnAmt/sshPrnamtType` | `SH` (shares) or `PRN` (principal) | `sharesType` (kept) |
| **Derived** `filerCik` | Extracted from the file path | maps to filer LEI via `cik_to_lei.parquet` |
| **Derived** `accession` | From file path | `:HOLDS.accession` |

### 3.7 GDELT GKG 2.0 (news + sentiment)

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| `data.gdeltproject.org/gdeltv2/<YYYYMMDDHHMMSS>.gkg.csv.zip` | TSV (in zip) | 50–100 MB/day; whole archive is TB-scale | None published | Every 15 minutes |

GDELT GKG = Global Knowledge Graph. Every article processed by GDELT becomes one row with extracted entities, themes, locations, tone, etc.

| Column | Meaning | Used as |
|---|---|---|
| `GKGRECORDID` | Unique record id (`<timestamp>-<hash>`) | `:NewsArticle.gkgRecordId` (primary key) |
| `DATE` | Publish timestamp `YYYYMMDDHHMMSS` | `:NewsArticle.publishedAt` |
| `DocumentIdentifier` | Source URL | `:NewsArticle.sourceUrl` |
| `V2Organizations` | `name1,offset1;name2,offset2;...` | exploded → `match_universe` UDF → universe LEI |
| `V2Tone` | `tone,positive_score,negative_score,polarity,activity_ref_density,...` (comma-separated) | first value is `tone` ∈ [-100, 100] |
| `V2Themes` | GDELT taxonomy themes | (currently unused; could filter for ECON_*) |

The `:SentimentSignal` nodes are aggregates: per `(LegalEntity, asOfDate)` we average tone across all articles mentioning that entity that day. This keeps node count bounded regardless of news volume.

### 3.8 USAspending federal contract awards

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| `api.usaspending.gov/api/v2/bulk_download/awards/` (POST) | CSV (in zip) | ~10M prime-contract rows/year industry-wide; ~5–20k after NAICS + universe filter | None published | Daily |

| Column (USAspending → canonical) | Meaning |
|---|---|
| `naics_code` → `naics` | North American Industry Classification System code. Filter: 334413 (semi devices), 333242 (semi machinery), 334412 (bare PCB), 334418, 334419. |
| `recipient_name` → `name` | Recipient legal name |
| `recipient_uei` → `uei` | Unique Entity Identifier (replacing DUNS) |
| `recipient_country_code` → `country` | ISO-2 |
| `award_id_piid` → `award_id` | Procurement instrument ID — primary key |
| `total_obligated_amount` → `totalObligated` | USD obligated across all modifications |
| `period_of_performance_start_date` → `periodOfPerformanceStart` | Start date |
| `product_or_service_code` → `psc` | Product/service code (kept) |

### 3.9 OpenSupplyHub facilities

| Source | Format | Volume | Rate limit | Refresh |
|---|---|---|---|---|
| `opensupplyhub.org/facilities/?format=csv&countries=<cc>` | CSV / GeoJSON | ~1.3M facilities globally; ~1–5k after country + name filter | API key recommended (rate-limited otherwise) | Daily |

| Column → canonical | Meaning |
|---|---|
| `os_id` → `osId` | OpenSupplyHub global facility ID — primary key |
| `name` | Facility name |
| `country_code` → `country` | ISO-2 |
| `lat` / `lng` → `lat` / `lon` | Geo-coords |
| `contributors` | Comma-separated list of OS Hub contributors who reported the facility (sometimes includes the operator's name) |

The pipeline filters to manufacturing-hub countries (`TW, KR, CN, JP, US, DE, IL, SG, MY, PH, TH, VN`) AND requires the name to contain a semi-relevant token (`SEMICONDUCTOR`, `FAB`, `FOUNDRY`, `WAFER`, `CHIP`, `PACKAGING`, ...).

---

## 4. File-by-file map

```
.
├── README.md                     - High-level overview, runbook, file list
├── docs/                         - Long-form documentation
│   ├── PROJECT.md                - This file
│   ├── architecture.md           - Component map + dataflow + version pins
│   ├── ontology.md               - FIBO subset rationale + altdata extension
│   ├── shacl.md                  - Pre/post SHACL flow + threshold knobs
│   ├── cypher_cookbook.md        - The eight industry-insight queries
│   └── runbook.md                - First-time setup, common issues, reset
├── Makefile                      - All operator commands (up/down/ontology/ingest/...)
├── docker-compose.yml            - Neo4j + Spark + Jupyter (+ optional MinIO)
├── pyproject.toml                - Python pkg metadata, deps, ruff/pytest cfg
├── .env.example                  - Template for required env vars
├── .gitignore                    - Excludes data/, .venv, build artifacts
├── LICENSE                       - MIT
│
├── docker/jupyter/
│   ├── Dockerfile                - Extends jupyter/pyspark-notebook:spark-3.5.1
│   │                               pre-installs neo4j connector + spark-xml jars
│   └── requirements.txt          - rdflib, pyshacl, neo4j, rapidfuzz, ...
│
├── ontology/
│   ├── prefixes.ttl              - Centralized RDF prefix bindings
│   ├── altdata.ttl               - Project ontology extending FIBO with
│   │                               Filing, InsiderTransaction, NewsArticle,
│   │                               SentimentSignal, ContractAward, Facility,
│   │                               SemiconductorCompany
│   ├── shapes.ttl                - SHACL constraints (LEI regex, NAICS, tone,
│   │                               cardinality, datatype)
│   ├── README.md                 - FIBO subset rationale
│   └── fibo/                     - Cached FIBO 2025-Q4 Turtle (downloaded by
│                                   scripts/download_fibo.sh into 11 modules:
│                                   LegalPersons, LEIEntities, FormalBusinessOrganizations,
│                                   Corporations, FinancialServicesEntities, RegulatoryAgencies,
│                                   Equities, Bonds, FormalOrganizations, Parties, Relations)
│
├── scripts/
│   ├── bootstrap.sh              - One-shot end-to-end runner
│   ├── healthcheck.sh            - Polls Neo4j/Spark/Jupyter URLs after make up
│   ├── bootstrap_neo4j.cypher    - Constraint, n10s.graphconfig.init, prefixes
│   ├── load_ontology.cypher      - n10s.onto.import.fetch for each FIBO + altdata
│   ├── load_shapes.cypher        - n10s.validation.shacl.import.fetch shapes
│   ├── download_fibo.sh          - Caches FIBO Turtle into ontology/fibo/
│   ├── download_gleif.sh         - Resolves GLEIF golden-copy URLs, downloads L1 + L2
│   ├── download_edgar_index.sh   - Last N quarters of master.idx with proper UA
│   ├── download_form4.sh         - Form 4 XML bodies for universe CIKs (--since, --max)
│   ├── download_form13f.sh       - infoTable.xml for filers in 13f_filer_ciks.txt
│   ├── 13f_filer_ciks.txt        - Curated top-20 institutional filers
│   ├── download_gdelt_window.sh  - GKG TSVs for --from/--to date range
│   ├── download_usaspending.sh   - POST to bulk-download API, poll, unzip
│   └── download_opensupplyhub.sh - Facility CSVs per hub country
│
├── pipelines/
│   ├── orchestrate.py            - CLI dispatcher: python -m pipelines.orchestrate --dataset <X>
│   │
│   ├── common/
│   │   ├── iri.py                - Canonical IRI minting (LEI, CIK, accession, etc.)
│   │   ├── spark_session.py      - SparkSession factory pre-wired with connector + spark-xml
│   │   ├── neo4j_writer.py       - write_nodes / write_relationships / write_query
│   │   ├── lei_resolver.py       - LEI fallback chain (direct -> CIK -> ticker -> UEI -> fuzzy -> unresolved)
│   │   ├── rdf_emit.py           - Per-class Spark Row -> rdflib triples emitters
│   │   └── shacl_gate.py         - Chunked pyshacl validator with rejected/parquet output
│   │
│   ├── lookups/
│   │   └── build_lookups.py      - Builds ticker_to_cik.parquet (SEC company_tickers.json)
│   │                               + helpers for cusip_lookup.parquet (OpenFIGI)
│   │
│   ├── universe/
│   │   ├── build_universe.py     - Resolves seed -> LEIs, writes universe.parquet
│   │   │                          + cik_to_lei.parquet, loads :SemiconductorCompany
│   │   └── seed_semiconductors.csv - 78 curated public semis
│   │
│   ├── gleif/
│   │   ├── ingest_lei_l1.py      - build_lookup (lei_l1.parquet) + load_universe_subset
│   │   └── ingest_lei_l2.py      - Universe-touching parent edges -> :HAS_PARENT
│   │
│   ├── edgar/ingest_filings.py   - master.idx -> :Filing (subtyped) + :FILED_BY
│   ├── form4/ingest_form4.py     - Form 4 XML -> :InsiderTransaction + :BY_INSIDER + :OF_ISSUER
│   ├── form13f/ingest_form13f.py - 13F infoTable -> :HOLDS edges
│   ├── gdelt/ingest_gkg.py       - GKG -> :NewsArticle, :MENTIONS, :SentimentSignal, :ABOUT
│   ├── usaspending/ingest_awards.py - Awards -> :ContractAward + :AWARDED_TO
│   └── opensupplyhub/ingest_facilities.py - Facilities -> :Facility + :OPERATES
│
├── notebooks/
│   ├── 00_setup_and_ontology.ipynb - Stack health + ontology smoke
│   └── 02_alpha_queries.ipynb      - Eight industry-insight queries (the demo)
│
├── tests/
│   ├── conftest.py               - Session-scoped local[2] Spark fixture
│   ├── unit/
│   │   ├── test_iri.py           - LEI/CIK/accession validation + IRI minting
│   │   ├── test_rdf_emit.py      - Spark Row -> rdflib triples per emitter
│   │   ├── test_ontology_parses.py - All .ttl parse, shapes pyshacl-loadable
│   │   ├── test_lei_resolver.py  - Each fallback rung + unresolved bucket
│   │   ├── test_edgar_cleanse.py - cleanse zero-pads CIK, parses accession;
│   │   │                          read_master_idx skips header on real fixture
│   │   ├── test_universe_seed.py - Schema, valid segments, row count
│   │   └── test_gdelt_matcher.py - INTEL must NOT match INTELLIGENT MACHINES
│   └── integration/test_neo4j_smoke.py - Live Neo4j: n10s present, shapes work
│
├── .github/workflows/
│   ├── ci.yml                    - Lint + unit tests on Python 3.10/3.11
│   └── smoke.yml                 - services: neo4j: 5.20 + n10s + apoc, smoke
│
└── data/                         - .gitignored except samples/
    ├── raw/<dataset>/            - Untouched downloads
    ├── staged/<dataset>/         - Spark-cleansed parquet
    ├── staged/lookups/           - LEI / CIK / ticker / UEI lookup parquets
    ├── staged/universe/          - The semi universe broadcast set
    ├── curated/                  - Optional Turtle for n10s.rdf.import round-trips
    ├── rejected/<dataset>/<run>/ - SHACL rejects + JSON conformance reports
    └── samples/                  - Tiny committed fixtures
        ├── gleif/lei2.csv        - 10 universe-relevant LEIs for tests/CI
        └── edgar/master/2025QTR1.idx - 12 real filings for tests/CI
```

### 4.1 What the key files contain (deep dive)

#### Common modules

- **[pipelines/common/iri.py](../pipelines/common/iri.py)** — pure functions that mint canonical IRIs for every node type: `lei_uri(lei)` → `https://lei.info/<LEI>`, `filing_uri(accession)` → `altdata:filing/<accession>`, etc. Centralizing IRI shape is what makes the connector's `Match` mode actually deduplicate across pipeline runs. Validation regexes for LEI (ISO 17442) and accession numbers live here too.

- **[pipelines/common/spark_session.py](../pipelines/common/spark_session.py)** — `build_spark(app_name)` returns a pre-wired SparkSession. Adds the connector and spark-xml package coordinates, sets sane shuffle defaults, lets env vars override.

- **[pipelines/common/neo4j_writer.py](../pipelines/common/neo4j_writer.py)** — three thin wrappers:
  - `write_nodes(df, labels, keys)` for node MERGE.
  - `write_relationships(df, rel_type, source_*, target_*, ...)` using `relationship.save.strategy=keys` and endpoints in `Match` mode.
  - `write_query(df, query)` escape hatch for `apoc.periodic.iterate` when you need to bypass per-batch transaction limits.

- **[pipelines/common/lei_resolver.py](../pipelines/common/lei_resolver.py)** — `resolve_to_lei(df, ResolverInputs)` adds `(entity_uri, lei, resolution_method, resolution_confidence)` columns. Fallback chain:
  1. direct LEI (confidence 1.0)
  2. CIK → LEI via `cik_to_lei.parquet` (0.99)
  3. ticker → CIK → LEI via `ticker_to_cik.parquet` + `cik_to_lei.parquet` (0.97)
  4. UEI → LEI via `uei_to_lei.parquet` (0.95)
  5. fuzzy name match (rapidfuzz `token_set_ratio` ≥ 92, country-blocked)
  6. unresolved → deterministic SHA-1 IRI under `altdata:unresolved/`

- **[pipelines/common/rdf_emit.py](../pipelines/common/rdf_emit.py)** — per-class emitter functions. Each takes a dict-shaped row and yields triples. `EMITTERS` registry maps emitter names (`LegalEntity`, `Filing`, `InsiderTransaction`, ...) to the function. Used by `shacl_gate.validate(emitter=...)`.

- **[pipelines/common/shacl_gate.py](../pipelines/common/shacl_gate.py)** — `validate(df, emitter, dataset, ...)`:
  1. Optional sample (default 100% for small datasets, 10% for high-volume).
  2. Iterates the DataFrame in 5,000-row chunks via `toLocalIterator()`.
  3. Builds an in-memory rdflib graph per chunk via the emitter.
  4. Runs `pyshacl.validate(data_graph, shacl_graph, inference="rdfs", advanced=True)`.
  5. Splits valid / rejected by failing focus-node URIs.
  6. Persists rejected rows + JSON conformance report.
  7. Raises `RuntimeError` if rejection rate exceeds threshold.

#### Per-dataset pipelines

Each `pipelines/<dataset>/ingest_*.py` module follows the same shape:
1. `read_*` — Spark reader with the dataset's native format and option set.
2. `cleanse` — schema normalization, validation regex, dedup.
3. `attach_universe` (or `match_universe`) — broadcast join against `universe.parquet`.
4. `to_graph_rows` — column projection + IRI minting.
5. `run` — orchestrator entry point that wires steps 1–4 together, calls `shacl_gate.validate`, then `neo4j_writer.write_*`.
6. `main` — `argparse` CLI for ad-hoc invocation.

This shape is intentional. Once you understand one ingest module you can read all seven in 30 minutes.

---

## 5. How to run

### 5.1 Single-command run (recommended for first time)

```bash
cp .env.example .env
$EDITOR .env                         # set NEO4J_PASSWORD, JUPYTER_TOKEN, SEC_USER_AGENT
make bootstrap                        # full end-to-end pipeline (~30-90 min depending on machine)
# OR for a faster first run:
make bootstrap-quick                  # smaller raw-data windows
```

`make bootstrap` runs [scripts/bootstrap.sh](../scripts/bootstrap.sh) which executes six phases:
1. Cache FIBO ontology (`scripts/download_fibo.sh`)
2. Bring up the stack (`make up`)
3. Bootstrap n10s + load ontology + load shapes (`make ontology`)
4. Download every dataset's raw files in parallel-safe order
5. `make ingest-all` — runs all ten pipeline steps in dependency order
6. `make validate` — final SHACL pass

The script is idempotent. If a phase fails, fix the issue and re-run — it skips already-cached files and won't redo work.

### 5.2 Step-by-step (recommended for development / debugging)

```bash
# --- Setup ---
cp .env.example .env && $EDITOR .env
scripts/download_fibo.sh

# --- Stack ---
make up
make ontology

# --- Lookups + universe ---
make lookups                                                       # ticker_to_cik.parquet
scripts/download_gleif.sh                                          # ~1.5 GB, 5 min
make ingest DATASET=gleif-lookup                                   # lei_l1.parquet
make ingest DATASET=universe                                       # :SemiconductorCompany + cik_to_lei.parquet

# --- Per-dataset (each is independent after universe) ---
make ingest DATASET=gleif                                          # :LegalEntity universe-filtered + :HAS_PARENT
scripts/download_edgar_index.sh 8 && make ingest DATASET=edgar
scripts/download_form4.sh --since 2024-01-01 && make ingest DATASET=form4
scripts/download_form13f.sh && make ingest DATASET=form13f
scripts/download_gdelt_window.sh --from 2025-04-01 --to 2025-05-01 && make ingest DATASET=gdelt
scripts/download_usaspending.sh 2024-01-01 2025-12-31 && make ingest DATASET=usaspending
scripts/download_opensupplyhub.sh && make ingest DATASET=opensupplyhub

# --- Validate + demo ---
make validate
make demo                                                          # prints Jupyter URL
```

### 5.3 What you get after a successful run

- **Neo4j browser** at <http://localhost:7474> (user `neo4j`, password from `.env`).
- **Spark UI** at <http://localhost:8080>.
- **Jupyter** at <http://localhost:8888> (token from `.env`). Open [notebooks/02_alpha_queries.ipynb](../notebooks/02_alpha_queries.ipynb).

### 5.4 Resetting state

```bash
make down                                       # stops + removes volumes
rm -rf data/raw data/staged data/rejected       # wipe local caches too
make bootstrap                                  # start over
```

### 5.5 Inspecting failures

- Pre-load SHACL rejects: `data/rejected/<dataset>/<run>/{rejected.parquet,report.json}`.
- Post-load SHACL: `make validate` returns a `severity, count(*)` table.
- Container logs: `make logs SVC=neo4j` (or `spark-master`, `jupyter`).
- Spark job UI: <http://localhost:8080> while a pipeline is running.

### 5.6 Make targets summary

| Target | Purpose |
|---|---|
| `make bootstrap` | One-shot full pipeline. |
| `make bootstrap-quick` | Same with smaller raw-data windows. |
| `make up` / `make down` | Compose lifecycle. |
| `make ps` / `make logs SVC=...` | Inspect containers. |
| `make ontology` | Bootstrap n10s + load FIBO + altdata + shapes. |
| `make lookups` | Build SEC ticker→CIK lookup. |
| `make universe` | Build the semi universe (resolves LEIs, loads `:SemiconductorCompany`). |
| `make ingest DATASET=<name>` | Run a single pipeline. |
| `make ingest-all` | Run all ten pipeline steps in dependency order. |
| `make validate` | Re-run SHACL on the loaded graph. |
| `make demo` | Print the Jupyter URL for `02_alpha_queries.ipynb`. |
| `make test` | Unit tests (no Docker required). |
| `make smoke` | Integration tests against the running stack. |
| `make lint` / `make fmt` | Ruff lint / format. |
| `make clean` | Remove derived data + caches (keeps raw/). |

---

## 6. Design choices and rationale

### 6.1 Why semiconductors, not "all of finance"

The Point72-style alt-data role is broad, but a graph that says something interesting beats a graph that says nothing about everything. Semiconductors fit a graph particularly well:

- The supply chain is heavily concentrated (TSMC, Samsung, GlobalFoundries, Intel) — clean to model and answer real questions about.
- Equipment / fab / OSAT / EDA tiers map naturally to graph segments.
- CHIPS Act gives a recent, traceable government-spending angle via USAspending.
- Dense insider trading + 13F coverage thanks to all major names being SEC-registered.

The universe filter lets us prove the architecture end-to-end without pretending we modeled every public company on the planet.

### 6.2 Why FIBO 2-tier (FIBO + altdata extension)

FIBO is opinionated about what a `LegalEntity` or `RegulatoryAgency` is, and reusing those classes keeps us interoperable with anyone else's FIBO-aware tooling. But FIBO doesn't model:
- per-form-type filings tied to SEC's taxonomy
- per-row insider transactions
- news articles + sentiment
- federal contract awards
- production facilities
- a "semiconductor company" segment

Adding these as `altdata:` subclasses of the closest FIBO concept gets the inheritance for free without bloating FIBO. The 11 modules we cache cover ~250–400 classes (out of FIBO's ~2,400) and exclude everything we don't reference (Loans, Derivatives, Indices, Corporate Actions...).

### 6.3 Why SHACL twice (pre-load and post-load)

- Pre-load is **per-row**: catches "this LEI fails ISO 17442" or "tone out of range" cheaply, before Neo4j gets dirty.
- Post-load is **graph-resident**: catches "every Filing must point at a LegalEntity that exists" — invariants only meaningful with cross-row joins.

Running both costs little (post-load query is fast against indexed `Resource(uri)`) and catches different bug classes.

### 6.4 Why the universe filter approach

Every pipeline filters its raw rows against the ~80-row universe before SHACL or Neo4j load. Two reasons:
1. **Performance** — GDELT alone is TB-scale; 13F is millions of rows/quarter. Without an early universe filter, the SHACL gate would dominate runtime.
2. **Focus** — the cookbook queries return interesting results because the graph is dense around semis. A general financial KG would dilute every answer.

The trade-off: adding a non-semi entity later means re-running every dataset for that entity. For a portfolio POC this is fine.

### 6.5 Why entity resolution Spark-side, not in Neo4j

Three reasons:
1. **Determinism** — the resolver runs the same fallback chain in unit tests and in production.
2. **Performance** — broadcast joins against pre-built lookup parquets are 10–100× faster than per-row Cypher MERGE+resolve calls.
3. **Auditability** — the `resolution_method` and `resolution_confidence` properties land on the graph node, so analysts can filter "give me only direct-LEI matches" or "only fuzzy-confidence > 0.95".

### 6.6 Why the Neo4j Spark Connector vs. n10s `rdf.import` round-trip

The connector with `relationship.save.strategy=keys` + `Match` mode endpoints is 5–10× faster than streaming RDF through `n10s.rdf.import.fetch`. The trade-off is we lose some of the RDF fidelity (lang tags, blank nodes), which we don't need for this POC. n10s import is reserved for tiny reference datasets like GLEIF L2 where round-tripping through Turtle preserves semantics cleanly.

### 6.7 Why `:Resource` super-label on every node

n10s requires every node participating in RDF semantics to share a single super-label so the unique-URI constraint can apply uniformly: `CREATE CONSTRAINT FOR (r:Resource) REQUIRE r.uri IS UNIQUE`. We write nodes with composite labels like `:LegalEntity:SemiconductorCompany:Resource`. With `applyNeo4jNaming:true` the user-facing label names stay readable (no `fiboBeLeLp__LegalEntity`).

### 6.8 Why local Docker over cloud (Aura / Databricks)

For a portfolio POC:
- **Reproducibility** — anyone can clone, set 3 env vars, and run `make bootstrap`.
- **No paywalls** — Neo4j Aura Free has a 200k-node limit; the universe-filtered graph fits, but full GLEIF L1 lookups don't. Databricks Community has notebook timeouts that break long ingest runs.
- **Lower cognitive load** — one stack, one `make` invocation.

The architecture would lift cleanly to a real cluster (Databricks + Aura): the connector, the SHACL gate, and the orchestrator are all already cloud-friendly. MinIO is wired in as `--profile storage` so you can demo `s3a://` reads without changing pipeline code.

### 6.9 Why pin Spark 3.5 / Scala 2.12

Forced by the connector: `org.neo4j:neo4j-connector-apache-spark_2.12:5.3.2_for_spark_3` is the latest 2.12 build. Bitnami `bitnami/spark:3.5.1` ships Scala 2.12. Mismatching either side produces opaque `ClassNotFoundException`s at runtime.

### 6.10 Why daily `:SentimentSignal` aggregates instead of per-mention

GDELT publishes ~100,000 articles/day. Storing per-mention sentiment edges would balloon node count without adding query power: most analyst questions ("what's the rolling 7-day tone for NVDA?") are answered better by a daily aggregate. The cookbook's Q5 (8-K-driven sentiment shock) and Q8 (composite buy signal) both work over `(LegalEntity, asOfDate)` aggregates.

### 6.11 Why a curated `seed_semiconductors.csv` rather than scraping SIC 3674

SIC 3674 (Semiconductors and Related Devices) doesn't include foundries (NAICS 334413), equipment makers (333242), OSAT firms, or EDA tooling — and SIC for foreign issuers is unreliable. A curated seed gives:
- Explicit segment / subsegment tags the cookbook queries depend on.
- Foreign issuers (TSMC, ASML, Samsung) without ADR mapping headaches.
- Ability to iterate quickly: edit the CSV → `make universe` → re-run pipelines.

The trade-off is manual maintenance. That's fine at ~80 entities; would be a problem at 5,000.

### 6.12 Things deliberately not done (out of scope for the POC)

- **Time-versioned graph**: we don't bitemporally model "this LegalEntity had this name from 2015 to 2020". `:HOLDS` carries `asOfDate`; everything else is point-in-time.
- **Full FIBO loan / derivatives / indices modules**: out of scope until we have datasets that touch those concepts.
- **Production-grade entity resolution**: rapidfuzz with cutoff 92 is good enough for ~80 entities; for thousands of entities you'd want recordlinkage with multi-attribute blocking.
- **CUSIP→LEI bulk resolution**: gated behind OpenFIGI; the pipeline gracefully no-ops when the lookup parquet is absent.
- **Live streaming**: the orchestrator is batch-mode. Switching to GDELT's streaming feed would require a structured-streaming version of `match_universe`.

---

*Document last updated 2026-05-09 against repo HEAD.*
