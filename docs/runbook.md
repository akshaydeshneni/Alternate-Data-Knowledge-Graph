# Runbook

## Prereqs

- Docker Desktop (or compatible) with at least 8 GB RAM allotted.
- ~50 GB free disk if you plan to run every dataset full-volume; ~5 GB for the demo subset.
- An `SEC_USER_AGENT` value with your name + email (SEC requires it on every request).

## First-time setup

```bash
cp .env.example .env
$EDITOR .env                 # set NEO4J_PASSWORD, JUPYTER_TOKEN, SEC_USER_AGENT

scripts/download_fibo.sh     # cache FIBO under ontology/fibo/
make up                      # bring stack up (~3 min first time, pulls images)
make ontology                # bootstrap n10s + load ontology + load shapes
make universe                # build the semi universe (small, fast)
```

## Running pipelines

Each download script is idempotent (skips already-cached files). Pipelines read from `data/raw/`, write to `data/staged/`, then load into Neo4j.

```bash
scripts/download_gleif.sh                          # ~1.5 GB, ~5 min
make ingest DATASET=gleif

scripts/download_edgar_index.sh 8                  # 8 quarters, small
make ingest DATASET=edgar

scripts/download_form4.sh                          # universe-CIK Form 4 bodies
make ingest DATASET=form4

scripts/download_form13f.sh                        # populate scripts/13f_filer_ciks.txt first
make ingest DATASET=form13f

scripts/download_gdelt_window.sh --from 2025-04-01 --to 2025-05-01
make ingest DATASET=gdelt

scripts/download_usaspending.sh 2024-01-01 2025-12-31
make ingest DATASET=usaspending

scripts/download_opensupplyhub.sh
make ingest DATASET=opensupplyhub

make validate
make demo
```

`make ingest-all` runs the same sequence end-to-end, assuming you've already pulled raw data.

## Common issues

### `n10s.onto.import.fetch` says "no permission to access file"

Neo4j refuses `file://` URIs by default. We mount `./ontology:/ontology:ro` so the path inside the container is `/ontology/...`. If you change the mount, update [`scripts/load_ontology.cypher`](../scripts/load_ontology.cypher).

### Spark can't find the Neo4j connector

The `docker/jupyter/Dockerfile` pre-downloads `neo4j-connector-apache-spark_2.12-5.3.2_for_spark_3.jar` into `/usr/local/spark/jars/`. If you're running PySpark outside the container, set `--packages org.neo4j:neo4j-connector-apache-spark_2.12:5.3.2_for_spark_3` (already wired into [`pipelines/common/spark_session.py`](../pipelines/common/spark_session.py)).

### `429 Too Many Requests` from SEC

You hit the 10 req/s limit. The download scripts include a `sleep 0.2` between requests; if you've parallelized them, drop the parallelism.

### SHACL gate fails with high rejection rate

Look at `data/rejected/<dataset>/<run>/report.json` for the first ~1k violations - they almost always indicate a parsing bug rather than a real data problem (e.g., wrong column rename, wrong date format).

### `n10s.validation.shacl.validate()` returns violations after load

The pre-load gate didn't catch them, which means they're cross-row invariants - typically a relationship pointing at a missing node. Check that you ran prerequisite pipelines: `gleif` before `edgar` (need LegalEntity nodes), `edgar` before `form4` (need universe issuers), etc.

## Resetting state

```bash
make down                    # stops + removes volumes
rm -rf data/staged data/curated data/rejected
make up
make ontology
```

If you want to keep raw downloads but reset the graph: `docker volume rm altdata-kg_neo4j_data altdata-kg_neo4j_logs`.

## Make command reference

| Command | Description |
|---|---|
| `make up` | Start Docker stack (Neo4j + Spark + Jupyter) |
| `make down` | Stop stack and remove volumes (full reset) |
| `make ps` | Show running services |
| `make logs SVC=neo4j` | Tail logs for a specific service |
| `make ontology` | Bootstrap n10s, load FIBO + altdata + SHACL shapes into Neo4j |
| `make universe` | Build the semiconductor universe lookup parquet |
| `make lookups` | Build SEC ticker→CIK lookup parquet (resolver dependency) |
| `make ingest DATASET=<name>` | Run a single pipeline (`gleif` \| `edgar` \| `form4` \| `form13f` \| `gdelt` \| `usaspending` \| `opensupplyhub`) |
| `make ingest-all` | Run all pipelines in dependency order (lookups → gleif-lookup → universe → gleif → edgar → form4 → form13f → gdelt → usaspending → opensupplyhub) |
| `make validate` | Run SHACL validation — pyshacl on staged data + n10s on Neo4j |
| `make demo` | Print the Jupyter notebook URL and token |
| `make test` | Run unit tests (no Docker needed) |
| `make smoke` | Run integration smoke tests against the running stack |
| `make lint` | Lint with ruff |
| `make fmt` | Auto-format with ruff |
| `make clean` | Remove derived data (staged/curated/rejected); keeps raw/ |
| `make bootstrap` | One-shot end-to-end run (FIBO → stack → ontology → downloads → ingest → validate) |
| `make bootstrap-quick` | Same as bootstrap but with smaller data windows for a fast first run (~30 min) |
