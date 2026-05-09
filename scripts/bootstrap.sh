#!/usr/bin/env bash
# Single-command bootstrap of the full Alternate-Data Knowledge Graph POC.
#
# Assumes:
#   - .env exists (copied from .env.example with NEO4J_PASSWORD, JUPYTER_TOKEN,
#     SEC_USER_AGENT filled in)
#   - Docker Desktop is running
#   - This script is run from the repo root.
#
# Usage:
#   scripts/bootstrap.sh                 # run everything end-to-end
#   scripts/bootstrap.sh --skip-download # skip raw-data download (re-use existing data/raw/)
#   scripts/bootstrap.sh --quick         # smaller windows: 30 days GDELT, 4 quarters EDGAR
#
# Each phase is idempotent. Re-running the script after a partial failure picks
# up where it left off.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

SKIP_DOWNLOAD=0
QUICK=0
GDELT_FROM=""
GDELT_TO=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-download) SKIP_DOWNLOAD=1; shift ;;
    --quick)         QUICK=1; shift ;;
    -h|--help)
      grep -E '^#' "$0" | sed 's/^# \?//'; exit 0 ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ ! -f .env ]]; then
  echo "ERROR: .env not found. Run: cp .env.example .env  and fill it in." >&2
  exit 1
fi

set -o allexport
# shellcheck disable=SC1091
source .env
set +o allexport

phase() { printf "\n\033[1;36m== %s ==\033[0m\n" "$*"; }

# ---------------------------------------------------------------------------
phase "Phase 1: cache FIBO ontology subset"
scripts/download_fibo.sh

# ---------------------------------------------------------------------------
phase "Phase 2: bring up Docker stack (Neo4j + Spark + Jupyter)"
make up

# ---------------------------------------------------------------------------
phase "Phase 3: bootstrap n10s + load FIBO + altdata + SHACL shapes"
make ontology

# ---------------------------------------------------------------------------
if [[ "${SKIP_DOWNLOAD}" -eq 0 ]]; then
  phase "Phase 4: download raw datasets"

  if [[ "${QUICK}" -eq 1 ]]; then
    EDGAR_QUARTERS=4
    USA_FROM="$(date -v-1y +%Y-%m-%d 2>/dev/null || date -d 'now -1 year' +%Y-%m-%d)"
    USA_TO="$(date +%Y-%m-%d)"
    GDELT_FROM="$(date -v-30d +%Y-%m-%d 2>/dev/null || date -d 'now -30 days' +%Y-%m-%d)"
    GDELT_TO="$(date +%Y-%m-%d)"
  else
    EDGAR_QUARTERS=8
    USA_FROM="$(date -v-2y +%Y-%m-%d 2>/dev/null || date -d 'now -2 year' +%Y-%m-%d)"
    USA_TO="$(date +%Y-%m-%d)"
    GDELT_FROM="$(date -v-30d +%Y-%m-%d 2>/dev/null || date -d 'now -30 days' +%Y-%m-%d)"
    GDELT_TO="$(date +%Y-%m-%d)"
  fi

  scripts/download_gleif.sh
  scripts/download_edgar_index.sh "${EDGAR_QUARTERS}"
  scripts/download_form4.sh --since "${USA_FROM}"
  scripts/download_form13f.sh
  scripts/download_gdelt_window.sh --from "${GDELT_FROM}" --to "${GDELT_TO}"
  scripts/download_usaspending.sh "${USA_FROM}" "${USA_TO}"
  scripts/download_opensupplyhub.sh
fi

# ---------------------------------------------------------------------------
phase "Phase 5: ingest every dataset into the graph"
make ingest-all

# ---------------------------------------------------------------------------
phase "Phase 6: post-load SHACL validation"
make validate

# ---------------------------------------------------------------------------
phase "Done"
echo "Neo4j browser: http://localhost:7474   user=neo4j  password=\$NEO4J_PASSWORD"
echo "Spark UI     : http://localhost:8080"
echo "Jupyter      : http://localhost:8888   token=\$JUPYTER_TOKEN"
echo "Open notebooks/02_alpha_queries.ipynb to see the eight industry-insight queries."
