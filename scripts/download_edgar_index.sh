#!/usr/bin/env bash
# Download the last N quarters of EDGAR full-index master.idx files.
# Output: data/raw/edgar/master/<YYYY>QTR<n>.idx
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/edgar/master"
mkdir -p "${DEST}"

QUARTERS_BACK="${1:-8}"   # default 8 quarters = 2 years
USER_AGENT="${SEC_USER_AGENT:?Set SEC_USER_AGENT (Name email@example.com) per https://www.sec.gov/os/accessing-edgar-data}"

current_year=$(date +%Y)
current_q=$(( ( $(date +%-m) - 1 ) / 3 + 1 ))

count=0
y=$current_year
q=$current_q
while [[ $count -lt $QUARTERS_BACK ]]; do
  out="${DEST}/${y}QTR${q}.idx"
  if [[ ! -f "${out}" ]]; then
    url="https://www.sec.gov/Archives/edgar/full-index/${y}/QTR${q}/master.idx"
    echo "fetch ${url}"
    curl -fsSL --retry 3 --retry-delay 3 --compressed \
      -H "User-Agent: ${USER_AGENT}" \
      "${url}" -o "${out}.tmp"
    mv "${out}.tmp" "${out}"
  else
    echo "skip ${out}"
  fi
  count=$((count+1))
  q=$((q-1))
  if [[ $q -lt 1 ]]; then q=4; y=$((y-1)); fi
  sleep 0.2  # SEC asks ≤10 req/s
done

echo "EDGAR master.idx files cached under ${DEST}"
