#!/usr/bin/env bash
# Download Form 4 XML bodies for universe-CIK issuers, filtered to a date window.
#
# Usage:
#   scripts/download_form4.sh                                      # all Form 4 in cached idx files
#   scripts/download_form4.sh --since 2024-01-01                   # filtered by Date Filed >= since
#   scripts/download_form4.sh --since 2024-01-01 --max 1000        # cap downloads (handy for first run)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/form4"
INDEX_DIR="${ROOT}/data/raw/edgar/master"
mkdir -p "${DEST}"

USER_AGENT="${SEC_USER_AGENT:?Set SEC_USER_AGENT (Name email@example.com) per https://www.sec.gov/os/accessing-edgar-data}"
SINCE=""
MAX=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --since) SINCE="$2"; shift 2 ;;
    --max)   MAX="$2"; shift 2 ;;
    *)       echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if ! ls "${INDEX_DIR}"/*.idx >/dev/null 2>&1; then
  echo "EDGAR index files missing - run scripts/download_edgar_index.sh first." >&2
  exit 1
fi

mapfile -t CIKS < <(awk -F, 'NR>1 && $3!="" { gsub(/[^0-9]/,"",$3); printf "%010d\n", $3 }' \
  "${ROOT}/pipelines/universe/seed_semiconductors.csv" | sort -u)
if [[ ${#CIKS[@]} -eq 0 ]]; then
  echo "No CIKs in seed file with explicit CIK - relying on ticker fallback during ingest." >&2
  exit 0
fi
CIK_RE=$(IFS='|'; echo "${CIKS[*]}")

# Filter master.idx -> only Form 4 rows for universe CIKs (and optional date range).
# `awk` skips header lines because they don't start with a digit + '|'.
filter_idx() {
  awk -F'|' -v re="^(${CIK_RE})$" -v since="${SINCE}" '
    function pad10(c) { while (length(c) < 10) c = "0" c; return c }
    /^[0-9]+\|/ {
      cik = pad10($1)
      if (cik !~ re) next
      if ($3 != "4" && $3 != "4/A") next
      if (since != "" && $4 < since) next
      print cik "\t" $4 "\t" $5
    }
  ' "${INDEX_DIR}"/*.idx
}

COUNT=0
while IFS=$'\t' read -r cik filed_date filename; do
  accession=$(grep -oE '[0-9]{10}-[0-9]{2}-[0-9]{6}' <<<"${filename}" | head -n 1)
  [[ -n "${accession}" ]] || continue
  out="${DEST}/${accession}.xml"
  [[ -f "${out}" ]] && continue

  acc_no_dashes="${accession//-/}"
  base="https://www.sec.gov/Archives/edgar/data/${cik#0}/${acc_no_dashes}"
  index_json=$(curl -fsSL --retry 2 -H "User-Agent: ${USER_AGENT}" "${base}/index.json" || true)
  primary=$(echo "${index_json}" | python3 -c '
import json,sys
try:
  d=json.load(sys.stdin)
  items = d.get("directory", {}).get("item", [])
  # Prefer primary_doc.xml, then the first non-R-prefixed XML.
  for f in items:
    if f["name"].lower() == "primary_doc.xml":
      print(f["name"]); sys.exit()
  for f in items:
    n = f["name"]
    if n.endswith(".xml") and not n.startswith("R") and "form" not in n.lower():
      print(n); sys.exit()
except Exception:
  pass') || true
  if [[ -z "${primary}" ]]; then
    sleep 0.15
    continue
  fi

  curl -fsSL --retry 2 -H "User-Agent: ${USER_AGENT}" "${base}/${primary}" -o "${out}.tmp"
  mv "${out}.tmp" "${out}"
  COUNT=$((COUNT+1))
  sleep 0.15  # SEC: <=10 req/s

  if [[ -n "${MAX}" && "${COUNT}" -ge "${MAX}" ]]; then
    echo "Reached --max ${MAX}, stopping." >&2
    break
  fi
done < <(filter_idx)

echo "Downloaded ${COUNT} Form 4 bodies into ${DEST}"
