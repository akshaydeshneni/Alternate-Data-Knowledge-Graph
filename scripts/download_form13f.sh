#!/usr/bin/env bash
# Download recent Form 13F-HR information tables for top institutional filers.
# Reads scripts/13f_filer_ciks.txt (one CIK per line) for the universe of holders to track.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/form13f"
INDEX_DIR="${ROOT}/data/raw/edgar/master"
FILERS_FILE="${ROOT}/scripts/13f_filer_ciks.txt"
mkdir -p "${DEST}"

USER_AGENT="${SEC_USER_AGENT:?Set SEC_USER_AGENT (Name email@example.com) per https://www.sec.gov/os/accessing-edgar-data}"

if [[ ! -f "${FILERS_FILE}" ]]; then
  echo "${FILERS_FILE} missing - create with one institutional filer CIK per line."
  exit 1
fi

mapfile -t FILERS < <(grep -E '^[0-9]+' "${FILERS_FILE}" | awk '{ printf "%010d\n", $1 }' | sort -u)
CIK_RE=$(IFS='|'; echo "${FILERS[*]}")

while IFS='|' read -r cik company form filed filename; do
  cik=$(printf "%010d" "${cik}")
  [[ "${form}" == "13F-HR" || "${form}" == "13F-HR/A" ]] || continue
  [[ "${cik}" =~ ^(${CIK_RE})$ ]] || continue
  accession=$(echo "${filename}" | grep -Eo '[0-9]{10}-[0-9]{2}-[0-9]{6}')
  acc_no_dashes="${accession//-/}"
  out_dir="${DEST}/${cik}/${accession}"
  mkdir -p "${out_dir}"
  out="${out_dir}/infoTable.xml"
  [[ -f "${out}" ]] && continue

  base="https://www.sec.gov/Archives/edgar/data/${cik#0}/${acc_no_dashes}"
  index_json=$(curl -fsSL --retry 2 -H "User-Agent: ${USER_AGENT}" "${base}/index.json" || true)
  primary=$(echo "${index_json}" | python3 -c '
import json,sys
try:
  d=json.load(sys.stdin)
  for f in d["directory"]["item"]:
    if f["name"].lower() == "infotable.xml":
      print(f["name"]); sys.exit()
  for f in d["directory"]["item"]:
    if f["name"].endswith(".xml") and "primary_doc" not in f["name"]:
      print(f["name"]); sys.exit()
except Exception:
  pass') || true
  [[ -z "${primary}" ]] && continue

  curl -fsSL --retry 2 -H "User-Agent: ${USER_AGENT}" "${base}/${primary}" -o "${out}.tmp"
  mv "${out}.tmp" "${out}"
  sleep 0.2
done < <(grep -hE '\|13F-HR' "${INDEX_DIR}"/*.idx 2>/dev/null)

echo "Form 13F infoTables cached under ${DEST}"
