#!/usr/bin/env bash
# Download the latest GLEIF Level 1 + Level 2 golden-copy CSV concatenated files.
# Output: data/raw/gleif/{lei2.csv, lei2-rr.csv}
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/gleif"
mkdir -p "${DEST}"

API="https://goldencopy.gleif.org/api/v2/golden-copies/publishes?page%5Bsize%5D=1"
echo "Fetching latest GLEIF publication metadata..."
META="${DEST}/.publishes.json"
curl -fsSL "${API}" -H "Accept: application/vnd.api+json" -o "${META}"

LEI2_URL=$(python3 -c '
import json,sys
with open(sys.argv[1]) as f: d=json.load(f)
print(d["data"][0]["lei2"]["full_file"]["csv"]["url"])
' "${META}")

RR_URL=$(python3 -c '
import json,sys
with open(sys.argv[1]) as f: d=json.load(f)
print(d["data"][0]["rr"]["full_file"]["csv"]["url"])
' "${META}")
rm -f "${META}"

fetch_zip() {
  local url="$1" out_zip="$2" out_csv="$3"
  if [[ -f "${out_csv}" ]]; then
    echo "skip ${out_csv} (already present)"
    return
  fi
  echo "fetch ${url}"
  curl -fsSL --retry 3 --retry-delay 5 "${url}" -o "${out_zip}"
  unzip -p "${out_zip}" '*.csv' > "${out_csv}.tmp"
  mv "${out_csv}.tmp" "${out_csv}"
  rm -f "${out_zip}"
  echo "wrote ${out_csv}"
}

fetch_zip "${LEI2_URL}" "${DEST}/lei2.zip"    "${DEST}/lei2.csv"
fetch_zip "${RR_URL}"   "${DEST}/lei2-rr.zip" "${DEST}/lei2-rr.csv"

echo "GLEIF L1 + L2 ready under ${DEST}"
