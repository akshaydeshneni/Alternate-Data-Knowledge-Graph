#!/usr/bin/env bash
# Download OpenSupplyHub facilities filtered to manufacturing-hub countries.
# Uses the public CSV endpoint with country-code params; pages through results.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/opensupplyhub"
mkdir -p "${DEST}"

COUNTRIES=("TW" "KR" "CN" "JP" "US" "DE" "IL" "SG" "MY" "PH" "TH" "VN")
HEADERS=()
if [[ -n "${OPENSUPPLYHUB_API_KEY:-}" ]]; then
  HEADERS+=(-H "Authorization: Token ${OPENSUPPLYHUB_API_KEY}")
fi

for cc in "${COUNTRIES[@]}"; do
  out="${DEST}/facilities_${cc}.csv"
  if [[ -f "${out}" ]]; then
    echo "skip ${out}"; continue
  fi
  url="https://opensupplyhub.org/facilities/?format=csv&countries=${cc}"
  echo "fetch ${url}"
  curl -fsSL --retry 3 --retry-delay 3 "${HEADERS[@]}" "${url}" -o "${out}.tmp"
  mv "${out}.tmp" "${out}"
  sleep 1
done

echo "OpenSupplyHub CSVs cached under ${DEST}"
