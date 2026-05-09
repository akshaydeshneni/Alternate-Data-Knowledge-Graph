#!/usr/bin/env bash
# Download a date-window of GDELT 2.0 GKG files (15-minute granularity).
# Usage: scripts/download_gdelt_window.sh --from YYYY-MM-DD --to YYYY-MM-DD
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/gdelt"
mkdir -p "${DEST}"

FROM=""; TO=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --from) FROM="$2"; shift 2 ;;
    --to)   TO="$2"; shift 2 ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done
: "${FROM:?--from required}"
: "${TO:?--to required}"

MASTER_URL="http://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
LIST="${DEST}/.masterfilelist.txt"

echo "Fetching master list..."
curl -fsSL "${MASTER_URL}" -o "${LIST}"

# Filter to GKG files within the window (date prefix YYYYMMDDHHMMSS).
FROM_KEY="$(echo "${FROM}" | tr -d '-')"
TO_KEY="$(echo "${TO}"   | tr -d '-')999999"

awk -v from="${FROM_KEY}000000" -v to="${TO_KEY}" '
  $3 ~ /\.gkg\.csv\.zip$/ {
    n=split($3, parts, "/"); fname=parts[n];
    ts=substr(fname,1,14);
    if (ts >= from && ts <= to) print $3;
  }
' "${LIST}" > "${DEST}/.targets.txt"

count=$(wc -l < "${DEST}/.targets.txt" | tr -d ' ')
echo "Found ${count} GKG files in window ${FROM}..${TO}"

while read -r url; do
  fname="$(basename "${url}")"
  out_zip="${DEST}/${fname}"
  out_csv="${DEST}/${fname%.zip}"
  if [[ -f "${out_csv}" ]]; then continue; fi
  curl -fsSL --retry 3 --retry-delay 2 "${url}" -o "${out_zip}"
  unzip -p "${out_zip}" > "${out_csv}.tmp" && mv "${out_csv}.tmp" "${out_csv}"
  rm -f "${out_zip}"
done < "${DEST}/.targets.txt"

rm -f "${LIST}" "${DEST}/.targets.txt"
echo "GDELT GKG window cached under ${DEST}"
