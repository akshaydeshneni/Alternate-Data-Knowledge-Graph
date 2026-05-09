#!/usr/bin/env bash
# Download USAspending FY contract awards filtered to semiconductor NAICS codes.
# Uses the bulk_download API which produces a zip in ~minutes. We poll the
# returned status_url until the file is ready (or fail loudly with the body).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/data/raw/usaspending"
mkdir -p "${DEST}"

START_DATE="${1:-2024-01-01}"
END_DATE="${2:-$(date +%Y-%m-%d)}"

API="https://api.usaspending.gov/api/v2/bulk_download/awards/"
NAICS=("334413" "333242" "334412" "334418" "334419")
filters=$(printf '"%s",' "${NAICS[@]}" | sed 's/,$//')

req=$(cat <<JSON
{
  "filters": {
    "prime_award_types": ["A","B","C","D"],
    "date_type": "action_date",
    "date_range": {"start_date": "${START_DATE}", "end_date": "${END_DATE}"},
    "agencies": [],
    "naics_codes": [${filters}]
  },
  "file_format": "csv"
}
JSON
)

echo "Requesting bulk download (NAICS: ${NAICS[*]}, ${START_DATE} -> ${END_DATE})..."
resp=$(curl -fsSL -X POST -H "Content-Type: application/json" -d "${req}" "${API}")

# Extract response fields defensively. Field names differ across API versions:
# v2 returns {"file_url","status_url","file_name", ...}; older shapes use "url".
read -r FILE_URL STATUS_URL FILE_NAME < <(echo "${resp}" | python3 - <<'PY'
import json, sys
try:
    d = json.load(sys.stdin)
except Exception as e:
    print("ERROR_INVALID_JSON ERROR_INVALID_JSON ERROR_INVALID_JSON")
    sys.exit(0)
file_url   = d.get("file_url") or d.get("url") or ""
status_url = d.get("status_url") or ""
file_name  = d.get("file_name") or d.get("file") or ""
print(file_url, status_url, file_name)
PY
)

if [[ "${FILE_URL}" == "ERROR_INVALID_JSON" || -z "${FILE_URL}" ]]; then
  echo "USAspending bulk-download response was not parseable. Raw:" >&2
  echo "${resp}" >&2
  exit 1
fi

if [[ -n "${STATUS_URL}" ]]; then
  echo "Awaiting ${FILE_NAME:-bulk job}..."
  for i in $(seq 1 60); do
    status=$(curl -fsSL "${STATUS_URL}" \
              | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status",""))' || true)
    echo "  status=${status:-unknown}"
    case "${status}" in
      finished|completed|ready) break ;;
      failed|error) echo "USAspending bulk job failed" >&2; exit 1 ;;
    esac
    sleep 15
  done
fi

zip_path="${DEST}/${FILE_NAME:-usaspending.zip}"
echo "Downloading ${FILE_URL} -> ${zip_path}"
curl -fsSL "${FILE_URL}" -o "${zip_path}"
unzip -o "${zip_path}" -d "${DEST}"
rm -f "${zip_path}"

echo "USAspending CSVs cached under ${DEST}"
