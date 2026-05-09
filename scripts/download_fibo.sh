#!/usr/bin/env bash
# Download the pinned FIBO 2025-Q4 Production module subset into ontology/fibo/.
# Idempotent: skips files already present.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEST="${ROOT}/ontology/fibo"
BASE="https://spec.edmcouncil.org/fibo/ontology/master/2025Q4"

# Subset chosen for the alt-data POC. See ontology/README.md for rationale.
PATHS=(
  "BE/LegalEntities/LegalPersons.ttl"
  "BE/LegalEntities/LEIEntities.ttl"
  "BE/LegalEntities/FormalBusinessOrganizations.ttl"
  "BE/Corporations/Corporations.ttl"
  "FBC/FunctionalEntities/FinancialServicesEntities.ttl"
  "FBC/FunctionalEntities/RegulatoryAgencies.ttl"
  "SEC/Equities/EquityInstruments.ttl"
  "SEC/Debt/Bonds.ttl"
  "FND/Organizations/FormalOrganizations.ttl"
  "FND/Parties/Parties.ttl"
  "FND/Relations/Relations.ttl"
)

mkdir -p "${DEST}"

for rel in "${PATHS[@]}"; do
  out="${DEST}/${rel}"
  mkdir -p "$(dirname "${out}")"
  if [[ -f "${out}" ]]; then
    echo "skip ${rel}"
    continue
  fi
  url="${BASE}/${rel}"
  echo "fetch ${rel}"
  curl -fsSL --retry 3 --retry-delay 2 -H "Accept: text/turtle" "${url}" -o "${out}.tmp" \
    && mv "${out}.tmp" "${out}"
done

echo "FIBO modules cached under ${DEST}"
