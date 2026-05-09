# Ontology

The graph schema layers three sources:

1. **FIBO 2025-Q4 Production** — pinned subset (11 modules) cached locally under `fibo/`. Run `scripts/download_fibo.sh` to populate.
2. **`altdata.ttl`** — project ontology extending FIBO with classes that FIBO does not natively model (Filing, InsiderTransaction, NewsArticle, SentimentSignal, ContractAward, Facility, plus the `SemiconductorCompany` industry tag).
3. **`shapes.ttl`** — SHACL constraints used by both `pyshacl` (pre-load, in Spark) and `n10s.validation.shacl.validate()` (post-load, in Neo4j).

## FIBO modules in scope

| Module | File |
|---|---|
| LegalPersons | `BE/LegalEntities/LegalPersons.ttl` |
| LEIEntities | `BE/LegalEntities/LEIEntities.ttl` |
| FormalBusinessOrganizations | `BE/LegalEntities/FormalBusinessOrganizations.ttl` |
| Corporations | `BE/Corporations/Corporations.ttl` |
| FinancialServicesEntities | `FBC/FunctionalEntities/FinancialServicesEntities.ttl` |
| RegulatoryAgencies | `FBC/FunctionalEntities/RegulatoryAgencies.ttl` |
| Equities | `SEC/Equities/Equities.ttl` |
| Bonds | `SEC/Debt/Bonds.ttl` |
| FormalOrganizations | `FND/Organizations/FormalOrganizations.ttl` |
| Parties | `FND/Parties/Parties.ttl` |
| Relations | `FND/Relations/Relations.ttl` |

Why this subset: it covers issuer / party / regulator / equity instruments, which are the only FIBO concepts touched by the alt-data sources in scope. Bringing in Loans, Derivatives, Indices etc. would multiply class count without adding referenced concepts.

## Why a separate `altdata` namespace

FIBO does not directly model:

- a generic concept of "filing" tied to a specific regulator's form taxonomy
- per-row insider transactions (Form 4 line items, with codes A/D and P/S)
- news articles / sentiment observations
- federal contract awards
- production facilities

Adding these as `altdata:` subclasses of the closest FIBO concept keeps the project ontology small and FIBO-compliant.
