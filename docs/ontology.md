# Ontology

The graph schema layers three sources:

1. **FIBO 2025-Q4 Production** - 11-module subset, cached under `ontology/fibo/`. Provides `LegalEntity`, `LEIEntities`, `Corporations`, `RegulatoryAgencies`, `Equities`, `Bonds`, `Parties`, `FormalOrganizations`, `Relations`, `FinancialServicesEntities`, `FormalBusinessOrganizations`.
2. **`ontology/altdata.ttl`** - project ontology extending FIBO with classes FIBO doesn't natively model (filings, insider transactions, news, sentiment, contract awards, facilities, plus the `SemiconductorCompany` industry tag).
3. **`ontology/shapes.ttl`** - SHACL constraints used by both `pyshacl` (pre-load, in Spark) and `n10s.validation.shacl.validate()` (post-load, in Neo4j).

## Why a 2-tier ontology

FIBO is opinionated about what a `LegalEntity` is, what counts as a `RegulatoryAgency`, and how parties relate to each other. Reusing those classes keeps the graph FIBO-compliant and lets a downstream consumer reason over it with off-the-shelf FIBO-aware tools.

But FIBO does not model:
- per-form-type filings tied to SEC's taxonomy (10-K vs 10-Q vs 8-K subclasses)
- per-row insider transactions with codes A/D and P/S
- news articles with embedded sentiment
- federal contract awards
- production facilities

These are added in `altdata:` as subclasses of the closest FIBO concept, so we get a clean inheritance hierarchy without bloating FIBO itself.

## Graph schema (high-level)

```
                    ┌─────────────────────────────┐
                    │     :LegalEntity            │
                    │     (:SemiconductorCompany) │
                    │     uri, lei, legalName     │
                    │     segment, subsegment     │
                    └──────────┬──────────────────┘
                               │
   :HAS_PARENT (GLEIF L2)      │ :OPERATES → :Facility {country}
   :HOLDS (13F)                │
   :SUPPLIES_TO                │
                               │
   ┌───────────────────────────┴───────────────────────────────┐
   │                                                           │
   ▼                                                           ▼
:Filing                                              :InsiderTransaction
 (:AnnualReport / :QuarterlyReport / :CurrentReport)     {code, shares, A_D}
   {accession, formType, filedDate}                          │
   ▲                                                         ▼
   │ :FILED_BY                                          :Party
   │
:NewsArticle ── :MENTIONS ──► :LegalEntity
   ▲
   │ :ABOUT
   │
:SentimentSignal {tone, asOfDate}

:ContractAward {naics, totalObligated} ── :AWARDED_TO ──► :LegalEntity
```

## Why every node is also `:Resource`

n10s requires a single super-label so the unique-URI constraint can apply uniformly across all nodes (`CREATE CONSTRAINT FOR (r:Resource) REQUIRE r.uri IS UNIQUE`). Every pipeline writes nodes with composite labels like `:LegalEntity:Resource` or `:Filing:AnnualReport:Resource`. With `applyNeo4jNaming:true` the user-facing label names stay readable.

## SHACL shape catalogue

See [`ontology/shapes.ttl`](../ontology/shapes.ttl). Notable invariants:

| Shape | Constraint |
|---|---|
| `LegalEntityShape` | LEI matches ISO 17442 (regex `^[A-Z0-9]{18}[0-9]{2}$`) and is unique |
| `SemiCompanyShape` | `segment ∈ {Designer, Foundry, IDM, Equipment, Materials, OSAT, EDA}` |
| `FilingShape` | CIK is 10-digit zero-padded; formType is one of the supported types; filedBy points at a `LegalEntity` |
| `InsiderTransactionShape` | `acquiredDisposed ∈ {A, D}`; `transactionShares ≥ 0`; transaction code is one of the SEC codes |
| `SentimentSignalShape` | tone bounded `[-100, 100]`; about points at a `LegalEntity` |
| `ContractAwardShape` | NAICS is 6-digit; obligated ≥ 0; awardedTo points at a `LegalEntity` |
| `FacilityShape` | osId is unique; country is ISO-2; lat/lon bounded |
