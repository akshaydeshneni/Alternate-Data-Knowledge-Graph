// Run once on a fresh Neo4j: required uniqueness constraint + n10s graph config + namespace prefixes.

CREATE CONSTRAINT n10s_unique_uri IF NOT EXISTS
FOR (r:Resource) REQUIRE r.uri IS UNIQUE;

CREATE CONSTRAINT legal_entity_lei IF NOT EXISTS
FOR (e:LegalEntity) REQUIRE e.lei IS UNIQUE;

CREATE CONSTRAINT filing_accession IF NOT EXISTS
FOR (f:Filing) REQUIRE f.accession IS UNIQUE;

CREATE CONSTRAINT facility_osid IF NOT EXISTS
FOR (f:Facility) REQUIRE f.osId IS UNIQUE;

// SHORTEN mode preserves URIs (required for SHACL) while still rendering
// classes/labels with their local names. MAP + applyNeo4jNaming would strip
// URIs and break n10s.validation.shacl.import.
CALL n10s.graphconfig.init({
  handleVocabUris:  'SHORTEN',
  handleMultival:   'ARRAY',
  multivalPropList: ['http://www.w3.org/2000/01/rdf-schema#label'],
  keepLangTag:      false,
  handleRDFTypes:   'LABELS'
});

CALL n10s.nsprefixes.add('altdata', 'https://akshaydeshneni.github.io/altdata-kg/ontology#');
CALL n10s.nsprefixes.add('fibo-fnd-arr-doc', 'https://spec.edmcouncil.org/fibo/ontology/FND/Arrangements/Documents/');
CALL n10s.nsprefixes.add('fibo-fnd-pty-pty', 'https://spec.edmcouncil.org/fibo/ontology/FND/Parties/Parties/');
CALL n10s.nsprefixes.add('fibo-fnd-rel-rel', 'https://spec.edmcouncil.org/fibo/ontology/FND/Relations/Relations/');
CALL n10s.nsprefixes.add('fibo-fnd-org-fm',  'https://spec.edmcouncil.org/fibo/ontology/FND/Organizations/FormalOrganizations/');
CALL n10s.nsprefixes.add('fibo-fnd-plc-loc', 'https://spec.edmcouncil.org/fibo/ontology/FND/Places/Locations/');
CALL n10s.nsprefixes.add('fibo-be-le-lp',    'https://spec.edmcouncil.org/fibo/ontology/BE/LegalEntities/LegalPersons/');
CALL n10s.nsprefixes.add('fibo-be-le-lei',   'https://spec.edmcouncil.org/fibo/ontology/BE/LegalEntities/LEIEntities/');
CALL n10s.nsprefixes.add('fibo-be-le-fbo',   'https://spec.edmcouncil.org/fibo/ontology/BE/LegalEntities/FormalBusinessOrganizations/');
CALL n10s.nsprefixes.add('fibo-be-corp-corp','https://spec.edmcouncil.org/fibo/ontology/BE/Corporations/Corporations/');
CALL n10s.nsprefixes.add('fibo-fbc-fct-fse', 'https://spec.edmcouncil.org/fibo/ontology/FBC/FunctionalEntities/FinancialServicesEntities/');
CALL n10s.nsprefixes.add('fibo-fbc-fct-ra',  'https://spec.edmcouncil.org/fibo/ontology/FBC/FunctionalEntities/RegulatoryAgencies/');
CALL n10s.nsprefixes.add('fibo-fbc-pas-fpas','https://spec.edmcouncil.org/fibo/ontology/FBC/ProductsAndServices/FinancialProductsAndServices/');
CALL n10s.nsprefixes.add('fibo-fbc-pas-caa', 'https://spec.edmcouncil.org/fibo/ontology/FBC/ProductsAndServices/ClientsAndAccounts/');
CALL n10s.nsprefixes.add('fibo-sec-eq-eq',   'https://spec.edmcouncil.org/fibo/ontology/SEC/Equities/Equities/');
CALL n10s.nsprefixes.add('fibo-sec-dbt-bnd', 'https://spec.edmcouncil.org/fibo/ontology/SEC/Debt/Bonds/');
