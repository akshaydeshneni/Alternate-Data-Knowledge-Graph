// Load the FIBO subset (cached locally under /ontology/fibo/) and the project ontology.
// Container mount: ./ontology -> /ontology (read-only).

CALL n10s.onto.import.fetch('file:///ontology/fibo/BE/LegalEntities/LegalPersons.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/BE/LegalEntities/LEIEntities.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/BE/LegalEntities/FormalBusinessOrganizations.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/BE/Corporations/Corporations.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/FBC/FunctionalEntities/FinancialServicesEntities.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/FBC/FunctionalEntities/RegulatoryAgencies.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/SEC/Equities/EquityInstruments.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/SEC/Debt/Bonds.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/FND/Organizations/FormalOrganizations.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/FND/Parties/Parties.ttl','Turtle');
CALL n10s.onto.import.fetch('file:///ontology/fibo/FND/Relations/Relations.ttl','Turtle');

CALL n10s.onto.import.fetch('file:///ontology/altdata.ttl','Turtle');
