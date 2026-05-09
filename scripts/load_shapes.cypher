// Load SHACL constraints into Neo4j for graph-resident validation.
CALL n10s.validation.shacl.import.fetch('file:///ontology/shapes.ttl','Turtle');

// Smoke check: validate the (potentially empty) graph.
CALL n10s.validation.shacl.validate()
YIELD focusNode, shapeId, severity, propertyShape, resultMessage
RETURN severity, count(*) AS violations
ORDER BY severity;
