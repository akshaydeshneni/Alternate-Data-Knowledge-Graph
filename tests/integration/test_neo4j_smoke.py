"""Live Neo4j smoke tests. Skip when no Neo4j is reachable."""

from __future__ import annotations

import os

import pytest


@pytest.fixture(scope="module")
def driver():
    pytest.importorskip("neo4j")
    from neo4j import GraphDatabase
    uri = os.environ.get("NEO4J_URI", "bolt://localhost:7687")
    user = os.environ.get("NEO4J_USER", "neo4j")
    pw = os.environ.get("NEO4J_PASSWORD", "changeme")
    drv = GraphDatabase.driver(uri, auth=(user, pw))
    try:
        with drv.session() as s:
            s.run("RETURN 1").consume()
    except Exception as e:
        pytest.skip(f"Neo4j not reachable at {uri}: {e}")
    yield drv
    drv.close()


def test_n10s_procedures_present(driver):
    with driver.session() as s:
        rows = list(s.run(
            "SHOW PROCEDURES YIELD name WHERE name STARTS WITH 'n10s' RETURN count(name) AS n"
        ))
    assert rows[0]["n"] > 0


def test_resource_uri_constraint_exists(driver):
    with driver.session() as s:
        rows = list(s.run(
            "SHOW CONSTRAINTS YIELD name, labelsOrTypes, properties "
            "WHERE 'Resource' IN labelsOrTypes AND 'uri' IN properties "
            "RETURN count(*) AS n"
        ))
    assert rows[0]["n"] >= 1


def test_shacl_validation_runs(driver):
    with driver.session() as s:
        rows = list(s.run(
            "CALL n10s.validation.shacl.validate() YIELD severity RETURN severity, count(*) AS n"
        ))
    # We don't assert empty - it depends on what's loaded - just that the call works.
    assert rows is not None
