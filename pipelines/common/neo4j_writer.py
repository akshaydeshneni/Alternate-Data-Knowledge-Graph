"""Thin wrappers over the Neo4j Spark Connector that encode the project's write conventions."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from pyspark.sql import DataFrame

NEO4J_FORMAT = "org.neo4j.spark.DataSource"


@dataclass(frozen=True)
class Neo4jConn:
    url: str = field(default_factory=lambda: os.environ.get("NEO4J_URI", "bolt://neo4j:7687"))
    user: str = field(default_factory=lambda: os.environ.get("NEO4J_USER", "neo4j"))
    password: str = field(default_factory=lambda: os.environ.get("NEO4J_PASSWORD", "changeme"))
    database: str = field(default_factory=lambda: os.environ.get("NEO4J_DATABASE", "neo4j"))

    def base_options(self) -> dict[str, str]:
        return {
            "url": self.url,
            "authentication.type": "basic",
            "authentication.basic.username": self.user,
            "authentication.basic.password": self.password,
            "database": self.database,
        }


def write_nodes(
    df: DataFrame,
    *,
    labels: str,
    keys: str,
    conn: Neo4jConn | None = None,
    batch_size: int = 10_000,
    mode: str = "Append",
) -> None:
    """Write a DataFrame as nodes with the given labels.

    `labels` is a colon-prefixed list, e.g. ":LegalEntity:Resource".
    `keys` is a comma-separated list of column names used for MERGE.
    """
    conn = conn or Neo4jConn()
    writer = df.write.format(NEO4J_FORMAT).mode(mode)
    for k, v in conn.base_options().items():
        writer = writer.option(k, v)
    (
        writer.option("labels", labels)
        .option("node.keys", keys)
        .option("batch.size", str(batch_size))
        .option("transaction.retries", "3")
        .save()
    )


def write_relationships(
    df: DataFrame,
    *,
    rel_type: str,
    source_labels: str,
    source_keys: str,
    target_labels: str,
    target_keys: str,
    rel_properties: str | None = None,
    conn: Neo4jConn | None = None,
    batch_size: int = 5_000,
    source_save_mode: str = "Match",
    target_save_mode: str = "Match",
    mode: str = "Append",
) -> None:
    """Write relationships with explicit endpoint resolution.

    Endpoint `*_keys` use the connector's `srcCol:nodeProp` syntax,
    e.g. "filerUri:uri" — the DataFrame column on the left is matched
    to the Neo4j node property on the right.
    """
    conn = conn or Neo4jConn()
    writer = df.write.format(NEO4J_FORMAT).mode(mode)
    for k, v in conn.base_options().items():
        writer = writer.option(k, v)
    writer = (
        writer.option("relationship", rel_type)
        .option("relationship.save.strategy", "keys")
        .option("relationship.source.labels", source_labels)
        .option("relationship.source.save.mode", source_save_mode)
        .option("relationship.source.node.keys", source_keys)
        .option("relationship.target.labels", target_labels)
        .option("relationship.target.save.mode", target_save_mode)
        .option("relationship.target.node.keys", target_keys)
        .option("batch.size", str(batch_size))
        .option("transaction.retries", "3")
    )
    if rel_properties:
        writer = writer.option("relationship.properties", rel_properties)
    writer.save()


def write_query(
    df: DataFrame,
    *,
    query: str,
    conn: Neo4jConn | None = None,
    batch_size: int = 5_000,
    mode: str = "Append",
) -> None:
    """Escape hatch for very large writes: run a custom Cypher (typically apoc.periodic.iterate)."""
    conn = conn or Neo4jConn()
    writer = df.write.format(NEO4J_FORMAT).mode(mode)
    for k, v in conn.base_options().items():
        writer = writer.option(k, v)
    (
        writer.option("query", query)
        .option("batch.size", str(batch_size))
        .option("transaction.retries", "3")
        .save()
    )
