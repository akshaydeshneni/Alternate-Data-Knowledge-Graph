"""SparkSession factory wired for Neo4j writes and XML reads."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

NEO4J_CONNECTOR = "org.neo4j:neo4j-connector-apache-spark_2.12:5.3.2_for_spark_3"
SPARK_XML = "com.databricks:spark-xml_2.12:0.18.0"


def build_spark(app_name: str, *, master: str | None = None, extra_packages: tuple[str, ...] = ()) -> SparkSession:
    master = master or os.environ.get("SPARK_MASTER_URL", "local[*]")
    packages = ",".join((NEO4J_CONNECTOR, SPARK_XML, *extra_packages))

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", packages)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "32"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "4g"))
    )
    return builder.getOrCreate()
