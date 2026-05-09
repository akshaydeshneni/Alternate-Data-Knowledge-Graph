FROM quay.io/jupyter/pyspark-notebook:spark-3.5.1

USER root

ARG NEO4J_CONNECTOR_VERSION=5.3.2_for_spark_3
ARG SPARK_XML_VERSION=0.18.0
ARG SPARK_JARS_DIR=/usr/local/spark/jars

RUN apt-get update && apt-get install -y --no-install-recommends \
        curl wget unzip git make \
    && rm -rf /var/lib/apt/lists/*

# Pre-install Spark connector jars so notebook + spark-submit work without --packages
RUN curl -fsSL -o ${SPARK_JARS_DIR}/neo4j-connector-apache-spark_2.12-${NEO4J_CONNECTOR_VERSION}.jar \
        https://repo1.maven.org/maven2/org/neo4j/neo4j-connector-apache-spark_2.12/${NEO4J_CONNECTOR_VERSION}/neo4j-connector-apache-spark_2.12-${NEO4J_CONNECTOR_VERSION}.jar \
 && curl -fsSL -o ${SPARK_JARS_DIR}/spark-xml_2.12-${SPARK_XML_VERSION}.jar \
        https://repo1.maven.org/maven2/com/databricks/spark-xml_2.12/${SPARK_XML_VERSION}/spark-xml_2.12-${SPARK_XML_VERSION}.jar

USER ${NB_UID}

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /home/jovyan/work
