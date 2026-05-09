#!/usr/bin/env bash
set -euo pipefail

echo "Waiting for Neo4j (http://localhost:7474)..."
for i in $(seq 1 60); do
  if curl -fsS http://localhost:7474 >/dev/null 2>&1; then
    echo "  Neo4j ready"
    break
  fi
  sleep 2
done

echo "Waiting for Spark master (http://localhost:8080)..."
for i in $(seq 1 30); do
  if curl -fsS http://localhost:8080 >/dev/null 2>&1; then
    echo "  Spark master ready"
    break
  fi
  sleep 2
done

echo "Waiting for Jupyter (http://localhost:8888)..."
for i in $(seq 1 60); do
  if curl -fsS http://localhost:8888 >/dev/null 2>&1; then
    echo "  Jupyter ready"
    break
  fi
  sleep 2
done

echo
echo "Stack URLs:"
echo "  Neo4j browser : http://localhost:7474   (neo4j / \$NEO4J_PASSWORD)"
echo "  Spark UI      : http://localhost:8080"
echo "  Jupyter       : http://localhost:8888  (token: \$JUPYTER_TOKEN)"
