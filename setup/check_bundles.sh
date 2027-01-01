#!/usr/bin/env bash
# Verifie les deux bundles contre le schema de la CLI, sans connexion a Databricks.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
# Le schema utilise des classes Unicode (\p{L}) que les validateurs Python ignorent.
databricks bundle schema | sed -e 's/\\\\p{L}/\\\\w/g' -e 's/\\\\p{N}/0-9/g' > "$tmp/schema.json"
uv run check-jsonschema --schemafile "$tmp/schema.json" databricks.yml resources/*.yml consumption/databricks.yml consumption/genie.yml
