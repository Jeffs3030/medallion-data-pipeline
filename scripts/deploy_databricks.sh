#!/usr/bin/env bash
set -euo pipefail

: "${DATABRICKS_HOST:?DATABRICKS_HOST is required}"
: "${DATABRICKS_TOKEN:?DATABRICKS_TOKEN is required}"

WORKSPACE_PATH="${WORKSPACE_PATH:-/Repos/medallion-data-pipeline}"

python -m pip install --upgrade databricks-cli

databricks workspace mkdirs "$WORKSPACE_PATH"
databricks workspace import_dir --overwrite . "$WORKSPACE_PATH"

echo "Deployment complete: $WORKSPACE_PATH"
