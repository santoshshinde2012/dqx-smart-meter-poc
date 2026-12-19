#!/usr/bin/env bash
# Upload this project to a Databricks workspace and run the quality gate
# notebook once on serverless compute. Results are Delta tables in
# workspace.dqx_smart_meter_poc.
#
# Usage: databricks/run_on_free_edition.sh [profile]
set -euo pipefail

PROFILE="${1:-free-edition}"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
USER_NAME="$(databricks --profile "${PROFILE}" current-user me --output json \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["userName"])')"
WORKSPACE_DIR="/Users/${USER_NAME}/dqx-smart-meter-poc"

# Upload only the files the notebook needs, so local caches and virtualenvs stay out.
STAGE_DIR="$(mktemp -d)"
trap 'rm -rf "${STAGE_DIR}"; rm -f "${RUN_JSON:-}"' EXIT
cp -r "${PROJECT_DIR}/src" "${PROJECT_DIR}/config" "${PROJECT_DIR}/notebooks" "${STAGE_DIR}/"
find "${STAGE_DIR}" \( -name __pycache__ -o -name "*.egg-info" \) -prune -exec rm -rf {} +

databricks --profile "${PROFILE}" workspace import-dir "${STAGE_DIR}" "${WORKSPACE_DIR}" --overwrite

RUN_JSON="$(mktemp)"
cat > "${RUN_JSON}" <<JSON
{
  "run_name": "dqx-smart-meter-quality-gate",
  "tasks": [
    {
      "task_key": "run_quality_gate",
      "notebook_task": {
        "notebook_path": "${WORKSPACE_DIR}/notebooks/run_smart_meter_gate",
        "source": "WORKSPACE"
      }
    }
  ]
}
JSON

databricks --profile "${PROFILE}" jobs submit --json "@${RUN_JSON}" --timeout 30m
