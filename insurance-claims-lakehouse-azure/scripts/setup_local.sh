#!/usr/bin/env bash
# Installs local tooling for Track B (CLIs + python deps). Does NOT touch
# Azure or Databricks. Safe to re-run.
set -euo pipefail

echo "==> Python deps"
python3 -m pip install --upgrade pip
python3 -m pip install -r "$(dirname "$0")/../requirements.txt"

echo "==> Databricks CLI"
if ! command -v databricks >/dev/null 2>&1; then
  curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
fi
databricks --version || true

echo "==> Azure CLI"
if ! command -v az >/dev/null 2>&1; then
  echo "Install Azure CLI: https://learn.microsoft.com/en-us/cli/azure/install-azure-cli"
fi

echo "==> .env"
[ -f "$(dirname "$0")/../.env" ] || cp "$(dirname "$0")/../.env.sample" "$(dirname "$0")/../.env"
echo "Done. Edit .env, then follow PLAYBOOK.md Track B."
