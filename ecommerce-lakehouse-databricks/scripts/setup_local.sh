#!/usr/bin/env bash
# Installs local tooling for Track B (CLIs + python deps). Does NOT touch AWS
# or Databricks. Safe to re-run.
set -euo pipefail

echo "==> Python deps"
python3 -m pip install --upgrade pip
python3 -m pip install -r "$(dirname "$0")/../requirements.txt"

echo "==> Databricks CLI"
if ! command -v databricks >/dev/null 2>&1; then
  curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
fi
databricks --version || true

echo "==> AWS CLI"
if ! command -v aws >/dev/null 2>&1; then
  echo "Install AWS CLI v2: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html"
fi

echo "==> .env"
[ -f "$(dirname "$0")/../.env" ] || cp "$(dirname "$0")/../.env.sample" "$(dirname "$0")/../.env"
echo "Done. Edit .env, then follow PLAYBOOK.md Track B."
