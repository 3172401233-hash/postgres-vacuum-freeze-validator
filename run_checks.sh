#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="${PYTHON:-python3}"

echo "== compileall =="
"$PYTHON_BIN" -m compileall -q postgres_vacuum_freeze_validator tests validate.py run_validator.py

echo "== unittest =="
"$PYTHON_BIN" -m unittest discover -s tests -v

echo "== deterministic acceptance =="
mkdir -p artifacts
"$PYTHON_BIN" validate.py \
  --seed 20261212 \
  --json artifacts/pg-vacuum-freeze-report.json \
  --result artifacts/result.json

echo "ALL_CHECKS_PASSED"
