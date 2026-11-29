#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
if [[ $# -eq 0 ]]; then
  set -- 2026-03-05 2026-03-06
fi
for load_date in "$@"; do
  bash "$SCRIPT_DIR/run_check.sh" --load-date "$load_date" --log-file "$SCRIPT_DIR/checks.log"
done
