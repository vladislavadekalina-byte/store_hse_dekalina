#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
LOAD_DATE=""
LOG_FILE="$SCRIPT_DIR/checks.log"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date) LOAD_DATE="${2:?Укажите дату после --load-date}"; shift 2 ;;
    --log-file) LOG_FILE="${2:?Укажите путь после --log-file}"; shift 2 ;;
    *) echo "Неизвестный аргумент: $1" >&2; exit 2 ;;
  esac
done
if [[ -z "$LOAD_DATE" ]]; then
  echo "Обязателен --load-date YYYY-MM-DD" >&2
  exit 2
fi
RUN_ID="$(date +%Y%m%d_%H%M%S)_$$"
mkdir -p "$(dirname "$LOG_FILE")"
log() {
  echo "[run_id=$RUN_ID load_date=$LOAD_DATE] $*" | tee -a "$LOG_FILE"
}
run_step() {
  log "STEP $1"
  if bash "$BASE_DIR/spark/$1" --load-date "$LOAD_DATE"; then
    log "PASSED: $1"
  else
    log "FAILED: $1"
    return 1
  fi
}
log "START"
run_step raw/orders/orders.sh
run_step raw/payments/payments.sh
run_step staging/stg_orders/stg_orders.sh
run_step staging/stg_payments/stg_payments.sh
run_step intermediate/int_orders_with_payments/int_orders_with_payments.sh
run_step marts/fct_orders/fct_orders.sh
if spark-submit \
  --master spark://spark-master:7077 \
  --name check-orders-pipeline \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  "$SCRIPT_DIR/check.py" --check pipeline --load-date "$LOAD_DATE" \
  --log-file "$LOG_FILE" --run-id "$RUN_ID"; then
  log "PASSED: все этапы и проверки завершены"
else
  log "FAILED: проверки"
  exit 1
fi
