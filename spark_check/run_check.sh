#!/usr/bin/env bash
#bash run_check.sh --load-date 2026-03-05 [--log-file checks.log]
set -euo pipefail

CHECK_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SPARK_ROOT="$CHECK_DIR/../spark"
LOAD_DATE=""
LOG_FILE="$CHECK_DIR/checks.log"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date|--log-file)
      if [[ $# -lt 2 || -z "$2" || "$2" == --* ]]; then
        echo "Укажите значение для $1" >&2
        exit 2
      fi
      if [[ "$1" == --load-date ]]; then LOAD_DATE="$2"; else LOG_FILE="$2"; fi
      shift 2
      ;;
    *) echo "Неизвестный аргумент: $1" >&2; exit 2 ;;
  esac
done

if [[ ! "$LOAD_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || ! date -d "$LOAD_DATE" +%F >/dev/null 2>&1; then
  echo "Укажите корректную дату: --load-date ГГГГ-ММ-ДД" >&2
  exit 2
fi

LOG_DIR="$(dirname -- "$LOG_FILE")"
if [[ ! -d "$LOG_DIR" ]]; then
  mkdir -p -- "$LOG_DIR"
fi
RUN_ID="$(date +%Y%m%d_%H%M%S)_$$"

log() {
  echo "[$(date '+%F %T')] run_id=$RUN_ID load_date=$LOAD_DATE $*" | tee -a "$LOG_FILE"
}

run_step() {
  local step="$1"
  local name="${step##*/}"
  shift
  log "START $step"
  if (cd "$SPARK_ROOT/$step" && bash "$name.sh" "$@"); then
    log "OK $step"
  else
    local status=$?
    log "ERROR $step (код $status)"
    exit "$status"
  fi
}

log "START Пайплайн"
run_step raw/customers
run_step raw/orders --load-date "$LOAD_DATE"
run_step raw/payments --load-date "$LOAD_DATE"
run_step raw/events --load-date "$LOAD_DATE"
run_step raw/products
run_step raw/product_categories
run_step raw/order_items
run_step staging/stg_orders --load-date "$LOAD_DATE"
run_step staging/stg_payments --load-date "$LOAD_DATE"
run_step intermediate/int_orders_with_payments --load-date "$LOAD_DATE"
run_step marts/fct_orders --load-date "$LOAD_DATE"

log "START Автопроверки"
if spark-submit \
  --master spark://spark-master:7077 \
  --name check-store-hse \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  "$CHECK_DIR/check.py" --load-date "$LOAD_DATE" --log-file "$LOG_FILE" --run-id "$RUN_ID"; then
  log "PASSED Все проверки пройдены"
else
  status=$?
  log "FAILED См. результаты в $LOG_FILE (код $status)"
  exit "$status"
fi
