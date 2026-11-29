#!/usr/bin/env bash
#bash runner.sh [2026-03-05 2026-03-06 и тд]
set -euo pipefail

CHECK_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
CONTAINER_CHECK_DIR=/home/student/study/store_hse/spark_check

if [[ $# -eq 0 ]]; then
  set -- 2026-03-05 2026-03-06
fi

failed_dates=()
for load_date in "$@"; do
  echo "=== RUNNER: запуск за $load_date ==="
  if [[ "$CHECK_DIR" == "$CONTAINER_CHECK_DIR" ]]; then
    command=(bash "$CHECK_DIR/run_check.sh")
  else
    command=(docker exec ubuntu-vm bash "$CONTAINER_CHECK_DIR/run_check.sh")
  fi
  if ! MSYS2_ARG_CONV_EXCL='*' "${command[@]}" --load-date "$load_date"; then
    failed_dates+=("$load_date")
  fi
done

if [[ ${#failed_dates[@]} -gt 0 ]]; then
  echo "RUNNER FAILED: ${failed_dates[*]}. Подробности в checks.log." >&2
  exit 1
fi
echo "RUNNER PASSED: $*"
