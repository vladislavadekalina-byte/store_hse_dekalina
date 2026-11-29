#!/usr/bin/env bash

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
  DATES=(2026-03-05 2026-03-06)
fi

FAILED_DATES=()
for LOAD_DATE in "${DATES[@]}"; do
  echo "=== RUNNER: запуск пайплайна за $LOAD_DATE ==="
  if (cd /home/student/study/store_hse/spark_check && bash run_check.sh --load-date "$LOAD_DATE" --log-file checks.log); then
    echo "=== RUNNER: $LOAD_DATE - все проверки пройдены ==="
  else
    echo "=== RUNNER: $LOAD_DATE - есть FAIL, см. checks.log ==="
    FAILED_DATES+=("$LOAD_DATE")
  fi
done

if [[ ${#FAILED_DATES[@]} -eq 0 ]]; then
  echo "RUNNER FINISHED: все прогоны (${DATES[*]}) успешно завершены"
  exit 0
else
  echo "RUNNER FINISHED: проблемные прогоны: ${FAILED_DATES[*]}"
  exit 1
fi
