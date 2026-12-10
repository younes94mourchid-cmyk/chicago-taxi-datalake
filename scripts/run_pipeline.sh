#!/usr/bin/env bash
# Trigger the pipeline DAG and follow it until it finishes.
#   scripts/run_pipeline.sh [START_MONTH] [END_MONTH]      (default: 2023-01 2023-03)
set -euo pipefail

START_MONTH="${1:-2023-01}"
END_MONTH="${2:-2023-03}"
DAG_ID="chicago_taxi_pipeline"
AIRFLOW="docker compose exec -T airflow-scheduler airflow"

echo "⏳ Waiting for Airflow to parse the DAG..."
for _ in $(seq 1 60); do
  if $AIRFLOW dags details "$DAG_ID" >/dev/null 2>&1; then break; fi
  sleep 5
done
$AIRFLOW dags unpause "$DAG_ID" >/dev/null

RUN_ID="manual__$(date -u +%Y%m%dT%H%M%S)"
CONF="{\"start_month\": \"${START_MONTH}\", \"end_month\": \"${END_MONTH}\"}"
echo "🚀 Triggering ${DAG_ID} (${RUN_ID}) for ${START_MONTH} -> ${END_MONTH}"
$AIRFLOW dags trigger "$DAG_ID" --run-id "$RUN_ID" --conf "$CONF" >/dev/null

echo "   Follow it in the UI: http://localhost:8080/dags/${DAG_ID}/grid (airflow / airflow)"
while true; do
  STATE=$($AIRFLOW dags list-runs -d "$DAG_ID" -o plain 2>/dev/null | awk -v run="$RUN_ID" '$2 == run {print $3}' || true)
  printf '   %s  state=%s\n' "$(date +%H:%M:%S)" "$STATE"
  case "$STATE" in
    success) echo "✅ Pipeline succeeded"; break ;;
    failed)  echo "❌ Pipeline failed"; $AIRFLOW tasks states-for-dag-run "$DAG_ID" "$RUN_ID" || true; exit 1 ;;
  esac
  sleep 20
done
$AIRFLOW tasks states-for-dag-run "$DAG_ID" "$RUN_ID" -o table 2>/dev/null | cut -c1-120 || true
