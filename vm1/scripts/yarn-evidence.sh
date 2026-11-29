#!/usr/bin/env bash
set -euo pipefail

uso() {
  cat <<'EOF'
Uso: ./scripts/yarn-evidence.sh [application_id] [--help]

Captura evidencias de ejecución de Spark sobre YARN en ../evidencias/:
- yarn node -list
- yarn application -list -appStates ALL
- yarn application -status <app_id>
- yarn logs -applicationId <app_id> (si está disponible)
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  uso
  exit 0
fi

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVID_DIR="$(cd "$RAIZ/.." && pwd)/evidencias"
mkdir -p "$EVID_DIR"
cd "$RAIZ"

APP_ID="${1:-}"

docker compose --profile tools up -d spark-client

echo "Capturando nodos y aplicaciones YARN..."
docker compose --profile tools exec -T spark-client yarn node -list > "$EVID_DIR/yarn_nodes.txt"
docker compose --profile tools exec -T spark-client yarn application -list -appStates ALL > "$EVID_DIR/yarn_applications.txt"

if [[ -z "$APP_ID" ]]; then
  APP_ID=$(grep -oE 'application_[0-9]+_[0-9]+' "$EVID_DIR/yarn_applications.txt" | tail -n 1 || true)
fi

if [[ -n "$APP_ID" ]]; then
  echo "Capturando detalle para $APP_ID..."
  docker compose --profile tools exec -T spark-client yarn application -status "$APP_ID" > "$EVID_DIR/yarn_status_${APP_ID}.txt" || true
  docker compose --profile tools exec -T spark-client yarn logs -applicationId "$APP_ID" > "$EVID_DIR/yarn_logs_${APP_ID}.txt" 2>&1 || true
  echo "Evidencia guardada para $APP_ID en $EVID_DIR"
else
  echo "ADVERTENCIA: No se encontró ningún application_id en YARN todavía."
fi
