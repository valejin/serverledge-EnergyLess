#!/usr/bin/env bash
# Test di EnergyLess sul workflow car-detection con la variante di DetectCar:
#   funzione base yoloFunc (YOLOv8m, utility 1)
#   variante     mobilenetFunc (MobileNet-SSD, utility 0.75, speedup 6.1)
#
# Cosa fa:
#   1. registra (o aggiorna) il workflow car_detection_variants da
#      examples/energyless/yolo-car/workflow-car-detection-variants.json;
#   2. lo invoca una volta per ogni soglia di accuratezza (QoS.MinAccuracy),
#      con l'immagine di input.json di Pallagrosi;
#   3. per ogni invocazione stampa dal log del nodo A strategia, soglia,
#      accuratezza ottenuta e funzione eseguita per DetectCar.
#
# Prerequisiti: nodi avviati (scripts/energyless-local.sh start), yoloFunc
# registrata con mobilenetFunc come sua variante.
#
# Uso: scripts/test-car-detection-variants.sh [soglie]
#   es. scripts/test-car-detection-variants.sh "0.8 0.7 0.5 0.3"
set -euo pipefail
cd "$(dirname "$0")/.."

HOST="${SERVERLEDGE_HOST:-localhost}"
PORT="${SERVERLEDGE_PORT:-1323}"
CLI="${SERVERLEDGE_CLI:-bin/serverledge-cli}"
LOG="${SERVERLEDGE_LOG:-/tmp/nodeA.log}"
WF_NAME="car_detection_variants"
WF_JSON="examples/energyless/yolo-car/workflow-car-detection-variants.json"
INPUT="${CAR_INPUT:-$HOME/tesi/serverledge-deployment/workflows/car-detection/input.json}"
THRESHOLDS="${1:-0.8 0.7 0.5 0.3}"

[[ -f "$WF_JSON" ]] || { echo "manca $WF_JSON" >&2; exit 1; }
[[ -f "$INPUT" ]]   || { echo "manca $INPUT (impostare CAR_INPUT)" >&2; exit 1; }

echo "== Registro il workflow $WF_NAME"
[[ "${REGISTER:-0}" == 1 ]] && "$CLI" --host "$HOST" --port "$PORT" create-workflow --update -s "$WF_JSON" -f "$WF_NAME"

for thr in $THRESHOLDS; do
  echo
  echo "== MinAccuracy = $thr"
  body=$(python3 -c '
import json, sys
params = json.load(open(sys.argv[1]))
print(json.dumps({"Params": params, "QoS": {"MinAccuracy": float(sys.argv[2])},
                  "CanDoOffloading": True, "Async": False}))' "$INPUT" "$thr")
  code=$(curl -sS -o /tmp/car-variants-resp.json -w '%{http_code}' -X POST \
    "http://${HOST}:${PORT}/workflow/invoke/${WF_NAME}" \
    -H 'Content-Type: application/json' -d "$body")
  echo "HTTP $code"
  [[ "$code" == 200 ]] || { head -c 400 /tmp/car-variants-resp.json; echo; continue; }
  sleep 1
  grep "consuntivo richiesta" "$LOG" | grep "workflow=${WF_NAME} " | tail -1 \
    | grep -oE "strategia=[a-z]+|soglia=[0-9.]+|accuratezza=[0-9.]+|risposta=[0-9.]+|energia_reale=[0-9.]+|DetectCar:[A-Za-z]+" \
    | paste -sd' '
  grep "piano per la richiesta" "$LOG" | tail -1 | grep -oE "DetectCar->[^ ]+" || true
done