#!/usr/bin/env bash
# Confronto tra le strategie del vincolo di accuratezza di EnergyLessPolicy
# (punto 30: greedy contro fattore correttivo 1 - beta^(gamma*n); punto 35:
# budget distribuito, accuracy.strategy: budget).
#
# La strategia è un parametro del nodo di origine (accuracy.strategy e
# accuracy.correction.gamma in examples/energyless/energyless-config.yaml):
# si lancia questo script una volta per strategia, riavviando il nodo A tra
# una e l'altra. Ogni richiesta completata scrive nel log del nodo A una riga
# "consuntivo richiesta ..." con accuratezza finale, tempo, energia, CO2 e
# costo, stimati e reali; scripts/summarize-energyless-accuracy.sh le
# raccoglie in una tabella.
#
# Due insiemi di varianti, per vedere quando la correzione conviene:
#   euler_variants_test - euler_light (Utility 0.8, h = 0.001: in realtà circa
#                         100 volte più veloce) ed euler_medium (0.9, speedup
#                         ~1.4): una variante quasi gratuita;
#   euler_graded_test   - eulerg_fast (0.8, h = 0.00002, speedup reale ~2) ed
#                         eulerg_medium (0.9, speedup ~1.4): costi graduali.
# Entrambi i workflow sono catene di 3 task. Con --register si registra anche
# euler_graded6_test: catena di 6 task con le stesse varianti graduali, per
# vedere l'effetto della lunghezza della catena (punto 35, strategia budget).
#
# Uso:
#   ./scripts/compare-energyless-accuracy.sh --register      # solo la prima volta
#   ./scripts/compare-energyless-accuracy.sh [--repeat 5] [--thresholds "0.64 0.72 0.81"]
set -euo pipefail

HOST="${SERVERLEDGE_HOST:-localhost}"
PORT="${SERVERLEDGE_PORT:-1323}"
CLI="${SERVERLEDGE_CLI:-bin/serverledge-cli}"
WORKFLOWS="euler_variants_test euler_graded_test"
THRESHOLDS="0.64 0.72 0.81"
REPEAT=5
CPU="${SERVERLEDGE_TEST_CPU:-1.0}"
REGISTER=false

usage() {
  cat <<USAGE
Usage: $0 [--host HOST] [--port PORT] [--register] [--repeat N]
          [--thresholds "0.64 0.72 0.81"] [--workflows "euler_variants_test euler_graded_test"]

  --register    registra eulerg_standard con le varianti eulerg_fast ed eulerg_medium
                e il workflow euler_graded_test (euler_variants_test lo registra
                scripts/test-energyless-variants.sh); poi aspettare 60 s prima delle prove
  --repeat      invocazioni per ogni coppia (workflow, soglia), default 5
  --thresholds  soglie MinAccuracy, default "0.64 0.72 0.81"
  --workflows   workflow da invocare
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --register) REGISTER=true; shift ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    --thresholds) THRESHOLDS="$2"; shift 2 ;;
    --workflows) WORKFLOWS="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage; printf 'Unknown argument: %s\n' "$1" >&2; exit 2 ;;
  esac
done

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.."

if [[ "$REGISTER" == true ]]; then
  wf="$(mktemp "${TMPDIR:-/tmp}/euler-graded-workflow.XXXXXX")"
  wf6="$(mktemp "${TMPDIR:-/tmp}/euler-graded6-workflow.XXXXXX")"
  trap 'rm -f "$wf" "$wf6"' EXIT
  cat > "$wf" <<'JSON'
{
  "Comment": "Catena di 3 task con varianti a costo graduale (punto 30)",
  "StartAt": "Euler1",
  "States": {
    "Euler1": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler2" },
    "Euler2": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler3" },
    "Euler3": { "Type": "Task", "Resource": "eulerg_standard", "End": true }
  }
}
JSON
  cat > "$wf6" <<'JSON'
{
  "Comment": "Catena di 6 task con varianti a costo graduale (punto 35)",
  "StartAt": "Euler1",
  "States": {
    "Euler1": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler2" },
    "Euler2": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler3" },
    "Euler3": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler4" },
    "Euler4": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler5" },
    "Euler5": { "Type": "Task", "Resource": "eulerg_standard", "Next": "Euler6" },
    "Euler6": { "Type": "Task", "Resource": "eulerg_standard", "End": true }
  }
}
JSON
  set -x
  "$CLI" --host "$HOST" --port "$PORT" create --update -f eulerg_standard --memory 100 --cpu "$CPU" \
    --src examples/function_variant/euler_standard.py --runtime my_python310 \
    --handler euler_standard.handler --output "result:Text"
  "$CLI" --host "$HOST" --port "$PORT" create --update -f eulerg_standard --variant eulerg_fast --memory 100 --cpu "$CPU" \
    --src examples/function_variant/euler_fast.py --runtime my_python310 \
    --handler euler_fast.handler --speedup 2.0 --utility 0.8 --output "result:Text"
  "$CLI" --host "$HOST" --port "$PORT" create --update -f eulerg_standard --variant eulerg_medium --memory 100 --cpu "$CPU" \
    --src examples/function_variant/euler_medium.py --runtime my_python310 \
    --handler euler_medium.handler --speedup 1.4 --utility 0.9 --output "result:Text"
  "$CLI" --host "$HOST" --port "$PORT" create-workflow --update -s "$wf" -f euler_graded_test
  "$CLI" --host "$HOST" --port "$PORT" create-workflow --update -s "$wf6" -f euler_graded6_test
  set +x
  printf '\nRegistrazione fatta: aspettare 60 s (cache dei workflow sugli altri nodi) prima delle prove.\n'
  exit 0
fi

command -v curl >/dev/null || { echo "curl è necessario" >&2; exit 1; }

total=0
failed=0
for w in $WORKFLOWS; do
  for thr in $THRESHOLDS; do
    for ((i = 1; i <= REPEAT; i++)); do
      total=$((total + 1))
      out="$(curl -sS -X POST "http://${HOST}:${PORT}/workflow/invoke/${w}" \
        -H 'Content-Type: application/json' \
        -d "{\"Params\":{},\"QoS\":{\"MinAccuracy\":${thr}},\"CanDoOffloading\":true,\"Async\":false}" \
        -w '\n%{http_code}')" || true
      code="${out##*$'\n'}"
      body="${out%$'\n'*}"
      if [[ "$code" == "200" ]] && [[ "$body" == *'"Success":true'* ]]; then
        printf '%-20s soglia %s  %d/%d  ok\n' "$w" "$thr" "$i" "$REPEAT"
      else
        failed=$((failed + 1))
        printf '%-20s soglia %s  %d/%d  ERRORE (HTTP %s): %.200s\n' "$w" "$thr" "$i" "$REPEAT" "$code" "$body"
      fi
    done
  done
done
printf '\n%d invocazioni, %d con errore. Riepilogo: ./scripts/summarize-energyless-accuracy.sh <log del nodo A>\n' "$total" "$failed"