#!/usr/bin/env bash
# Registra le funzioni e il workflow pi-integration, e misura lo speedup.
#
#   register-pi.sh register   funzioni base pi-int-<i>, varianti -trap e -fast,
#                             pi-reduce e il workflow pi_integration
#   register-pi.sh measure    tempi delle tre implementazioni del ramo 4 su un
#                             nodo (default edge B), senza offloading; stampa
#                             gli speedup da dichiarare
#
# SPEEDUP_TRAP / SPEEDUP_FAST / UTILITY_TRAP / UTILITY_FAST: valori dichiarati
# (default: misurati in locale fuori da Serverledge; da aggiornare con measure).
set -euo pipefail
cd "$(dirname "$0")/../../.."

HOST="${SERVERLEDGE_HOST:-localhost}"
PORT="${SERVERLEDGE_PORT:-1323}"
CLI="bin/serverledge-cli --host $HOST --port $PORT"
REPO="${PI_IMAGE_REPO:-valejin/pi-workflow}"
WF_JSON="examples/energyless/pi-workflow/workflow-pi.json"
SPEEDUP_TRAP="${SPEEDUP_TRAP:-1.2}"
SPEEDUP_FAST="${SPEEDUP_FAST:-30}"
UTILITY_TRAP="${UTILITY_TRAP:-0.97}"   # 12,0 / 12,4 cifre corrette (x100)
UTILITY_FAST="${UTILITY_FAST:-0.61}"   # 7,6 / 12,4 cifre corrette (x100)
COMMON=(--memory 256 --cpu 1.0 --runtime custom --input "a:Float" --input "b:Float")

register() {
  for i in 0 1 2 3 4; do
    $CLI create -u -f "pi-int-$i" "${COMMON[@]}" --custom_image "$REPO:c$i-base" --output "p$i:Float"
    $CLI create -u -f "pi-int-$i" --variant "pi-int-$i-trap" "${COMMON[@]}" --custom_image "$REPO:c$i-trap" \
        --output "p$i:Float" --speedup "$SPEEDUP_TRAP" --utility "$UTILITY_TRAP"
    $CLI create -u -f "pi-int-$i" --variant "pi-int-$i-fast" "${COMMON[@]}" --custom_image "$REPO:c$i-fast" \
        --output "p$i:Float" --speedup "$SPEEDUP_FAST" --utility "$UTILITY_FAST"
  done
  $CLI create -u -f pi-reduce --memory 128 --cpu 1.0 --runtime custom --custom_image "$REPO:reduce" \
      --input "p0:Float" --input "p1:Float" --input "p2:Float" --input "p3:Float" --input "p4:Float" \
      --output "pi:Float" --output "error:Float"
  $CLI create-workflow -f pi_integration -s "$WF_JSON"
}

measure() {   # ramo 4 (l'ultimo quinto, il più difficile), 6 chiamate per implementazione, la prima scartata
  local port="${MEASURE_PORT:-1324}"
  for fn in pi-int-4 pi-int-4-trap pi-int-4-fast; do
    local times=()
    for k in 1 2 3 4 5 6; do
      times+=("$(curl -s -o /dev/null -w '%{time_total}' -X POST "http://$HOST:$port/invoke/$fn" \
        -H 'Content-Type: application/json' \
        -d '{"Params":{"a":0.0,"b":1.0},"CanDoOffloading":false,"Async":false}')")
    done
    echo "$fn ${times[*]}"
  done | python3 -c '
import sys, statistics as st
t = {}
for line in sys.stdin:
    name, *v = line.split()
    t[name] = st.mean(float(x) for x in v[1:])   # scarta la prima (cold start)
    joined = " ".join(v)
    print(f"{name:16s} media a caldo {t[name]:.4f} s   (tutte: {joined})")
base = t["pi-int-4"]
for n in ("pi-int-4-trap", "pi-int-4-fast"):
    print(f"speedup {n}: {base / t[n]:.1f}")'
}

case "${1:-}" in
  register) register ;;
  measure)  measure ;;
  *) echo "uso: $0 register|measure" >&2; exit 1 ;;
esac