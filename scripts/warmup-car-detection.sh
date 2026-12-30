#!/usr/bin/env bash
# Riscaldamento di car-detection su tutti i nodi, così EnergyLess ha tempi
# misurati per ogni (nodo, funzione) e nessuna stima resta sui valori di default.
#
# Per ogni nodo:
#   1. invoca il workflow car_detection DIRETTAMENTE su quel nodo con
#      CanDoOffloading=false: tutti i 7 task girano lì, ciascuno con il suo
#      input intermedio vero (non serve preparare gli input a mano);
#   2. invoca direttamente yoloFunc e mobilenetFunc con l'immagine di
#      input.json (entrambe ricevono {"img": ...}).
# Il primo giro di ogni nodo comprende i cold start; i successivi sono a caldo.
# Alla fine stampa, dal Pushgateway, quante esecuzioni ha ogni funzione su
# ogni nodo: una funzione assente su un nodo vuol dire che lì non è stata misurata.
#
# Uso: scripts/warmup-car-detection.sh            (tutti i nodi, 3 giri)
#      NODES="1328 1329" ROUNDS=5 scripts/warmup-car-detection.sh
set -uo pipefail
cd "$(dirname "$0")/.."

HOST="${SERVERLEDGE_HOST:-localhost}"
NODES="${NODES:-1323 1324 1328 1329}"     # edge A, edge B, cloud A, cloud B
ROUNDS="${ROUNDS:-3}"
WF_NAME="${WF_NAME:-car_detection}"
VARIANT_FUNCS="${VARIANT_FUNCS:-yoloFunc mobilenetFunc}"
INPUT="${CAR_INPUT:-$HOME/tesi/serverledge-deployment/workflows/car-detection/input.json}"
PUSHGW="${PUSHGW:-http://localhost:9091/metrics}"

[[ -f "$INPUT" ]] || { echo "manca $INPUT (impostare CAR_INPUT)" >&2; exit 1; }

body() {   # corpo della richiesta: Params da input.json, senza offloading
  python3 -c '
import json, sys
print(json.dumps({"Params": json.load(open(sys.argv[1])),
                  "CanDoOffloading": False, "Async": False}))' "$INPUT"
}
BODY=$(body)

call() {   # call <porta> <percorso> <etichetta>
  local t0 t1 code
  t0=$(date +%s.%N)
  code=$(curl -sS -o /tmp/warmup-resp.json -w '%{http_code}' -X POST \
    "http://${HOST}:$1$2" -H 'Content-Type: application/json' -d "$BODY")
  t1=$(date +%s.%N)
  printf '  %-28s HTTP %s  %5.2f s\n' "$3" "$code" "$(awk -v a="$t0" -v b="$t1" 'BEGIN{print b-a}')"
  [[ "$code" == 200 ]] || { head -c 300 /tmp/warmup-resp.json; echo; }
}

for port in $NODES; do
  echo "== Nodo :$port"
  for r in $(seq 1 "$ROUNDS"); do
    call "$port" "/workflow/invoke/${WF_NAME}" "giro $r  workflow ${WF_NAME}"
    for fn in $VARIANT_FUNCS; do
      call "$port" "/invoke/${fn}" "giro $r  ${fn}"
    done
  done
done

echo
echo "== Attendo che i nodi spingano le metriche (40 s)"
sleep 40
echo "== Esecuzioni misurate per funzione e nodo (Pushgateway)"
curl -s "$PUSHGW" | grep '^completed_count{' \
  | sed -E 's/.*function="([^"]*)".*node="([^"]*)".*\} ([0-9.e+]+)/\1 \2 \3/' \
  | sort | awk '{printf "  %-24s %-28s %s\n", $1, $2, $3}'