#!/usr/bin/env bash
# Test della correzione del punto 17 di EnergyLessPolicy (11/11): quando il
# piano non riesce a rispettare la deadline residua a metà catena, TUTTI i task
# devono comunque entrare nel piano (prima la visita si fermava e i task
# successivi restavano fuori, eseguiti in locale senza essere valutati).
#
# Basta un solo nodo: il bug è nella costruzione del piano, non nell'offloading.
#
# Cosa fa:
#   1. registra funzioni e workflow (test-energyless-variants.sh --no-invoke),
#      a meno di --no-register;
#   2. opzionale: N invocazioni di riscaldamento SENZA deadline, così Prometheus
#      ha i tempi reali di esecuzione e init (tuning preliminare suggerito da
#      Cecilia);
#   3. invoca il workflow con ciascuna MaxRespT indicata e, per ogni richiesta,
#      stampa dove è girato ogni task e se la richiesta è COMPLETATA (tempo di
#      risposta <= MaxRespT) o FALLITA, con il conteggio finale.
#
# Cosa controllare nel log del nodo (vedi le istruzioni in chat):
#   - "il piano prevede di sforare la deadline al task ..."  (una volta per richiesta)
#   - "piano per la richiesta ... (3 task, ...)"           (tutti i task nel piano)
#
# Con due nodi, usa --no-register dalla seconda esecuzione in poi: ogni
# create-workflow --update genera NUOVI id dei task (shortuuid), ma il vicino
# tiene in cache la definizione vecchia per cache.expiration (60 s di default);
# una ripresa remota entro quel tempo fallisce con "partial data not found".
#
# --max-resp-t accetta più deadline separate da spazi ("120 0.5 120": tre
# richieste di fila); --repeat N ripete ogni deadline N volte. Il riepilogo
# finale compare solo quando le richieste sono più di una: confrontalo con la
# riga "contatori:" che il nodo scrive nel log a ogni richiesta (punto 26).
#
# Uso: test-energyless-deadline.sh [--host H] [--port 1323] [--no-register]
#                                  [--max-resp-t "8"] [--repeat 1]
#                                  [--min-accuracy 0.95] [--warmup 0]
#                                  [--workflow euler_variants_test]

set -euo pipefail

HOST="${SERVERLEDGE_HOST:-localhost}"
PORT="${SERVERLEDGE_PORT:-1323}"
WORKFLOW_NAME="${SERVERLEDGE_TEST_WORKFLOW:-euler_variants_test}"
MAX_RESP_TS="8"
MIN_ACCURACY="0.95"
WARMUP=0
REGISTER=1
REPEAT=1

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --max-resp-t) MAX_RESP_TS="$2"; shift 2 ;;
    --min-accuracy) MIN_ACCURACY="$2"; shift 2 ;;
    --warmup) WARMUP="$2"; shift 2 ;;
    --workflow) WORKFLOW_NAME="$2"; shift 2 ;;
    --no-register) REGISTER=0; shift ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    -h|--help) sed -n 2,40p "$0"; exit 0 ;;
    *) printf 'Argomento sconosciuto: %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ "$REPEAT" =~ ^[1-9][0-9]*$ ]] || { printf -- '--repeat vuole un intero >= 1\n' >&2; exit 2; }

for cmd in curl python3; do
  command -v "$cmd" >/dev/null 2>&1 || { printf '%s è necessario\n' "$cmd" >&2; exit 1; }
done

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
URL="http://${HOST}:${PORT}"

if ! curl -fsS "${URL}/status" >/dev/null 2>&1; then
  printf 'Nessuna risposta da %s/status: il nodo è acceso?\n' "$URL" >&2
  exit 1
fi

if [[ "$REGISTER" -eq 1 ]]; then
  "$HERE/test-energyless-variants.sh" --host "$HOST" --port "$PORT" --no-invoke
else
  printf 'Registrazione saltata (--no-register): uso le definizioni già presenti.\n'
fi

OUT="$(mktemp "${TMPDIR:-/tmp}/deadline-resp.XXXXXX")"
trap 'rm -f "$OUT"' EXIT

invoke() { # $1 = corpo QoS JSON
  curl -sS -o "$OUT" -w '%{http_code}' -X POST "${URL}/workflow/invoke/${WORKFLOW_NAME}" \
    -H 'Content-Type: application/json' \
    -d "{\"Params\":{},\"QoS\":$1,\"CanDoOffloading\":true,\"Async\":false}"
}

if [[ "$WARMUP" -gt 0 ]]; then
  printf '\nRiscaldamento: %s invocazioni senza deadline...\n' "$WARMUP"
  for ((i = 1; i <= WARMUP; i++)); do
    code="$(invoke "{\"MinAccuracy\":${MIN_ACCURACY}}")"
    printf '  #%d HTTP %s\n' "$i" "$code"
  done
  printf 'Attendi che Prometheus aggiorni le metriche (intervallo di scrape) prima di proseguire.\n'
  read -r -p 'Premi Invio per continuare... ' _
fi

DEADLINES=()
for maxt in $MAX_RESP_TS; do
  for ((k = 1; k <= REPEAT; k++)); do DEADLINES+=("$maxt"); done
done

completed=0
failed=0
errors=0
n=0
for maxt in "${DEADLINES[@]}"; do
  n=$((n + 1))
  if [[ ${#DEADLINES[@]} -gt 1 ]]; then
    printf '\n=== Invocazione %d/%d con MaxRespT = %s s, MinAccuracy = %s ===\n' "$n" "${#DEADLINES[@]}" "$maxt" "$MIN_ACCURACY"
  else
    printf '\n=== Invocazione con MaxRespT = %s s, MinAccuracy = %s ===\n' "$maxt" "$MIN_ACCURACY"
  fi
  code="$(invoke "{\"MaxRespT\":${maxt},\"MinAccuracy\":${MIN_ACCURACY}}")"
  printf 'HTTP %s\n' "$code"
  result="$(python3 -I - "$OUT" "$maxt" <<'PY'
import json, sys
raw = open(sys.argv[1], encoding="utf-8").read()
max_t = float(sys.argv[2])
try:
    resp = json.loads(raw)
except ValueError:
    print(raw[:500], file=sys.stderr); print("ERRORE"); sys.exit(0)
if not isinstance(resp, dict):
    # Risposta di errore del nodo (es. HTTP 500): il corpo è una stringa JSON.
    print("errore dal nodo: %s" % resp, file=sys.stderr); print("ERRORE"); sys.exit(0)
reports = resp.get("Reports") or {}
if not reports:
    print(raw[:500], file=sys.stderr); print("ERRORE"); sys.exit(0)
print("%-16s %-12s %-10s %s" % ("task", "nodo", "variante", "durata s"), file=sys.stderr)
for name in sorted(reports):
    r = reports[name]
    print("%-16s %-12s %-10s %.3f" % (
        name, (r.get("ExecutionNode") or "?")[-8:],
        "sì" if not r.get("isDefault", True) else "no", r.get("Duration", 0.0)), file=sys.stderr)
rt = resp.get("ResponseTime", 0.0)
esito = "COMPLETATA" if rt <= max_t else "FALLITA"
print("tempo di risposta %.3f s, deadline %.3f s -> %s" % (rt, max_t, esito), file=sys.stderr)
print(esito)
PY
)"
  case "$result" in
    COMPLETATA) completed=$((completed + 1)) ;;
    FALLITA) failed=$((failed + 1)) ;;
    *) errors=$((errors + 1)) ;;
  esac
done

if [[ ${#DEADLINES[@]} -gt 1 ]]; then
  printf '\nRiepilogo di %d richieste: entro la deadline %d, oltre la deadline %d, in errore %d\n' \
    "${#DEADLINES[@]}" "$completed" "$failed" "$errors"
  printf 'Confronta con il conteggio "contatori:" nel log del nodo (ultima riga).\n'
fi
printf 'Nel log del nodo: "piano per la richiesta", "prevede di sforare la deadline", "contatori:".\n'