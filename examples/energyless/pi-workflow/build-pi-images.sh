#!/usr/bin/env bash
# Costruisce le immagini del workflow pi-integration (16 tag della stessa
# immagine, che differiscono solo per le variabili d'ambiente):
#   valejin/pi-workflow:c<i>-base   funzione base del ramo i (Simpson, N_BASE pannelli)
#   valejin/pi-workflow:c<i>-trap   variante 1 del ramo i (trapezi, N_TRAP pannelli)
#   valejin/pi-workflow:c<i>-fast   variante 2 del ramo i (Simpson, N_FAST pannelli)
#   valejin/pi-workflow:reduce
# Default: parametri dell'esempio del professore x100 (con x1000 la base
# durava 12 s per ramo sui nodi locali).
# executor.py è quello delle immagini di Pallagrosi (prime-finder).
#
# Uso: examples/energyless/pi-workflow/build-pi-images.sh [--push]
#      PI_BASE_IMAGE=mpallagrosi/mobilenet:latest .../build-pi-images.sh   (numpy già presente)
set -euo pipefail
cd "$(dirname "$0")"

REPO="${PI_IMAGE_REPO:-valejin/pi-workflow}"
BASE_IMAGE="${PI_BASE_IMAGE:-python:3.9-slim}"   # oppure mpallagrosi/mobilenet:latest
N_BASE="${PI_N_BASE:-10000000}"   # Simpson, 1e7 pannelli
N_TRAP="${PI_N_TRAP:-10000000}"   # trapezi, 1e7 pannelli
N_FAST="${PI_N_FAST:-6400}"       # Simpson, 6400 pannelli
EXECUTOR="${PI_EXECUTOR:-$HOME/tesi/serverledge-deployment/workflows/prime-search/prime-finder/executor.py}"
[[ -f "$EXECUTOR" ]] || { echo "manca $EXECUTOR (impostare PI_EXECUTOR)" >&2; exit 1; }
cp "$EXECUTOR" executor.py

build() {   # build <tag> <build-arg>...
  local tag="$1"; shift
  echo "== $REPO:$tag"
  docker build -q --build-arg BASE_IMAGE="$BASE_IMAGE" -t "$REPO:$tag" "$@" . >/dev/null
  if [[ "$PUSH" == 1 ]]; then
    # Docker Hub a volte va in timeout: fino a 5 tentativi; gli strati già
    # caricati non vengono ricaricati
    local try
    for try in 1 2 3 4 5; do
      docker push -q "$REPO:$tag" >/dev/null && break
      echo "   push non riuscito (tentativo $try/5), riprovo tra 10 s" >&2
      sleep 10
      [[ $try == 5 ]] && { echo "push di $REPO:$tag fallito" >&2; exit 1; }
    done
  fi
}
PUSH=0
[[ "${1:-}" == "--push" ]] && PUSH=1

for i in 0 1 2 3 4; do
  build "c$i-base" --build-arg PI_CHUNK=$i --build-arg PI_METHOD=simpson   --build-arg PI_N="$N_BASE"
  build "c$i-trap" --build-arg PI_CHUNK=$i --build-arg PI_METHOD=trapezoid --build-arg PI_N="$N_TRAP"
  build "c$i-fast" --build-arg PI_CHUNK=$i --build-arg PI_METHOD=simpson   --build-arg PI_N="$N_FAST"
done
build reduce --build-arg PI_TASK=reduce

docker images "$REPO" --format '{{.Repository}}:{{.Tag}}  {{.Size}}'