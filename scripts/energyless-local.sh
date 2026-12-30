#!/usr/bin/env bash
# Avvia (o ferma) tutto il necessario per i test locali di EnergyLess:
# etcd, Prometheus, Pushgateway e i nodi (cloud A, cloud B se configurato,
# edge B, edge A).
#
# Uso (dalla cartella del repo):
#   scripts/energyless-local.sh start     # avvia tutto e aspetta che sia pronto
#   scripts/energyless-local.sh stop      # ferma i tre nodi (etcd e Prometheus restano)
#   scripts/energyless-local.sh restart   # stop + start
#   scripts/energyless-local.sh status    # stato di servizi e nodi
#   scripts/energyless-local.sh logs A    # segue il log di un nodo (A, B, cloud, cloudB)
#
# Opzioni (variabili d'ambiente):
#   CLEAN_METRICS=1   riavvia il Pushgateway da vuoto (azzera le misure)
#   WAIT_DISCOVERY=60 secondi massimi di attesa perche' A trovi B
#   KEEP_CONTAINERS=1 a stop/restart non elimina i container delle funzioni
#
# A ogni stop (e quindi restart) vengono eliminati i container delle funzioni:
# Serverledge non li rimuove quando il nodo si ferma, e dopo alcuni riavvii si
# accumulano (220 container il 23/12) fino a esaurire la memoria di WSL.
# Restano solo etcd, Prometheus e Pushgateway (SERVICES qui sotto).
#
# I log dei nodi vanno in /tmp/nodeA.log, /tmp/nodeB.log, /tmp/nodeCloud.log,
# gli stessi file usati finora nei comandi di controllo.
set -u

REPO="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO" || exit 1

BIN="bin/serverledge"
CONF_CLOUD="energyless-cloud.yaml"
CONF_CLOUD_B="energyless-cloud-b.yaml"   # seconda regione cloud (opzionale)
CONF_B="energyless-edge-b.yaml"
CONF_A="energyless-edge-a.yaml"
LOG_CLOUD="/tmp/nodeCloud.log"
LOG_CLOUD_B="/tmp/nodeCloudB.log"
LOG_B="/tmp/nodeB.log"
LOG_A="/tmp/nodeA.log"
PORT_CLOUD=1328
PORT_CLOUD_B=1329
PORT_B=1324
PORT_A=1323
UDP_B=9877
WAIT_DISCOVERY="${WAIT_DISCOVERY:-60}"
CLEAN_METRICS="${CLEAN_METRICS:-0}"
KEEP_CONTAINERS="${KEEP_CONTAINERS:-0}"
SERVICES="Etcd-server|prometheusLocal|pushgateway"   # container da non toccare

ok()   { echo "  [ok] $*"; }
warn() { echo "  [!!] $*"; }
step() { echo; echo "== $*"; }

check_yaml() {
  local f="$1"
  if [ ! -f "$f" ]; then warn "manca il file $f"; return 1; fi
  if ! python3 -c "import yaml,sys; yaml.safe_load(open('$f'))" 2>/dev/null; then
    warn "$f non e' YAML valido (controlla indentazione e righe unite)"; return 1
  fi
  ok "$f valido"
}

wait_status() {
  # aspetta che /status del nodo risponda (max 30 s)
  local port="$1" name="$2"
  for _ in $(seq 1 30); do
    if curl -s --max-time 2 "http://localhost:${port}/status" | grep -q TotalMemory; then
      local mem
      mem=$(curl -s --max-time 2 "http://localhost:${port}/status" | grep -o '"TotalMemory":[0-9]*' | cut -d: -f2)
      ok "$name risponde su :$port (memoria container ${mem} MB)"
      return 0
    fi
    sleep 1
  done
  warn "$name non risponde su :$port dopo 30 s: guarda il log"
  return 1
}

start_node() {
  # avvia un nodo in background con il suo log
  local conf="$1" log="$2" name="$3"
  if pgrep -f "$BIN $conf" >/dev/null; then
    warn "$name era gia' in esecuzione: lo fermo e lo riavvio"
    pkill -f "$BIN $conf"; sleep 1
  fi
  nohup "$BIN" "$conf" >"$log" 2>&1 &
  sleep 1
  if grep -q "Config file parsing failed" "$log"; then
    warn "$name: 'Config file parsing failed' in $log"
  fi
}

start_services() {
  step "Servizi di supporto"
  # etcd: riavvia il container se esiste, altrimenti lo crea
  if docker ps --format '{{.Names}}' | grep -qx Etcd-server; then
    ok "etcd gia' attivo"
  else
    docker start Etcd-server >/dev/null 2>&1 || sh scripts/start-etcd.sh >/dev/null
    ok "etcd avviato"
  fi

  # Pushgateway
  if [ "$CLEAN_METRICS" = "1" ]; then
    docker rm -f pushgateway >/dev/null 2>&1
  fi
  if docker ps --format '{{.Names}}' | grep -qx pushgateway; then
    ok "Pushgateway gia' attivo"
  else
    docker rm -f pushgateway >/dev/null 2>&1
    sh scripts/start-pushgateway.sh >/dev/null
    ok "Pushgateway avviato"
  fi

  # Prometheus sulla rete dell'host, cosi' localhost:9091 funziona anche se
  # cambia l'IP di WSL
  if docker ps --format '{{.Names}}' | grep -qx prometheusLocal; then
    ok "Prometheus gia' attivo"
  else
    docker rm -f prometheusLocal >/dev/null 2>&1
    docker run --name prometheusLocal -d --rm --network host \
      -v "$REPO/prometheus.yml:/etc/prometheus/prometheus.yml" \
      prom/prometheus:v2.37.1 --config.file=/etc/prometheus/prometheus.yml >/dev/null
    ok "Prometheus avviato (rete host)"
  fi
}

start_all() {
  if [ ! -x "$BIN" ]; then echo "Manca $BIN: lancia prima 'make serverledge'"; exit 1; fi
  step "Configurazioni"
  local bad=0
  for f in "$CONF_CLOUD" "$CONF_B" "$CONF_A"; do check_yaml "$f" || bad=1; done
  if [ -f "$CONF_CLOUD_B" ]; then check_yaml "$CONF_CLOUD_B" || bad=1; fi
  [ "$bad" = 1 ] && { echo "Correggi i file sopra e rilancia."; exit 1; }

  start_services

  step "Nodi (cloud, poi edge B, poi edge A)"
  start_node "$CONF_CLOUD" "$LOG_CLOUD" "cloud A"
  wait_status "$PORT_CLOUD" "cloud A"
  if [ -f "$CONF_CLOUD_B" ]; then
    start_node "$CONF_CLOUD_B" "$LOG_CLOUD_B" "cloud B"
    wait_status "$PORT_CLOUD_B" "cloud B"
  fi
  start_node "$CONF_B" "$LOG_B" "edge B"
  wait_status "$PORT_B" "edge B"
  start_node "$CONF_A" "$LOG_A" "edge A"
  wait_status "$PORT_A" "edge A"

  step "Scoperta di B da parte di A (max ${WAIT_DISCOVERY} s)"
  local found=0
  for _ in $(seq 1 "$WAIT_DISCOVERY"); do
    if grep -q ":${UDP_B}" "$LOG_A"; then found=1; break; fi
    sleep 1
  done
  if [ "$found" = 1 ]; then ok "A ha trovato B"; else warn "A non ha ancora trovato B: riprova 'status' tra poco"; fi

  step "Configurazione della policy letta da A"
  grep -E "Configured offloading policy|vincolo di accuratezza|ChoiceTask: strategia" "$LOG_A" | sed 's/^/  /'
  sleep 5
  grep -E "target cloud dell'area" "$LOG_A" | tail -3 | sed 's/^/  /'

  echo
  echo "Pronto. Log: $LOG_A, $LOG_B, $LOG_CLOUD (e $LOG_CLOUD_B se c'e' il cloud B)"
  echo "Per fermare i nodi: scripts/energyless-local.sh stop"
}

stop_all() {
  step "Arresto dei nodi"
  for conf in "$CONF_A" "$CONF_B" "$CONF_CLOUD" "$CONF_CLOUD_B"; do
    if pgrep -f "$BIN $conf" >/dev/null; then pkill -f "$BIN $conf"; ok "fermato $conf"; fi
  done
  sleep 1
  pgrep -af "$BIN" >/dev/null && warn "restano processi serverledge: $(pgrep -af "$BIN")" || ok "nessun nodo in esecuzione"
  if [ "$KEEP_CONTAINERS" != "1" ]; then
    local ids n
    ids=$(docker ps -a --format '{{.ID}} {{.Names}}' | grep -vE " ($SERVICES)\$" | awk '{print $1}')
    n=$(printf '%s\n' "$ids" | grep -c . || true)
    if [ "$n" -gt 0 ]; then
      printf '%s\n' "$ids" | xargs -r docker rm -f >/dev/null 2>&1
      ok "eliminati $n container delle funzioni"
    else
      ok "nessun container delle funzioni da eliminare"
    fi
  fi
  echo "  (etcd, Prometheus e Pushgateway restano attivi)"
}

status_all() {
  step "Container"
  docker ps --format '  {{.Names}}  {{.Status}}' | grep -E "$SERVICES" || warn "nessun servizio attivo"
  echo "  container delle funzioni: $(docker ps -q | grep -c . || true) in tutto, servizi compresi"
  free -h | awk 'NR==2 {print "  memoria: usata " $3 " su " $2 ", disponibile " $7}'
  step "Nodi"
  for pn in "$PORT_CLOUD:cloud A" "$PORT_CLOUD_B:cloud B" "$PORT_B:edge B" "$PORT_A:edge A"; do
    local port="${pn%%:*}" name="${pn#*:}"
    local mem
    mem=$(curl -s --max-time 2 "http://localhost:${port}/status" | grep -o '"TotalMemory":[0-9]*' | cut -d: -f2)
    if [ -n "$mem" ]; then ok "$name su :$port (memoria ${mem} MB)"; else warn "$name non risponde su :$port"; fi
  done
  grep -q ":${UDP_B}" "$LOG_A" 2>/dev/null && ok "A ha trovato B" || warn "A non ha (ancora) trovato B"
  step "Prometheus"
  curl -s --max-time 2 http://localhost:9090/api/v1/targets \
    | python3 -c "import json,sys; [print('  ', t['scrapeUrl'], t['health']) for t in json.load(sys.stdin)['data']['activeTargets']]" 2>/dev/null \
    || warn "Prometheus non risponde"
}

case "${1:-}" in
  start)   start_all ;;
  stop)    stop_all ;;
  restart) stop_all; start_all ;;
  status)  status_all ;;
  logs)
    case "${2:-A}" in
      A|a) tail -f "$LOG_A" ;;
      B|b) tail -f "$LOG_B" ;;
      cloud|Cloud|c|cloudA) tail -f "$LOG_CLOUD" ;;
      cloudB|cloud-b) tail -f "$LOG_CLOUD_B" ;;
      *) echo "Nodo sconosciuto: usa A, B, cloud o cloudB"; exit 1 ;;
    esac ;;
  *)
    sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
    exit 1 ;;
esac