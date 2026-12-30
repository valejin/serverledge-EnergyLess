#!/usr/bin/env bash
# Prova automatica di più configurazioni del vincolo di accuratezza di
# EnergyLessPolicy (greedy, budget con diversi gamma, fattore correttivo del
# punto 30) senza modificare a mano il file di configurazione.
#
# Per ogni configurazione lo script:
#   1. scrive accuracy.strategy / accuracy.budget.gamma / accuracy.correction.*
#      nel file di configurazione della policy;
#   2. avvia il nodo A in background (log in OUT_DIR/node-a-<config>.log);
#   3. aspetta che A risponda e che abbia scoperto il nodo B;
#   4. lancia scripts/compare-energyless-accuracy.sh sui workflow e soglie
#      indicati;
#   5. ferma il nodo A.
# Alla fine ripristina il file di configurazione originale e scrive in OUT_DIR:
#   - risultati.csv : una riga per richiesta (configurazione, workflow, task,
#                     soglia, varianti scelte, accuratezza, tempi, energia,
#                     CO2, costo stimati e reali);
#   - report.md     : per ogni workflow i task che contiene e le varianti
#                     disponibili, poi per ogni soglia una tabella con le
#                     medie di ogni configurazione e la differenza rispetto
#                     al greedy; in fondo un riepilogo per configurazione.
#
# Prerequisiti (come per le prove manuali):
#   - etcd, Pushgateway e Prometheus attivi;
#   - nodo B già avviato (lo script lo controlla ma non lo avvia);
#   - funzioni e workflow già registrati:
#       scripts/test-energyless-variants.sh          (euler_variants_test)
#       scripts/compare-energyless-accuracy.sh --register
#                                                    (euler_graded_test, euler_graded6_test)
#   - nessun nodo A già attivo sulla porta di A (oppure --kill-existing).
#
# Uso:
#   ./scripts/sweep-energyless-accuracy.sh [--configs "greedy budget:0.5 budget:1 budget:2"]
#        [--repeat 5] [--skip-first 1] [--node-a-conf energyless-node-a-prom.yaml]
#        [--kill-existing] [--out-dir DIR]
#
# Formato di --configs (separate da spazi):
#   greedy                 greedy
#   budget:G               formula del prof. con gamma = G (budget:1 = versione base)
#   corrected:B:G          fattore correttivo del punto 30, beta = B, gamma = G
set -euo pipefail

CONFIGS="greedy budget:0.5 budget:1 budget:2"
REPEAT=5
SKIP_FIRST=1
NODE_A_CONF="energyless-node-a-prom.yaml"
POLICY_CONF="examples/energyless/energyless-config.yaml"
HOST="localhost"
PORT_A=1323
PORT_B=1324
B_UDP_PORT=9877
SHORT_WORKFLOWS="euler_graded_test euler_variants_test"
SHORT_THRESHOLDS="0.64 0.72 0.81"
LONG_WORKFLOWS="euler_graded6_test"
LONG_THRESHOLDS="0.5 0.6 0.7"
DISCOVERY_TIMEOUT=300
KILL_EXISTING=false
OUT_DIR=""
REPORT_ONLY=""

usage() {
  sed -n 2,42p "$0"
  cat <<USAGE

Altre opzioni:
  --short-workflows "W1 W2"   workflow corti (default "$SHORT_WORKFLOWS")
  --short-thresholds "..."    soglie per i workflow corti (default "$SHORT_THRESHOLDS")
  --long-workflows "W"        workflow lunghi (default "$LONG_WORKFLOWS"; "" per saltarli)
  --long-thresholds "..."     soglie per i workflow lunghi (default "$LONG_THRESHOLDS")
  --policy-conf FILE          file della policy (default $POLICY_CONF)
  --port-a / --port-b / --b-udp-port   porte dei nodi (default $PORT_A / $PORT_B / $B_UDP_PORT)
  --discovery-timeout S       attesa massima perché A trovi B (default $DISCOVERY_TIMEOUT s)
  --report-only DIR           non lancia prove: rigenera report.md e risultati.csv dai log
                              già presenti in DIR (una cartella prodotta da questo script)
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --configs) CONFIGS="$2"; shift 2 ;;
    --repeat) REPEAT="$2"; shift 2 ;;
    --skip-first) SKIP_FIRST="$2"; shift 2 ;;
    --node-a-conf) NODE_A_CONF="$2"; shift 2 ;;
    --policy-conf) POLICY_CONF="$2"; shift 2 ;;
    --host) HOST="$2"; shift 2 ;;
    --port-a) PORT_A="$2"; shift 2 ;;
    --port-b) PORT_B="$2"; shift 2 ;;
    --b-udp-port) B_UDP_PORT="$2"; shift 2 ;;
    --short-workflows) SHORT_WORKFLOWS="$2"; shift 2 ;;
    --short-thresholds) SHORT_THRESHOLDS="$2"; shift 2 ;;
    --long-workflows) LONG_WORKFLOWS="$2"; shift 2 ;;
    --long-thresholds) LONG_THRESHOLDS="$2"; shift 2 ;;
    --discovery-timeout) DISCOVERY_TIMEOUT="$2"; shift 2 ;;
    --kill-existing) KILL_EXISTING=true; shift ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --report-only) REPORT_ONLY="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage; printf 'Argomento sconosciuto: %s\n' "$1" >&2; exit 2 ;;
  esac
done

write_report() {
  python3 -I - "$OUT_DIR" "$SKIP_FIRST" "$OUT_DIR/funzioni.json" "$OUT_DIR/sessioni.tsv" <<'PY'
import csv, json, re, statistics, sys, os
from collections import OrderedDict, Counter

out_dir, skip, catalog_path, sessions_path = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
catalog = json.load(open(catalog_path)) if os.path.exists(catalog_path) else {}
sessions = list(csv.DictReader(open(sessions_path), delimiter="\t"))

def base_of(fn):
    return catalog.get(fn, {}).get("base") or fn

def variant_label(fn):
    if fn in catalog:
        return "%s (acc. %s, speedup %s)" % (fn, catalog[fn]["utility"], catalog[fn]["speedup"])
    return "%s (originale, acc. 1)" % fn

def short(fn):
    if fn in catalog:
        return "%s(%s)" % (fn, catalog[fn]["utility"])
    return "%s(1)" % fn

def config_label(f):
    s = f.get("strategia", "?")
    num = lambda x: x.rstrip("0").rstrip(".") if "." in x else x
    if s == "greedy":
        return "greedy"
    if s == "budget":
        return "budget g=%s" % num(f.get("gamma", "?"))
    if s == "corrected":
        return "corrected b=%s g=%s" % (num(f.get("beta", "?")), num(f.get("gamma", "?")))
    return s

metrics = [("tempo_task_reale", "tempo task s", 2), ("risposta", "risposta s", 2),
           ("energia_reale", "energia J", 1), ("co2_reale", "CO2 g", 5), ("costo_reale", "costo", 4)]

def fnum(f, k):
    try:
        return float(f[k])
    except (KeyError, ValueError):
        return float("nan")

rows = []
for sess in sessions:
    path = os.path.join(out_dir, sess["log"])
    if not os.path.exists(path):
        continue
    with open(path, errors="replace") as fh:
        for line in fh:
            if "consuntivo richiesta" not in line:
                continue
            f = dict(re.findall(r"(\w+)=([^\s|]+)", line))
            if "accuratezza" not in f:
                continue
            f["config"] = config_label(f)
            f["sessione"] = sess["config"]
            rows.append(f)

# Scarta le prime `skip` richieste di ogni (configurazione, workflow, soglia).
seen = Counter()
for f in rows:
    key = (f["config"], f["workflow"], f["soglia"])
    seen[key] += 1
    f["ripetizione"] = seen[key]
    f["scartata"] = seen[key] <= skip

def chosen(f):
    items = []
    for item in f.get("varianti", "").split(","):
        if ":" in item:
            t, fn = item.split(":", 1)
            items.append((t, fn))
    items.sort(key=lambda x: (len(x[0]), x[0]))
    return items

# Struttura di ogni workflow: task -> funzione originale.
wf_tasks = OrderedDict()
for f in rows:
    if f["workflow"] not in wf_tasks:
        wf_tasks[f["workflow"]] = [(t, base_of(fn)) for t, fn in chosen(f)]

# Gruppi (workflow, soglia, configurazione) con le richieste tenute.
groups = OrderedDict()
for f in rows:
    if not f["scartata"]:
        groups.setdefault((f["workflow"], f["soglia"], f["config"]), []).append(f)

# Richieste anomale: potenza media (energia / tempo dei task) lontana più del
# 30% dalla mediana del gruppo, di solito un task finito su un altro nodo.
OUTLIER = 0.30
for key, fs in groups.items():
    powers = [fnum(f, "energia_reale") / fnum(f, "tempo_task_reale") for f in fs if fnum(f, "tempo_task_reale") > 0]
    med = statistics.median(powers) if powers else 0
    for f in fs:
        t = fnum(f, "tempo_task_reale")
        p = fnum(f, "energia_reale") / t if t > 0 else 0
        f["potenza"] = p
        f["anomala"] = med > 0 and abs(p - med) / med > OUTLIER

# CSV, una riga per richiesta
csv_path = os.path.join(out_dir, "risultati.csv")
with open(csv_path, "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["configurazione", "strategia", "beta", "gamma", "workflow", "n_task", "task (funzione originale)",
                "soglia", "ripetizione", "scartata", "anomala", "varianti scelte", "accuratezza",
                "tempo_task_stimato", "tempo_task_reale", "risposta",
                "energia_stimata", "energia_reale", "co2_stimata", "co2_reale", "costo_stimato", "costo_reale"])
    for f in rows:
        tasks = wf_tasks.get(f["workflow"], [])
        w.writerow([f["config"], f.get("strategia"), f.get("beta"), f.get("gamma"), f["workflow"], len(tasks),
                    " ".join("%s:%s" % t for t in tasks), f["soglia"], f["ripetizione"], int(f["scartata"]),
                    int(f.get("anomala", False)), " ".join("%s:%s" % c for c in chosen(f)), f["accuratezza"],
                    f.get("tempo_task_stimato"), f.get("tempo_task_reale"), f.get("risposta"),
                    f.get("energia_stimata"), f.get("energia_reale"), f.get("co2_stimata"), f.get("co2_reale"),
                    f.get("costo_stimato"), f.get("costo_reale")])

def med(fs, k):
    vals = [fnum(x, k) for x in fs]
    vals = [v for v in vals if v == v]
    return statistics.median(vals) if vals else float("nan")

def avg(fs, k):
    vals = [fnum(x, k) for x in fs]
    vals = [v for v in vals if v == v]
    return statistics.mean(vals) if vals else float("nan")

def pct(v, b):
    if not b or b != b or v != v:
        return None
    return 100 * (v - b) / b

configs = []
for (_, _, c) in groups:
    if c not in configs:
        configs.append(c)
configs.sort(key=lambda c: (c != "greedy", c))

md = []
md.append("# Confronto delle configurazioni del vincolo di accuratezza\n")
md.append("Valori reali, **mediana** delle richieste di ogni gruppo (la media è nel CSV), scartate le prime %d richieste di ogni gruppo. Tra parentesi la differenza rispetto al greedy con la stessa soglia.\n" % skip)

md.append("## Sessioni\n")
md.append("| Configurazione | Log | Invocazioni | Decisioni di offload | Intensità media (g CO2 / kJ) |")
md.append("|---|---|---|---|---|")
for s in sessions:
    fs = [f for f in rows if f["sessione"] == s["config"] and not f["scartata"]]
    e = sum(fnum(f, "energia_reale") for f in fs)
    c = sum(fnum(f, "co2_reale") for f in fs)
    ratio = "%.4f" % (1000 * c / e) if e > 0 else ""
    md.append("| %s | %s | %s | %s | %s |" % (s["config"], s["log"], s["invocazioni"], s["offload"], ratio))
md.append("")
md.append("- Se le decisioni di offload sono meno delle invocazioni, in quella sessione alcune richieste sono rimaste sul nodo A: energia e CO2 non sono confrontabili.")
md.append("- L'intensità media (CO2 per energia) dovrebbe essere uguale in tutte le sessioni. Se una sessione ha un valore diverso, la traccia di carbon intensity è cambiata durante quella sessione: per confrontarla conta l'energia, non la CO2.\n")

anomalies = [f for fs in groups.values() for f in fs if f.get("anomala")]
if anomalies:
    md.append("## Richieste anomale\n")
    md.append("Richieste con potenza media (energia / tempo dei task) lontana più del %d%% dalla mediana del loro gruppo, di solito perché un task è finito su un altro nodo. La mediana ne limita l'effetto; nel CSV sono segnate nella colonna `anomala`.\n" % int(OUTLIER * 100))
    md.append("| Configurazione | Workflow | Soglia | Ripetizione | Tempo task s | Energia J | Potenza W |")
    md.append("|---|---|---|---|---|---|---|")
    for f in anomalies:
        md.append("| %s | %s | %s | %d | %.2f | %.1f | %.2f |" % (f["config"], f["workflow"], f["soglia"], f["ripetizione"],
                  fnum(f, "tempo_task_reale"), fnum(f, "energia_reale"), f["potenza"]))
    md.append("")

summary = {c: {"energia_reale": [], "tempo_task_reale": []} for c in configs}
for wf, tasks in wf_tasks.items():
    md.append("## Workflow %s\n" % wf)
    md.append("%d task: %s.\n" % (len(tasks), ", ".join("%s → %s" % t for t in tasks)))
    for b in OrderedDict((b, None) for _, b in tasks):
        vs = sorted((n for n, v in catalog.items() if v.get("base") == b), key=lambda n: -(catalog[n]["utility"] or 0))
        md.append("- **%s** (originale, acc. 1); varianti: %s" % (b, ", ".join(variant_label(v) for v in vs) or "nessuna"))
    md.append("")
    for thr in sorted({s for (w, s, _) in groups if w == wf}, key=float):
        md.append("### Soglia %s\n" % thr)
        md.append("| Configurazione | n | Varianti scelte | Accuratezza | " + " | ".join(m[1] for m in metrics) + " |")
        md.append("|---|---|---|---|" + "---|" * len(metrics))
        base = groups.get((wf, thr, "greedy"))
        for c in configs:
            fs = groups.get((wf, thr, c))
            if not fs:
                continue
            combo = Counter(" ".join(short(fn) for _, fn in chosen(f)) for f in fs).most_common(1)[0][0]
            cells = []
            for k, _, d in metrics:
                v = med(fs, k)
                cell = ("%." + str(d) + "f") % v
                if base and c != "greedy":
                    p = pct(v, med(base, k))
                    if p is not None:
                        cell += " (%+.0f%%)" % p
                        if k in summary[c]:
                            summary[c][k].append(p)
                cells.append(cell)
            md.append("| %s | %d | %s | %.3f | %s |" % (c, len(fs), combo, avg(fs, "accuratezza"), " | ".join(cells)))
        md.append("")

md.append("## Riepilogo per configurazione\n")
md.append("Differenza rispetto al greedy, calcolata sulle mediane di ogni caso (workflow e soglia); negativo = meglio del greedy.\n")
md.append("| Configurazione | Casi | Energia: media | Energia: mediana | Energia: migliore | Energia: peggiore | Tempo task: media |")
md.append("|---|---|---|---|---|---|---|")
for c in configs:
    if c == "greedy" or not summary[c]["energia_reale"]:
        continue
    e = summary[c]["energia_reale"]
    t = summary[c]["tempo_task_reale"]
    md.append("| %s | %d | %+.1f%% | %+.1f%% | %+.1f%% | %+.1f%% | %+.1f%% |" % (
        c, len(e), statistics.mean(e), statistics.median(e), min(e), max(e), statistics.mean(t) if t else float("nan")))
md.append("")

report = os.path.join(out_dir, "report.md")
open(report, "w").write("\n".join(md) + "\n")
print("\nRisultati:\n  %s\n  %s" % (report, csv_path))

PY
}

cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.."

if [[ -n "$REPORT_ONLY" ]]; then
  OUT_DIR="$REPORT_ONLY"
  [[ -f "$OUT_DIR/sessioni.tsv" ]] || { echo "Non trovo $OUT_DIR/sessioni.tsv" >&2; exit 1; }
  write_report
  exit 0
fi

[[ -x bin/serverledge ]] || { echo "bin/serverledge non trovato: eseguire make" >&2; exit 1; }
[[ -f "$NODE_A_CONF" ]] || { echo "Config del nodo A non trovata: $NODE_A_CONF" >&2; exit 1; }
[[ -f "$POLICY_CONF" ]] || { echo "Config della policy non trovata: $POLICY_CONF" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl è necessario" >&2; exit 1; }
for key in accuracy.strategy accuracy.budget.gamma accuracy.correction.beta accuracy.correction.gamma; do
  grep -q "^${key}:" "$POLICY_CONF" || { echo "Manca la riga '${key}:' in $POLICY_CONF" >&2; exit 1; }
done

# Controllo delle configurazioni prima di iniziare.
for c in $CONFIGS; do
  case "$c" in
    greedy) ;;
    budget:*) [[ "${c#budget:}" =~ ^[0-9]+([.][0-9]+)?$ ]] || { echo "Configurazione non valida: $c" >&2; exit 2; } ;;
    corrected:*:*) ;;
    *) echo "Configurazione non valida: $c (usare greedy, budget:G, corrected:B:G)" >&2; exit 2 ;;
  esac
done

OUT_DIR="${OUT_DIR:-results/accuracy-sweep-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT_DIR"

echo "Risultati in $OUT_DIR"
echo "Controllo del nodo B su ${HOST}:${PORT_B}..."
# Il nodo B deve essere attivo.
if ! curl -sf --max-time 5 "http://${HOST}:${PORT_B}/status" >/dev/null; then
  echo "Il nodo B non risponde su ${HOST}:${PORT_B}. Avviarlo prima, per esempio:" >&2
  echo "  bin/serverledge energyless-node-b-prom.yaml 2>&1 | tee node-b.log" >&2
  exit 1
fi

echo "Nodo B attivo. Controllo che non ci sia già un nodo A su ${HOST}:${PORT_A}..."
# Nessun nodo A già attivo.
if curl -sf --max-time 5 "http://${HOST}:${PORT_A}/status" >/dev/null; then
  if [[ "$KILL_EXISTING" == true ]]; then
    echo "Fermo il nodo A già attivo sulla porta ${PORT_A}"
    pkill -f "bin/serverledge ${NODE_A_CONF}" || true
    sleep 5
  else
    echo "C'è già un nodo sulla porta ${PORT_A}: fermarlo (Ctrl+C) o usare --kill-existing" >&2
    exit 1
  fi
fi

# Anche un processo del nodo A che non risponde occupa la porta.
if pgrep -f "bin/serverledge ${NODE_A_CONF}" >/dev/null; then
  if [[ "$KILL_EXISTING" == true ]]; then
    echo "Fermo il processo del nodo A ancora attivo"
    pkill -f "bin/serverledge ${NODE_A_CONF}" || true
    sleep 5
  else
    echo "C'è ancora un processo 'bin/serverledge ${NODE_A_CONF}': fermarlo o usare --kill-existing" >&2
    exit 1
  fi
fi

POLICY_BACKUP="$OUT_DIR/$(basename "$POLICY_CONF").orig"
cp "$POLICY_CONF" "$POLICY_BACKUP"
A_PID=""
cleanup() {
  if [[ -n "$A_PID" ]] && kill -0 "$A_PID" 2>/dev/null; then
    kill "$A_PID" 2>/dev/null || true
    wait "$A_PID" 2>/dev/null || true
  fi
  cp "$POLICY_BACKUP" "$POLICY_CONF"
  echo "File di configurazione della policy ripristinato: $POLICY_CONF"
}
trap cleanup EXIT

set_yaml() { # chiave valore
  sed -i "s|^$1:.*|$1: $2|" "$POLICY_CONF"
}

SESSIONS_FILE="$OUT_DIR/sessioni.tsv"
printf 'config\tlog\tinvocazioni\toffload\n' > "$SESSIONS_FILE"

for c in $CONFIGS; do
  label="${c//:/-}"
  log="$OUT_DIR/node-a-${label}.log"
  case "$c" in
    greedy)
      set_yaml accuracy.strategy greedy
      expect="strategia greedy" ;;
    budget:*)
      g="${c#budget:}"
      set_yaml accuracy.strategy budget
      set_yaml accuracy.budget.gamma "$g"
      expect="strategia budget" ;;
    corrected:*:*)
      rest="${c#corrected:}"; b="${rest%%:*}"; g="${rest#*:}"
      set_yaml accuracy.strategy corrected
      set_yaml accuracy.correction.beta "$b"
      set_yaml accuracy.correction.gamma "$g"
      set_yaml accuracy.correction.beta.from.variants false 2>/dev/null || true
      expect="strategia corrected" ;;
  esac

  printf '\n===== Configurazione %s (log: %s) =====\n' "$c" "$log"
  bin/serverledge "$NODE_A_CONF" > "$log" 2>&1 &
  A_PID=$!

  # A pronto
  for ((i = 0; i < 60; i++)); do
    curl -sf --max-time 5 "http://${HOST}:${PORT_A}/status" >/dev/null && break
    kill -0 "$A_PID" 2>/dev/null || { echo "Il nodo A si è fermato all'avvio, vedi $log" >&2; exit 1; }
    sleep 1
  done
  curl -sf --max-time 5 "http://${HOST}:${PORT_A}/status" >/dev/null || { echo "Il nodo A non risponde dopo 60 s, vedi $log" >&2; exit 1; }
  if ! grep -q "$expect" "$log"; then
    echo "Attenzione: nel log non trovo '$expect' (la policy ha letto la configurazione?)" >&2
  fi
  grep -m1 "vincolo di accuratezza: strategia" "$log" || true

  # A trova B
  printf 'Aspetto che A trovi B (porta UDP %s)...' "$B_UDP_PORT"
  waited=0
  until grep -q "Requesting status information for .*:${B_UDP_PORT}" "$log"; do
    sleep 5; waited=$((waited + 5))
    if (( waited >= DISCOVERY_TIMEOUT )); then
      printf '\nA non ha trovato B entro %s s, vedi %s\n' "$DISCOVERY_TIMEOUT" "$log" >&2
      exit 1
    fi
  done
  printf ' trovato dopo %d s\n' "$waited"
  sleep 5

  n_before=0
  if [[ -n "$SHORT_WORKFLOWS" ]]; then
    ./scripts/compare-energyless-accuracy.sh --host "$HOST" --port "$PORT_A" \
      --workflows "$SHORT_WORKFLOWS" --thresholds "$SHORT_THRESHOLDS" --repeat "$REPEAT"
    n_before=$(( $(wc -w <<< "$SHORT_WORKFLOWS") * $(wc -w <<< "$SHORT_THRESHOLDS") * REPEAT ))
  fi
  if [[ -n "$LONG_WORKFLOWS" ]]; then
    ./scripts/compare-energyless-accuracy.sh --host "$HOST" --port "$PORT_A" \
      --workflows "$LONG_WORKFLOWS" --thresholds "$LONG_THRESHOLDS" --repeat "$REPEAT"
    n_before=$(( n_before + $(wc -w <<< "$LONG_WORKFLOWS") * $(wc -w <<< "$LONG_THRESHOLDS") * REPEAT ))
  fi
  sleep 2
  offload=$(grep -c "Offloading decision" "$log" || true)
  printf 'Invocazioni %d, decisioni di offload nel log %d\n' "$n_before" "$offload"
  if (( offload < n_before )); then
    echo "Attenzione: meno offload che invocazioni: alcune richieste potrebbero essere rimaste su A" >&2
  fi
  printf '%s\t%s\t%d\t%d\n' "$c" "$(basename "$log")" "$n_before" "$offload" >> "$SESSIONS_FILE"

  kill "$A_PID" 2>/dev/null || true
  wait "$A_PID" 2>/dev/null || true
  A_PID=""
  sleep 5
done

# Catalogo di funzioni e varianti (dal nodo B, che condivide etcd).
CATALOG="$OUT_DIR/funzioni.json"
python3 -I - "$HOST" "$PORT_B" "$CATALOG" <<'PY'
import json, sys, urllib.request
host, port, out = sys.argv[1], sys.argv[2], sys.argv[3]
base = "http://%s:%s" % (host, port)
def get(path):
    with urllib.request.urlopen(base + path, timeout=10) as r:
        return json.load(r)
catalog = {}
try:
    names = get("/function") or []
except Exception as e:
    names = []
    print("Catalogo delle funzioni non disponibile:", e, file=sys.stderr)
for n in names:
    n = n.rsplit("/", 1)[-1]
    try:
        vs = get("/function/%s/variants" % n) or []
    except Exception:
        continue
    for v in vs:
        catalog[v.get("Name")] = {"base": v.get("DefaultFunction"), "utility": v.get("Utility"), "speedup": v.get("SpeedUp")}
json.dump(catalog, open(out, "w"), indent=2)
PY

write_report

printf '\nLog dei nodi e catalogo delle funzioni in %s\n' "$OUT_DIR"