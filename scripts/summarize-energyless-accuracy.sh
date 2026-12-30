#!/usr/bin/env bash
# Riepilogo del confronto tra strategie del vincolo di accuratezza (punto 30).
# Legge le righe "consuntivo richiesta" dai log del nodo A (uno o più file,
# per esempio uno per strategia) e stampa, per ogni (workflow, soglia,
# strategia), le medie di accuratezza finale, tempo di esecuzione dei task,
# tempo di risposta, energia, CO2 e costo reali, con la differenza
# percentuale rispetto al greedy, e le varianti scelte.
#
# Uso: ./scripts/summarize-energyless-accuracy.sh [--skip-first N] [--csv FILE] LOG [LOG ...]
#   --skip-first N  scarta le prime N richieste di ogni gruppo (cold start)
#   --csv FILE      scrive anche i valori di ogni richiesta in un CSV
set -euo pipefail
SKIP=0
CSV=""
FILES=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-first) SKIP="$2"; shift 2 ;;
    --csv) CSV="$2"; shift 2 ;;
    -h|--help) sed -n 2,12p "$0"; exit 0 ;;
    *) FILES+=("$1"); shift ;;
  esac
done
[[ ${#FILES[@]} -gt 0 ]] || { echo "Indicare almeno un file di log del nodo A" >&2; exit 2; }

python3 -I - "$SKIP" "$CSV" "${FILES[@]}" <<'PY'
import sys, re, statistics, csv
from collections import OrderedDict, Counter

skip, csv_path, files = int(sys.argv[1]), sys.argv[2], sys.argv[3:]
rows = []
for path in files:
    with open(path, errors="replace") as fh:
        for line in fh:
            if "consuntivo richiesta" not in line:
                continue
            fields = dict(re.findall(r"(\w+)=([^\s|]+)", line))
            if "accuratezza" not in fields:
                continue
            rows.append(fields)
if not rows:
    sys.exit("Nessuna riga 'consuntivo richiesta' nei file indicati (binario aggiornato? richieste completate?)")

def strat(f):
    if f["strategia"] == "greedy":
        return "greedy"
    if f["strategia"] == "budget":
        return "budget g=%s" % f["gamma"].rstrip("0").rstrip(".")
    return "corrected b=%s g=%s" % (f["beta"].rstrip("0").rstrip("."), f["gamma"].rstrip("0").rstrip("."))

groups = OrderedDict()
for f in rows:
    groups.setdefault((f["workflow"], f["soglia"], strat(f)), []).append(f)

metrics = [("accuratezza", "accur."), ("tempo_task_reale", "tempo task s"), ("risposta", "risposta s"),
           ("energia_reale", "energia J"), ("co2_reale", "CO2 g"), ("costo_reale", "costo")]

def mean(rs, key):
    return statistics.mean(float(r[key]) for r in rs)

summary = {}
for key, rs in groups.items():
    rs = rs[skip:] if len(rs) > skip else rs
    summary[key] = (len(rs), {m: mean(rs, m) for m, _ in metrics}, Counter(r["varianti"] for r in rs))

def short_variants(v):
    out = []
    for item in v.split(","):
        tid, fn = item.split(":", 1)
        out.append(fn.split("_", 1)[-1] if "_" in fn else fn)
    return "/".join(out)

last = None
for (wf, thr, st), (n, m, var) in sorted(summary.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2] != "greedy", kv[0][2])):
    if (wf, thr) != last:
        print("\n=== %s, soglia %s ===" % (wf, thr))
        print("%-22s %3s  %-22s %7s %14s %14s %14s %16s %15s" % ("strategia", "n", "varianti", "accur.", "tempo task s", "risposta s", "energia J", "CO2 g", "costo"))
        last = (wf, thr)
    base = summary.get((wf, thr, "greedy"))
    def cell(metric, fmt):
        v = m[metric]
        s = fmt % v
        if base and st != "greedy" and base[1][metric] > 0:
            s += " (%+.0f%%)" % (100 * (v - base[1][metric]) / base[1][metric])
        return s
    print("%-22s %3d  %-22s %7s %14s %14s %14s %16s %15s" % (
        st, n, short_variants(var.most_common(1)[0][0]),
        "%.3f" % m["accuratezza"], cell("tempo_task_reale", "%.2f"), cell("risposta", "%.2f"),
        cell("energia_reale", "%.1f"), cell("co2_reale", "%.5f"), cell("costo_reale", "%.4f")))

print("\nValori medi reali; tra parentesi la differenza rispetto al greedy con la stessa soglia.")
if skip:
    print("Scartate le prime %d richieste di ogni gruppo." % skip)

if csv_path:
    cols = ["workflow", "soglia", "strategia", "beta", "gamma", "accuratezza", "tempo_task_stimato", "tempo_task_reale",
            "risposta", "energia_stimata", "energia_reale", "co2_stimata", "co2_reale", "costo_stimato", "costo_reale", "varianti"]
    with open(csv_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(cols)
        for f in rows:
            w.writerow([f.get(c, "") for c in cols])
    print("CSV scritto in %s (%d richieste)." % (csv_path, len(rows)))
PY