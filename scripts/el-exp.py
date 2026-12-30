#!/usr/bin/env python3
"""
el-exp.py - esperimenti di EnergyLessPolicy, uguali per tutti i workflow.

Sottocomandi:
  warmup   riscalda un workflow su ogni nodo: lo invoca direttamente sul nodo
           senza offloading (tutti i task girano lì, con i loro input veri) e
           invoca le funzioni indicate in direct_functions (di solito le
           varianti), così ogni (nodo, funzione) ha tempi misurati.
  config   cambia chiavi del file della policy (strategia, pesi, ...) e, con
           --restart, riavvia i nodi e aspetta che l'origine risponda.
  run      invoca un workflow per ogni soglia di accuratezza, N volte, e scrive
           una riga di CSV per richiesta, presa dal consuntivo e dal piano nel
           log del nodo di origine.
  sweep    esegue un piano di esperimenti (file JSON): per ogni voce applica le
           chiavi, riavvia, riscalda, esegue run; alla fine ripristina il file
           della policy.
  summary  medie e intervalli di confidenza al 95% per (etichetta, workflow,
           soglia), da uno o più CSV di run/sweep.

I workflow si descrivono in examples/energyless/experiments/workflows.json
(parametri di invocazione e funzioni da riscaldare): per aggiungere un
workflow basta una voce lì.

Default pensati per il setup locale (scripts/energyless-local.sh); su GCP si
cambiano con le opzioni o con le variabili d'ambiente EL_* (vedi --help).
Solo libreria standard di Python, più PyYAML se disponibile (non necessario).
"""
import argparse
import csv
import glob
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
DEF_WORKFLOWS = os.environ.get("EL_WORKFLOWS", os.path.join(REPO, "examples/energyless/experiments/workflows.json"))
DEF_POLICY = os.environ.get("EL_POLICY_CONF", os.path.join(REPO, "examples/energyless/energyless-config.yaml"))
DEF_ORIGIN = os.environ.get("EL_ORIGIN", "localhost:1323")
DEF_NODES = os.environ.get("EL_NODES", "localhost:1323,localhost:1324,localhost:1328,localhost:1329")
DEF_LOG = os.environ.get("EL_ORIGIN_LOG", "/tmp/nodeA.log")
DEF_RESTART = os.environ.get("EL_RESTART_CMD", "scripts/energyless-local.sh restart")
DEF_NODE_LOGS = os.environ.get("EL_NODE_LOGS", "/tmp/node*.log")

CSV_FIELDS = [
    "time", "label", "workflow", "threshold", "rep", "http", "client_s", "request",
    "strategy", "beta", "gamma", "w_time", "w_energy", "w_carbon", "w_cost",
    "soglia", "accuratezza", "tempo_task_stimato", "tempo_task_reale", "risposta",
    "energia_stimata", "energia_reale", "energia_trasferimento", "co2_stimata", "co2_reale", "co2_trasferimento",
    "costo_stimato", "costo_reale", "varianti", "nodi", "error",
]
METRICS = ["risposta", "energia_reale", "energia_trasferimento", "co2_reale", "costo_reale", "accuratezza", "client_s"]


# --------------------------------------------------------------------------- utilità

def log(msg):
    print(msg, file=sys.stderr, flush=True)


def load_workflows(path):
    with open(path) as fh:
        wfs = json.load(fh)
    for name, spec in wfs.items():
        if name.startswith("_"):
            continue
        spec.setdefault("direct_functions", [])
    return {k: v for k, v in wfs.items() if not k.startswith("_")}


def _params(spec, key):
    """Parametri in spec[key], oppure nel file spec[key + '_file'] (letto solo
    quando serve); None se non c'è nessuno dei due."""
    if key not in spec and key + "_file" in spec:
        path = os.path.expanduser(spec[key + "_file"])
        if not os.path.exists(path):
            sys.exit(f"file dei parametri non trovato: {path}")
        with open(path) as pf:
            spec[key] = json.load(pf)
    return spec.get(key)


def params_of(spec):
    """Parametri di invocazione del workflow."""
    return _params(spec, "params") or {}


def direct_params_of(spec):
    """Parametri delle direct_functions: direct_params (o direct_params_file)
    se il task con varianti non è il primo e riceve l'output dei precedenti;
    altrimenti gli stessi del workflow."""
    direct = _params(spec, "direct_params")
    return params_of(spec) if direct is None else direct


def post(hostport, path, body, timeout):
    """POST JSON; restituisce (codice HTTP, testo della risposta, secondi)."""
    data = json.dumps(body).encode()
    req = urllib.request.Request(f"http://{hostport}{path}", data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode(errors="replace")
            return resp.status, text, time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace"), time.perf_counter() - t0
    except Exception as e:  # timeout, connessione rifiutata
        return 0, str(e), time.perf_counter() - t0


def invoke_workflow(hostport, wf, params, threshold=None, offloading=True, timeout=600):
    body = {"Params": params, "CanDoOffloading": offloading, "Async": False}
    if threshold is not None:
        body["QoS"] = {"MinAccuracy": float(threshold)}
    return post(hostport, f"/workflow/invoke/{wf}", body, timeout)


def invoke_function(hostport, fn, params, timeout=600):
    return post(hostport, f"/invoke/{fn}", {"Params": params, "CanDoOffloading": False, "Async": False}, timeout)


def wait_ready(hostport, timeout=120):
    t_end = time.time() + timeout
    while time.time() < t_end:
        try:
            with urllib.request.urlopen(f"http://{hostport}/status", timeout=3) as r:
                if r.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(2)
    return False


# --------------------------------------------------------------------------- file della policy

def read_policy_keys(path, keys):
    vals = {}
    with open(path) as fh:
        for line in fh:
            m = re.match(r"^([A-Za-z0-9_.]+):\s*([^#\n]*)", line)
            if m and m.group(1) in keys:
                vals[m.group(1)] = m.group(2).strip().strip('"')
    return vals


def set_policy_keys(path, settings):
    """Sostituisce 'chiave: valore' riga per riga (i commenti restano); le
    chiavi assenti vengono aggiunte in fondo."""
    with open(path) as fh:
        lines = fh.read().splitlines()
    done = set()
    for i, line in enumerate(lines):
        m = re.match(r"^([A-Za-z0-9_.]+):", line)
        if m and m.group(1) in settings:
            lines[i] = f"{m.group(1)}: {settings[m.group(1)]}"
            done.add(m.group(1))
    for k, v in settings.items():
        if k not in done:
            lines.append(f"{k}: {v}")
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def parse_settings(items):
    out = {}
    for it in items or []:
        if "=" not in it:
            sys.exit(f"--set vuole chiave=valore, non '{it}'")
        k, v = it.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def restart_nodes(cmd, origin):
    log(f"== riavvio dei nodi: {cmd}")
    subprocess.run(os.path.expanduser(cmd), shell=True, cwd=REPO, check=True,
                   stdout=subprocess.DEVNULL if not os.environ.get("EL_VERBOSE") else None)
    if not wait_ready(origin):
        sys.exit(f"il nodo di origine {origin} non risponde dopo il riavvio")
    time.sleep(int(os.environ.get("EL_AFTER_RESTART_S", "20")))  # scoperta dei vicini


# --------------------------------------------------------------------------- log del nodo di origine

RE_SUMMARY = re.compile(r"EnergyLess: consuntivo richiesta (\S+) \| (.*)$")
RE_PLAN = re.compile(r"EnergyLess: piano per la richiesta (\S+) \(.*?\): (.*)$")
RE_PLACED = re.compile(r"(\S+?)->(\S+?)/(\S+)")


def parse_summary(rest):
    vals = {}
    for part in rest.split(" | "):
        for tok in part.split(" "):
            if "=" in tok:
                k, v = tok.split("=", 1)
                vals[k] = v
    return vals


SSH_OPTS = os.environ.get("EL_SSH_OPTS", "-o StrictHostKeyChecking=no -o LogLevel=ERROR")


def _remote(path):
    """'ssh:utente@host:/percorso' -> (utente@host, /percorso); altrimenti None."""
    if path.startswith("ssh:"):
        host, _, rpath = path[4:].partition(":")
        return host, rpath
    return None


def _ssh(host, cmd):
    r = subprocess.run(f"ssh {SSH_OPTS} {host} {cmd}", shell=True, capture_output=True, text=True, errors="replace")
    return r.stdout if r.returncode == 0 else ""


def read_new_lines(path, offset):
    """Testo del log dopo offset. Il log può essere locale o su un'altra VM
    (EL_ORIGIN_LOG=ssh:utente@host:/percorso, come sul client GCP)."""
    rem = _remote(path)
    if rem:
        data = _ssh(rem[0], f"tail -c +{offset + 1} {rem[1]}")
        return data, offset + len(data.encode())
    try:
        with open(path, errors="replace") as fh:
            fh.seek(offset)
            data = fh.read()
            return data, fh.tell()
    except FileNotFoundError:
        return "", offset


def log_size(path):
    rem = _remote(path)
    if rem:
        out = _ssh(rem[0], f"stat -c %s {rem[1]}").strip()
        return int(out) if out.isdigit() else 0
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def collect(path, offset, workflow, wait_s=5.0):
    """Cerca nel log, dopo offset, il consuntivo della richiesta di questo
    workflow e il suo ultimo piano (nodo e funzione di ogni task)."""
    t_end = time.time() + wait_s
    summary, plan = None, {}
    while time.time() < t_end:
        text, _ = read_new_lines(path, offset)
        for line in text.splitlines():
            m = RE_SUMMARY.search(line)
            if m and f"workflow={workflow} " in m.group(2) + " ":
                summary = (m.group(1), parse_summary(m.group(2)))
            m = RE_PLAN.search(line)
            if m and m.group(1).startswith(workflow):
                plan = {t: n for t, n, _ in RE_PLACED.findall(m.group(2))}
        if summary:
            return summary, plan
        time.sleep(0.3)
    return None, plan


# --------------------------------------------------------------------------- sottocomandi

def cmd_warmup(args, wfs=None):
    """Per ogni nodo: il workflow senza offloading, poi le funzioni dirette a
    gruppi di 'branches' chiamate in parallelo (come girano nei rami del
    workflow), così base e varianti vengono misurate nelle stesse condizioni."""
    wfs = wfs or load_workflows(args.workflows)
    for wf in args.workflow:
        spec = wfs[wf]
        params = params_of(spec)
        direct_params = direct_params_of(spec)
        group = max(1, int(spec.get("branches", 1)))
        fns = spec["direct_functions"]
        for node in args.nodes.split(","):
            log(f"== riscaldamento di {wf} su {node}")
            for r in range(args.rounds):
                code, text, dt = invoke_workflow(node, wf, params, offloading=False)
                log(f"   giro {r + 1} workflow             HTTP {code} {dt:6.2f} s" + ("" if code == 200 else f"  {text[:150]}"))
                for i in range(0, len(fns), group):
                    batch = fns[i:i + group]
                    with ThreadPoolExecutor(max_workers=len(batch)) as ex:
                        results = list(ex.map(lambda fn: (fn, *invoke_function(node, fn, direct_params)), batch))
                    for fn, code, text, dt in results:
                        log(f"   giro {r + 1} {fn:22s} HTTP {code} {dt:6.2f} s" + ("" if code == 200 else f"  {text[:150]}"))
    if args.wait_metrics:
        log(f"== attendo {args.wait_metrics} s che le misure arrivino a Prometheus")
        time.sleep(args.wait_metrics)


def save_node_logs(pattern, dest_dir, tag):
    """Copia i log dei nodi (prima di un riavvio, che li riscrive). pattern è
    un glob di file locali, oppure 'cmd:<comando>': il comando riceve cartella
    ed etichetta e copia i log da sé (sul client GCP: collect-logs.sh)."""
    if pattern.startswith("cmd:"):
        os.makedirs(dest_dir, exist_ok=True)
        subprocess.run(f"{os.path.expanduser(pattern[4:])} {dest_dir} {tag}", shell=True)
        log(f"== log dei nodi copiati in {dest_dir} ({tag}-*)")
        return
    files = glob.glob(pattern)
    if not files:
        return
    os.makedirs(dest_dir, exist_ok=True)
    for f in files:
        shutil.copy(f, os.path.join(dest_dir, f"{tag}-{os.path.basename(f)}"))
    log(f"== log dei nodi copiati in {dest_dir} ({tag}-*)")


def nodes_down(nodes):
    down = []
    for n in nodes.split(","):
        try:
            with urllib.request.urlopen(f"http://{n}/status", timeout=3):
                pass
        except Exception:
            down.append(n)
    return down


def cmd_config(args):
    settings = parse_settings(args.set)
    if settings:
        set_policy_keys(args.policy, settings)
        log(f"== {args.policy}: " + ", ".join(f"{k}={v}" for k, v in settings.items()))
    if args.restart:
        restart_nodes(args.restart_cmd, args.origin)


def run_one(args, wfs, workflow, thresholds, repeat, label, writer):
    spec = wfs[workflow]
    pol = read_policy_keys(args.policy, ["accuracy.strategy", "accuracy.correction.beta", "accuracy.budget.gamma",
                                         "accuracy.correction.gamma", "weight.time", "weight.energy",
                                         "weight.carbon", "weight.cost"])
    strategy = pol.get("accuracy.strategy", "greedy")
    gamma = pol.get("accuracy.budget.gamma" if strategy == "budget" else "accuracy.correction.gamma", "")
    for thr in thresholds:
        for rep in range(1, repeat + 1):
            offset = log_size(args.log)
            code, text, dt = invoke_workflow(args.origin, workflow, params_of(spec), threshold=thr,
                                             timeout=args.timeout)
            found, plan = collect(args.log, offset, workflow) if code == 200 else (None, {})
            row = {"time": datetime.now().isoformat(timespec="seconds"), "label": label, "workflow": workflow,
                   "threshold": thr, "rep": rep, "http": code, "client_s": f"{dt:.3f}",
                   "strategy": strategy, "beta": pol.get("accuracy.correction.beta", ""), "gamma": gamma,
                   "w_time": pol.get("weight.time", ""), "w_energy": pol.get("weight.energy", ""),
                   "w_carbon": pol.get("weight.carbon", ""), "w_cost": pol.get("weight.cost", "")}
            if found:
                req, vals = found
                row["request"] = req
                for k in CSV_FIELDS:
                    if k in vals and k not in ("strategy", "beta", "gamma"):
                        row[k] = vals[k]
            elif code == 200:
                row["error"] = "consuntivo non trovato nel log"
            else:
                down = nodes_down(args.nodes)
                row["error"] = text.strip().replace("\n", " ")[:200] + (f" [nodi giù: {' '.join(down)}]" if down else "")
            row["nodi"] = " ".join(f"{t}->{n}" for t, n in sorted(plan.items()))
            writer.writerow(row)
            log(f"   {label} {workflow} soglia={thr} #{rep}: HTTP {code} "
                f"acc={row.get('accuratezza', '-')} risp={row.get('risposta', '-')} E={row.get('energia_reale', '-')}"
                f" (trasf {row.get('energia_trasferimento', '-')})"
                + (f"  [{row['error']}]" if row.get("error") else ""))
            time.sleep(args.pause)


def open_csv(path):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    new = not os.path.exists(path) or os.path.getsize(path) == 0
    if not new:
        with open(path, newline="") as old:
            if next(csv.reader(old), []) != CSV_FIELDS:
                sys.exit(f"{path} ha colonne diverse (versione precedente di el-exp.py): usa un altro file con --out")
    fh = open(path, "a", newline="")
    w = csv.DictWriter(fh, fieldnames=CSV_FIELDS, extrasaction="ignore")
    if new:
        w.writeheader()
    return fh, w


def cmd_run(args):
    wfs = load_workflows(args.workflows)
    thresholds = [float(x) for x in args.thresholds.split(",")]
    fh, w = open_csv(args.out)
    try:
        for wf in args.workflow:
            if wf not in wfs:
                sys.exit(f"workflow {wf} non descritto in {args.workflows}")
            run_one(args, wfs, wf, thresholds, args.repeat, args.label, w)
            fh.flush()
    finally:
        fh.close()
    log(f"== risultati in {args.out}")


def cmd_sweep(args):
    with open(args.plan) as fh:
        plan = json.load(fh)
    wfs = load_workflows(args.workflows)
    defaults = plan.get("defaults", {})
    out = args.out or os.path.join(REPO, "results", f"sweep-{datetime.now():%Y%m%d-%H%M%S}.csv")
    logs_dir = os.path.splitext(out)[0] + "-logs"
    prev_label = None
    backup = args.policy + ".bak-sweep"
    if os.path.exists(backup):
        sys.exit(f"esiste già {backup}: uno sweep precedente si è interrotto prima di ripristinare il file "
                 f"della policy. Controlla quale dei due è l'originale, rimettilo al suo posto e cancella la copia "
                 f"(per esempio: mv {backup} {args.policy}).")
    shutil.copy(args.policy, backup)
    fh, w = open_csv(out)
    try:
        for i, entry in enumerate(plan["runs"], 1):
            e = {**defaults, **entry}
            label = e.get("label", f"run{i}")
            log(f"\n######## {i}/{len(plan['runs'])}: {label}")
            shutil.copy(backup, args.policy)                      # si parte sempre dall'originale
            settings = {**defaults.get("set", {}), **entry.get("set", {})}
            if settings:
                set_policy_keys(args.policy, {k: str(v) for k, v in settings.items()})
                log("== " + ", ".join(f"{k}={v}" for k, v in settings.items()))
            if e.get("restart", True):
                if i > 1:
                    save_node_logs(args.node_logs, logs_dir, f"{i - 1:02d}-{prev_label}")
                restart_nodes(args.restart_cmd, args.origin)
            prev_label = label
            if e.get("warmup_rounds", 2):
                wargs = argparse.Namespace(workflow=e["workflows"], nodes=args.nodes, node_logs=args.node_logs,
                                           rounds=e.get("warmup_rounds", 2),
                                           wait_metrics=e.get("wait_metrics_s", 30), workflows=args.workflows)
                cmd_warmup(wargs, wfs)
            for wf in e["workflows"]:
                run_one(args, wfs, wf, [float(t) for t in e["thresholds"]], int(e.get("repeat", 5)), label, w)
                fh.flush()
    finally:
        fh.close()
        if prev_label:
            save_node_logs(args.node_logs, logs_dir, f"{len(plan['runs']):02d}-{prev_label}")
        shutil.copy(backup, args.policy)
        os.remove(backup)
        log(f"\n== file della policy ripristinato; risultati in {out}")
    if not args.no_summary:
        summarize([out], args.skip_first, None)


def ci95(xs):
    if len(xs) < 2:
        return 0.0
    t = {2: 12.71, 3: 4.30, 4: 3.18, 5: 2.78, 6: 2.57, 7: 2.45, 8: 2.36, 9: 2.31, 10: 2.26}.get(len(xs), 1.96)
    return t * statistics.stdev(xs) / math.sqrt(len(xs))


def summarize(paths, skip_first, out):
    rows = []
    for p in paths:
        with open(p, newline="") as fh:
            rows += list(csv.DictReader(fh))
    groups = {}
    for r in rows:
        key = (r["label"], r["workflow"], float(r["threshold"]))
        groups.setdefault(key, []).append(r)
    table = []
    for (label, wf, thr), rs in sorted(groups.items(), key=lambda kv: (kv[0][1], kv[0][0], -kv[0][2])):
        rs = [r for r in rs if int(r["rep"]) > skip_first]
        ok = [r for r in rs if r["http"] == "200" and r.get("risposta")]
        rec = {"label": label, "workflow": wf, "threshold": thr, "n": len(ok), "falliti": len(rs) - len(ok),
               "sotto_soglia": sum(1 for r in ok if float(r["accuratezza"]) + 1e-9 < thr)}
        for m in METRICS:
            xs = [float(r[m]) for r in ok if r.get(m) not in (None, "")]
            rec[m] = statistics.mean(xs) if xs else float("nan")
            rec[m + "_ci95"] = ci95(xs) if xs else float("nan")
        varianti = {}
        for r in ok:
            for item in (r.get("varianti") or "").split(","):
                if ":" in item:
                    varianti[item.split(":", 1)[1]] = varianti.get(item.split(":", 1)[1], 0) + 1
        rec["varianti_usate"] = " ".join(f"{k}x{v}" for k, v in sorted(varianti.items()))
        table.append(rec)
    print(f"\n| workflow | etichetta | soglia | n | risposta (s) | energia (J) | di cui trasferimenti (J) | CO2 (g) | costo ($) | accuratezza | sotto soglia | falliti |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for t in table:
        print(f"| {t['workflow']} | {t['label']} | {t['threshold']:.2f} | {t['n']} "
              f"| {t['risposta']:.3f} ± {t['risposta_ci95']:.3f} | {t['energia_reale']:.2f} ± {t['energia_reale_ci95']:.2f} "
              f"| {t['energia_trasferimento']:.2f} "
              f"| {t['co2_reale']:.6f} | {t['costo_reale']:.2e} | {t['accuratezza']:.3f} | {t['sotto_soglia']} | {t['falliti']} |")
    if out:
        with open(out, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(table[0].keys()) if table else ["label"])
            w.writeheader()
            w.writerows(table)
        log(f"== riepilogo in {out}")


def cmd_summary(args):
    summarize(args.csv, args.skip_first, args.out)


# --------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workflows", default=DEF_WORKFLOWS, help="descrizione dei workflow (JSON)")
    ap.add_argument("--policy", default=DEF_POLICY, help="file della policy EnergyLess")
    ap.add_argument("--origin", default=DEF_ORIGIN, help="nodo che riceve le richieste (host:porta)")
    ap.add_argument("--log", default=DEF_LOG, help="log del nodo di origine")
    ap.add_argument("--nodes", default=DEF_NODES, help="nodi da riscaldare (host:porta,...)")
    ap.add_argument("--restart-cmd", default=DEF_RESTART, help="comando che riavvia i nodi")
    ap.add_argument("--node-logs", default=DEF_NODE_LOGS, help="log dei nodi da salvare prima di ogni riavvio (glob)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("warmup", help="riscalda workflow e varianti su ogni nodo")
    p.add_argument("-w", "--workflow", action="append", required=True)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--wait-metrics", type=int, default=40, help="attesa finale per le metriche (s)")
    p.set_defaults(func=cmd_warmup)

    p = sub.add_parser("config", help="cambia chiavi della policy ed eventualmente riavvia")
    p.add_argument("--set", action="append", help="chiave=valore (ripetibile)")
    p.add_argument("--restart", action="store_true")
    p.set_defaults(func=cmd_config)

    p = sub.add_parser("run", help="invoca i workflow per ogni soglia e salva il CSV")
    p.add_argument("-w", "--workflow", action="append", required=True)
    p.add_argument("--thresholds", default="1.0", help="soglie separate da virgola")
    p.add_argument("--repeat", type=int, default=5)
    p.add_argument("--label", default="prova")
    p.add_argument("--out", default=os.path.join(REPO, "results", "esperimenti.csv"))
    p.add_argument("--pause", type=float, default=1.0, help="pausa tra le richieste (s)")
    p.add_argument("--timeout", type=float, default=600)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("sweep", help="esegue un piano di esperimenti (JSON)")
    p.add_argument("plan")
    p.add_argument("--out")
    p.add_argument("--pause", type=float, default=1.0)
    p.add_argument("--timeout", type=float, default=600)
    p.add_argument("--skip-first", type=int, default=1)
    p.add_argument("--no-summary", action="store_true")
    p.set_defaults(func=cmd_sweep)

    p = sub.add_parser("summary", help="medie e IC 95%% dai CSV")
    p.add_argument("csv", nargs="+")
    p.add_argument("--skip-first", type=int, default=1, help="ripetizioni iniziali da scartare per soglia")
    p.add_argument("--out", help="salva il riepilogo anche in CSV")
    p.set_defaults(func=cmd_summary)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()