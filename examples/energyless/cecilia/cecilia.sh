#!/usr/bin/env bash
# Workflow di Cecilia Calavaro (person_detection ed eurosat): prova in locale.
#
#   cecilia.sh images     costruisce le 14 immagini e le carica nel registry locale
#   cecilia.sh register   registra funzioni, varianti e workflow
#   cecilia.sh test       invoca i due workflow su un nodo, senza offloading
#   cecilia.sh measure    tempi a caldo di ogni implementazione e speedup
#
# Le immagini restano su questo PC: Serverledge legge l'architettura da un registry,
# quindi "images" avvia un registry Docker locale su localhost:5000. Il registry serve
# solo per images e register (energyless-local.sh restart lo elimina, ma le immagini
# restano in Docker): se serve di nuovo, rilanciare images.
#
# Variabili: CECILIA_DIR     sorgenti di Cecilia (default ~/tesi/workflow-cecilia)
#            IMAGE_REGISTRY  registry (default localhost:5000)
#            NODE            nodo usato da register, test e measure (default localhost:1323)
#            REPS            chiamate a caldo per funzione in measure (default 30)
#            BUILD_NET       rete di docker build (default host)
set -euo pipefail
cd "$(dirname "$0")"

REPO="$(cd ../../.. && pwd)"
SRC="${CECILIA_DIR:-$HOME/tesi/workflow-cecilia}"
IMAGE_REGISTRY="${IMAGE_REGISTRY:-localhost:5000}"
PD="$IMAGE_REGISTRY/person-detection"
EO="$IMAGE_REGISTRY/eurosat"
NODE="${NODE:-localhost:1323}"
CLI="${CLI:-$REPO/bin/serverledge-cli --host ${NODE%:*} --port ${NODE##*:}}"

# Utility e speedup dai README di Cecilia; gli speedup dipendono dalla macchina:
# si rimisurano con measure e si cambiano qui o con le variabili SP_*.
# Memoria dichiarata (MB) delle funzioni di eurosat con varianti. Nel README di
# Cecilia è 2048 e 512, ma in uso se ne misurano circa 360 e 30 (docker stats,
# 27/12): con i valori originali eurosat occupa 8448 MB, non sta nella memoria degli
# edge e i container ripartono sempre da freddo. Così ne occupa 3840. La memoria è
# uguale per base e varianti ed entra nel costo ($/GB-s).
MEM_LANDCOVER="${MEM_LANDCOVER:-768}"
MEM_TEXTURE="${MEM_TEXTURE:-256}"

SP_MOBILENET_256="${SP_MOBILENET_256:-1.186}"; UT_MOBILENET_256=0.788307
SP_MOBILENET_160="${SP_MOBILENET_160:-1.871}"; UT_MOBILENET_160=0.697458
SP_RESNET18_160="${SP_RESNET18_160:-3.335}";   UT_RESNET18_160=0.9084
SP_RESNET18_112="${SP_RESNET18_112:-5.618}";   UT_RESNET18_112=0.7373
SP_GABOR_8="${SP_GABOR_8:-1.533}";             UT_GABOR_8=0.921729
SP_GABOR_4="${SP_GABOR_4:-2.270}";             UT_GABOR_4=0.865753

build() {   # build <immagine> <contesto> [<Dockerfile>]
  local image="$1" ctx="$2" file="${3:-$2/Dockerfile}"
  echo "== $image"
  docker build -q --network "${BUILD_NET:-host}" -t "$image" -f "$file" "$ctx" >/dev/null
  docker push -q "$image" >/dev/null
}

images() {
  local d P E
  for d in person-detection eurosat-workflow; do
    [[ -d "$SRC/$d" ]] || { echo "manca $SRC/$d (estrai lì gli zip di Cecilia)" >&2; exit 1; }
  done
  if [[ "$IMAGE_REGISTRY" == localhost:* ]] && ! curl -sf "http://$IMAGE_REGISTRY/v2/" >/dev/null; then
    docker start registry-locale >/dev/null 2>&1 ||
      docker run -d --name registry-locale -p "${IMAGE_REGISTRY##*:}:5000" registry:2 >/dev/null
    for _ in $(seq 1 20); do curl -sf "http://$IMAGE_REGISTRY/v2/" >/dev/null && break; sleep 1; done
    curl -sf "http://$IMAGE_REGISTRY/v2/" >/dev/null || { echo "il registry $IMAGE_REGISTRY non risponde" >&2; exit 1; }
    echo "registry locale avviato su $IMAGE_REGISTRY"
  fi
  P="$SRC/person-detection"
  build "$PD:resize" "$P/resize"
  build "$PD:crop" "$P/crop"
  build "$PD:mobilenet-300" "$P/mobilenet-ssd"
  build "$PD:mobilenet-256" "$P/variants/mobilenet-ssd-256"
  build "$PD:mobilenet-160" "$P/variants/mobilenet-ssd-160"

  E="$SRC/eurosat-workflow"
  build "$EO:image-loading" "$E/image-loading"
  build "$EO:confidence" "$E/confidence-processing"
  build "$EO:result" "$E/result-formatting"
  build "$EO:texture-16" "$E/texture-analysis"
  build "$EO:texture-8" "$E/variants/texture-analysis-8"
  build "$EO:texture-4" "$E/variants/texture-analysis-4"
  # i classificatori hanno come contesto la cartella principale del workflow
  build "$EO:landcover-resnet50-224" "$E" "$E/landcover-classification/Dockerfile"
  build "$EO:landcover-resnet18-160" "$E" "$E/variants/landcover-classification-resnet18-160/Dockerfile"
  build "$EO:landcover-resnet18-112" "$E" "$E/variants/landcover-classification-resnet18-112/Dockerfile"

  docker images --format '{{.Repository}}:{{.Tag}}  {{.Size}}' | grep -E "^($PD|$EO):"
}

create() {   # create <funzione> <memoria MB> <immagine> <altre opzioni...>
  local fn="$1" mem="$2" image="$3"; shift 3
  $CLI create -u -f "$fn" --memory "$mem" --cpu 1.0 --runtime custom --custom_image "$image" "$@"
}

create_workflow() {   # solo se non esiste già (409): rifarlo con i nodi attivi dà errori 500
  local out
  if out=$($CLI create-workflow -f "$1" -s "$2" 2>&1); then echo "$out"
  elif grep -q 409 <<<"$out"; then echo "workflow $1 già registrato"
  else echo "$out" >&2; return 1; fi
}

register() {
  local det=(--input "img:Text" --output "Img:Text" --output "Detections:ArrayText" --output "Count:Int")
  create pd-resize 512 "$PD:resize" --input "img:Text" --output "img:Text"
  create pd-mobilenet 900 "$PD:mobilenet-300" "${det[@]}"
  create pd-mobilenet 900 "$PD:mobilenet-256" --variant pd-mobilenet-256 "${det[@]}" \
      --speedup "$SP_MOBILENET_256" --utility "$UT_MOBILENET_256"
  create pd-mobilenet 900 "$PD:mobilenet-160" --variant pd-mobilenet-160 "${det[@]}" \
      --speedup "$SP_MOBILENET_160" --utility "$UT_MOBILENET_160"
  create pd-crop 512 "$PD:crop" --input "Img:Text" --input "Detections:ArrayText" --input "Count:Int" \
      --output "Objects:ArrayText"
  create_workflow person_detection workflow-person-detection.json

  local land=(--input "img:Text" --output "img:Text" --output "Scores:ArrayText")
  local tex=(--input "img:Text" --input "Scores:ArrayText" --output "Scores:ArrayText" --output "Texture:ArrayText")
  create eoImageLoading 256 "$EO:image-loading" --input "img:Text" --output "img:Text"
  create eoLandCover "$MEM_LANDCOVER" "$EO:landcover-resnet50-224" "${land[@]}"
  create eoLandCover "$MEM_LANDCOVER" "$EO:landcover-resnet18-160" --variant eoLandCover_resnet18_160 "${land[@]}" \
      --speedup "$SP_RESNET18_160" --utility "$UT_RESNET18_160"
  create eoLandCover "$MEM_LANDCOVER" "$EO:landcover-resnet18-112" --variant eoLandCover_resnet18_112 "${land[@]}" \
      --speedup "$SP_RESNET18_112" --utility "$UT_RESNET18_112"
  create eoTexture "$MEM_TEXTURE" "$EO:texture-16" "${tex[@]}"
  create eoTexture "$MEM_TEXTURE" "$EO:texture-8" --variant eoTexture_8 "${tex[@]}" --speedup "$SP_GABOR_8" --utility "$UT_GABOR_8"
  create eoTexture "$MEM_TEXTURE" "$EO:texture-4" --variant eoTexture_4 "${tex[@]}" --speedup "$SP_GABOR_4" --utility "$UT_GABOR_4"
  create eoConfidence 256 "$EO:confidence" --input "Scores:ArrayText" --input "Texture:ArrayText" \
      --output "Class:Text" --output "Confidence:Text" --output "Texture:ArrayText"
  create eoResult 256 "$EO:result" --input "Class:Text" --input "Confidence:Text" --input "Texture:ArrayText" \
      --output "Label:Text" --output "Confidence:Text" --output "Decision:Text" --output "Texture:ArrayText"
  create_workflow eurosat workflow-eurosat.json
}

measure() {   # usa Duration della risposta: solo l'esecuzione, senza rete né avvio del container
  NODE="$NODE" REPS="${REPS:-30}" python3 - <<'PY'
import json, os, statistics as st, sys, urllib.error, urllib.request
node, reps = os.environ["NODE"], int(os.environ["REPS"])
groups = [
    ("direct-person.json", ["pd-mobilenet", "pd-mobilenet-256", "pd-mobilenet-160"]),
    ("direct-eurosat.json", ["eoLandCover", "eoLandCover_resnet18_160", "eoLandCover_resnet18_112"]),
    ("direct-eurosat.json", ["eoTexture", "eoTexture_8", "eoTexture_4"]),
]
def call(fn, params):
    body = json.dumps({"Params": params, "CanDoOffloading": False, "Async": False}).encode()
    req = urllib.request.Request(f"http://{node}/invoke/{fn}", data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f"{fn}: HTTP {e.code} {e.read().decode(errors='replace')[:200]}")
    except urllib.error.URLError as e:
        sys.exit(f"{fn}: {node} non raggiungibile ({e.reason})")
print(f"{'funzione':28s} {'media ms':>9s} {'dev.std':>8s} {'speedup':>8s}")
for path, fns in groups:
    with open(path) as fh:
        params = json.load(fh)
    base = None
    for fn in fns:
        for _ in range(3):              # avvio del container e prime chiamate: scartate
            call(fn, params)
        t = [call(fn, params)["Duration"] * 1000 for _ in range(reps)]
        m = st.mean(t)
        base = base or m
        print(f"{fn:28s} {m:9.2f} {st.pstdev(t):8.2f} {base / m:8.3f}", flush=True)
PY
}

run_test() {
  NODE="$NODE" python3 - <<'PY'
import json, os, sys, time, urllib.error, urllib.request
node, bad = os.environ["NODE"], 0
expected = {"person_detection": ["Objects"], "eurosat": ["Label", "Confidence", "Decision", "Texture"]}
for wf, path in (("person_detection", "input-person.json"), ("eurosat", "input-eurosat.json")):
    with open(path) as fh:
        body = json.dumps({"Params": json.load(fh), "CanDoOffloading": False, "Async": False}).encode()
    req = urllib.request.Request(f"http://{node}/workflow/invoke/{wf}", data=body, headers={"Content-Type": "application/json"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            resp = json.load(r)
    except urllib.error.HTTPError as e:
        print(f"[!!] {wf}: HTTP {e.code} {e.read().decode(errors='replace')[:300]}")
        bad = 1
        continue
    except urllib.error.URLError as e:
        sys.exit(f"[!!] {node} non raggiungibile ({e.reason})")
    res = resp.get("Result") or {}
    missing = [k for k in expected[wf] if k not in res]
    ok = bool(resp.get("Success")) and not missing
    bad = bad or int(not ok)
    print(f"[{'ok' if ok else '!!'}] {wf}: {time.time() - t0:.2f} s" + (f", mancano {missing}" if missing else ""))
    for k, v in res.items():
        if k == "Objects":      # ritagli in base64: solo quanti sono
            v = f"{len(v)} ritagli"
        print(f"       {k}: {str(v)[:150]}")
    for task, rep in (resp.get("Reports") or {}).items():
        print(f"       {task[:45]:45s} {rep['Duration'] * 1000:8.1f} ms  {'caldo' if rep['IsWarmStart'] else 'freddo'}")
sys.exit(bad)
PY
}

case "${1:-}" in
  images)   images ;;
  register) register ;;
  test)     run_test ;;
  measure)  measure ;;
  *) sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
esac