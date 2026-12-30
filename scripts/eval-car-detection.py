#!/usr/bin/env python3
"""
Accuratezza del rilevamento auto: YOLOv8m (yoloFunc) contro MobileNet-SSD
(mobilenetFunc) sulle stesse immagini di COCO val2017 con auto.

Serve a ricavare l'utility della variante mobilenetFunc rispetto a yoloFunc.

Cosa fa:
  1. scarica (una volta) le annotazioni di COCO val2017 e sceglie N immagini
     che contengono almeno un'auto (categoria COCO 3, "car");
  2. scarica quelle immagini da images.cocodataset.org;
  3. le ridimensiona come la funzione resize del workflow (lato massimo 500 px,
     JPEG qualita' 95) e riscala allo stesso modo i riquadri veri;
  4. le manda ai container delle due funzioni, avviati a parte con docker run;
  5. confronta i riquadri trovati con quelli veri (sovrapposizione IoU >= 0,5)
     e calcola precisione, recall e F1 per ciascun modello;
  6. stampa i risultati, l'utility proposta e lo speedup, e salva un CSV.

Le funzioni non restituiscono il punteggio di confidenza dei riquadri, quindi
non si puo' calcolare il mAP: si usano precisione, recall e F1 alla soglia di
confidenza fissa delle funzioni (0,5).

Uso (dalla cartella del repo, con i due container avviati):
  docker run -d --rm -p 8099:8080 --name yolo-eval valejin/yolo-car:m
  docker run -d --rm -p 8098:8080 --name mobilenet-eval mpallagrosi/mobilenet:latest
  python3 scripts/eval-car-detection.py --n 100
  docker rm -f yolo-eval mobilenet-eval

Richiede Pillow (pip install pillow).
"""
import argparse
import base64
import csv
import io
import json
import os
import random
import sys
import time
import urllib.request
import zipfile

ANN_URL = "http://images.cocodataset.org/annotations/annotations_trainval2017.zip"
IMG_URL = "http://images.cocodataset.org/val2017/{}"
CAR_CATEGORY = 3          # "car" in COCO
RESIZE_MAX = 500          # come la funzione resize di car-detection
SMALL_SIDE = 32           # riquadri piu' piccoli di 32x32 px: "piccoli" secondo COCO


# ---------------------------------------------------------------------------
# Dati COCO
# ---------------------------------------------------------------------------

def load_annotations(data_dir):
    path = os.path.join(data_dir, "instances_val2017.json")
    if not os.path.exists(path):
        zpath = os.path.join(data_dir, "annotations_trainval2017.zip")
        if not os.path.exists(zpath):
            print(f"Scarico le annotazioni COCO (circa 240 MB) in {zpath} ...")
            urllib.request.urlretrieve(ANN_URL, zpath)
        print("Estraggo instances_val2017.json ...")
        with zipfile.ZipFile(zpath) as z:
            with z.open("annotations/instances_val2017.json") as src, open(path, "wb") as dst:
                dst.write(src.read())
    with open(path) as f:
        return json.load(f)


def select_images(coco, n, seed):
    """Immagini con almeno un'auto non 'crowd'; per ciascuna i riquadri veri
    delle auto (x1, y1, x2, y2) e quelli 'crowd' da ignorare."""
    cars, crowd = {}, {}
    for a in coco["annotations"]:
        if a["category_id"] != CAR_CATEGORY:
            continue
        x, y, w, h = a["bbox"]
        box = (x, y, x + w, y + h)
        (crowd if a.get("iscrowd", 0) else cars).setdefault(a["image_id"], []).append(box)
    images = {im["id"]: im for im in coco["images"]}
    ids = sorted(cars)
    random.Random(seed).shuffle(ids)
    chosen = ids[:n]
    return [(images[i], cars[i], crowd.get(i, [])) for i in chosen]


def get_image(data_dir, file_name):
    path = os.path.join(data_dir, "val2017", file_name)
    if not os.path.exists(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        urllib.request.urlretrieve(IMG_URL.format(file_name), path)
    with open(path, "rb") as f:
        return f.read()


def resize_like_workflow(jpeg_bytes):
    """Stessa trasformazione di resize/function.py di Pallagrosi.
    Restituisce il base64 dell'immagine ridimensionata e il fattore di scala."""
    from PIL import Image
    img = Image.open(io.BytesIO(jpeg_bytes)).convert("RGB")
    w0, _ = img.size
    img.thumbnail((RESIZE_MAX, RESIZE_MAX), Image.Resampling.LANCZOS)
    w1, _ = img.size
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=95)
    return base64.b64encode(buf.getvalue()).decode(), w1 / w0


# ---------------------------------------------------------------------------
# Invocazione delle funzioni
# ---------------------------------------------------------------------------

def detect(url, img_b64):
    req = urllib.request.Request(
        url, data=json.dumps({"Params": {"img": img_b64}, "ReturnOutput": False}).encode())
    t = time.time()
    resp = json.loads(urllib.request.urlopen(req, timeout=120).read())
    elapsed = time.time() - t
    res = json.loads(resp["Result"]) if isinstance(resp.get("Result"), str) else resp.get("Result", {})
    boxes = []
    for d in res.get("Detections") or []:
        x1, y1, x2, y2 = (float(v) for v in d.split(","))
        boxes.append((x1, y1, x2, y2))
    return boxes, elapsed


# ---------------------------------------------------------------------------
# Confronto con i riquadri veri
# ---------------------------------------------------------------------------

def iou(a, b):
    ix = max(0.0, min(a[2], b[2]) - max(a[0], b[0]))
    iy = max(0.0, min(a[3], b[3]) - max(a[1], b[1]))
    inter = ix * iy
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter
    return inter / union if union > 0 else 0.0


def is_small(box):
    return (box[2] - box[0]) < SMALL_SIDE or (box[3] - box[1]) < SMALL_SIDE


def match(dets, gts, ignore, thr=0.5, skip_small=False):
    """Abbinamento greedy per IoU decrescente. Restituisce (TP, FP, FN).
    I riquadri veri 'ignorati' (crowd, e i piccoli se skip_small) non contano
    come mancati, e un rilevamento abbinato a loro non conta come errore."""
    real = [g for g in gts if not (skip_small and is_small(g))]
    ign = list(ignore) + ([g for g in gts if is_small(g)] if skip_small else [])
    pairs = sorted(((iou(d, g), i, j) for i, d in enumerate(dets) for j, g in enumerate(real)), reverse=True)
    used_d, used_g = set(), set()
    for v, i, j in pairs:
        if v < thr:
            break
        if i in used_d or j in used_g:
            continue
        used_d.add(i)
        used_g.add(j)
    tp = len(used_d)
    fp = 0
    for i, d in enumerate(dets):
        if i in used_d:
            continue
        if any(iou(d, g) >= thr for g in ign):
            continue          # rilevamento di un'auto ignorata: non e' un errore
        fp += 1
    fn = len(real) - len(used_g)
    return tp, fp, fn


def scores(tp, fp, fn):
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * r / (p + r) if p + r else 0.0
    return p, r, f1


# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--n", type=int, default=100, help="numero di immagini (default 100)")
    ap.add_argument("--seed", type=int, default=42, help="seme per la scelta delle immagini")
    ap.add_argument("--data-dir", default=os.path.expanduser("~/tesi/coco"), help="cartella dei dati COCO")
    ap.add_argument("--yolo-url", default="http://localhost:8099/invoke")
    ap.add_argument("--mobilenet-url", default="http://localhost:8098/invoke")
    ap.add_argument("--out", default="results/eval-car-detection.csv")
    args = ap.parse_args()

    os.makedirs(args.data_dir, exist_ok=True)
    coco = load_annotations(args.data_dir)
    sample = select_images(coco, args.n, args.seed)
    print(f"{len(sample)} immagini con auto, seme {args.seed}")

    models = {"yoloFunc (YOLOv8m)": args.yolo_url, "mobilenetFunc (MobileNet-SSD)": args.mobilenet_url}
    # riscaldamento: la prima chiamata carica il modello e non va misurata
    first = sample[0][0]
    warm_img, _ = resize_like_workflow(get_image(args.data_dir, first["file_name"]))
    for name, url in models.items():
        try:
            detect(url, warm_img)
        except Exception as e:
            sys.exit(f"{name} non risponde su {url}: {e}\nAvvia il container (vedi l'uso in testa al file).")

    totals = {m: {"all": [0, 0, 0], "noSmall": [0, 0, 0], "time": []} for m in models}
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", newline="") as fcsv:
        w = csv.writer(fcsv)
        w.writerow(["image", "model", "auto_vere", "auto_vere_non_piccole", "rilevate", "TP", "FP", "FN", "tempo_s"])
        for k, (im, gts, crowd) in enumerate(sample, 1):
            img_b64, scale = resize_like_workflow(get_image(args.data_dir, im["file_name"]))
            gts_s = [tuple(v * scale for v in g) for g in gts]
            crowd_s = [tuple(v * scale for v in g) for g in crowd]
            for name, url in models.items():
                dets, t = detect(url, img_b64)
                tp, fp, fn = match(dets, gts_s, crowd_s)
                tp2, fp2, fn2 = match(dets, gts_s, crowd_s, skip_small=True)
                for key, vals in (("all", (tp, fp, fn)), ("noSmall", (tp2, fp2, fn2))):
                    for i in range(3):
                        totals[name][key][i] += vals[i]
                totals[name]["time"].append(t)
                big = sum(1 for g in gts_s if not is_small(g))
                w.writerow([im["file_name"], name, len(gts_s), big, len(dets), tp, fp, fn, f"{t:.4f}"])
            if k % 10 == 0:
                print(f"  {k}/{len(sample)} immagini")

    print()
    print(f"{'modello':32} {'insieme':22} {'precisione':>10} {'recall':>8} {'F1':>6} {'tempo medio':>12}")
    f1 = {}
    tmean = {}
    for name in models:
        tmean[name] = sum(totals[name]["time"]) / len(totals[name]["time"])
        for key, label in (("all", "tutte le auto"), ("noSmall", "auto >= 32x32 px")):
            p, r, f = scores(*totals[name][key])
            f1[(name, key)] = f
            print(f"{name:32} {label:22} {p:10.3f} {r:8.3f} {f:6.3f} {tmean[name]:11.3f}s")

    y, m = list(models)
    print()
    for key, label in (("all", "tutte le auto"), ("noSmall", "auto >= 32x32 px")):
        if f1[(y, key)] > 0:
            print(f"utility di mobilenetFunc ({label}) = F1 MobileNet / F1 YOLOv8m = {f1[(m, key)] / f1[(y, key)]:.3f}")
    print(f"speedup di mobilenetFunc (tempo medio YOLOv8m / MobileNet) = {tmean[y] / tmean[m]:.2f}")
    print(f"\nDettaglio per immagine: {args.out}")


if __name__ == "__main__":
    main()