"""
Rilevamento delle auto con YOLOv8 (funzione di DetectCar in car-detection).

Stessa interfaccia della funzione MobileNet-SSD di Pallagrosi (mobilenetFunc):
  input:  img (immagine in base64)
  output: Img (la stessa immagine), Detections (riquadri "x1,y1,x2,y2"),
          Count (numero di auto)

Il modello gira con OpenCV DNN, lo stesso runtime di MobileNet-SSD: la
differenza tra le due funzioni e' solo il modello. Il file /model.onnx viene
esportato nel Dockerfile (primo stadio) dai pesi ufficiali di Ultralytics; la
versione (n, s, m, l, x) si sceglie con --build-arg MODEL, default yolov8m.
"""
import base64

import cv2
import numpy as np

MODEL_PATH = "/model.onnx"
INPUT_SIZE = 640          # YOLOv8 lavora su immagini 640x640
CAR_CLASS_ID = 2          # classe "car" nel dataset COCO (0 person, 1 bicycle, 2 car)
CONF_THRESHOLD = 0.5      # stessa soglia di MobileNet-SSD in mobilenetFunc
NMS_THRESHOLD = 0.45

_net = None


def load_net():
    """Carica il modello una sola volta per container (le richieste calde lo riusano)."""
    global _net
    if _net is None:
        _net = cv2.dnn.readNetFromONNX(MODEL_PATH)
    return _net


def decode_image(image_base64):
    if "," in image_base64:
        image_base64 = image_base64.split(",")[1]
    data = np.frombuffer(base64.b64decode(image_base64), np.uint8)
    return cv2.imdecode(data, cv2.IMREAD_COLOR)


def letterbox(image, size=INPUT_SIZE):
    """Ridimensiona mantenendo le proporzioni e aggiunge bordi fino a size x size.
    Restituisce l'immagine, il fattore di scala e i bordi aggiunti."""
    h, w = image.shape[:2]
    scale = min(size / w, size / h)
    nw, nh = int(round(w * scale)), int(round(h * scale))
    resized = cv2.resize(image, (nw, nh))
    pad_x, pad_y = (size - nw) // 2, (size - nh) // 2
    canvas = np.full((size, size, 3), 114, dtype=np.uint8)
    canvas[pad_y:pad_y + nh, pad_x:pad_x + nw] = resized
    return canvas, scale, pad_x, pad_y


def postprocess(output, scale, pad_x, pad_y, img_w, img_h,
                class_id=CAR_CLASS_ID, conf_threshold=CONF_THRESHOLD, nms_threshold=NMS_THRESHOLD):
    """Uscita di YOLOv8: (1, 84, N) = 4 coordinate (cx, cy, w, h) + 80 punteggi
    di classe per ciascuna delle N proposte. Tiene solo la classe richiesta,
    applica la soglia e la non-maximum suppression, e riporta i riquadri alle
    coordinate dell'immagine originale."""
    preds = np.squeeze(output, axis=0).T          # (N, 84)
    scores = preds[:, 4 + class_id]
    keep = scores > conf_threshold
    preds, scores = preds[keep], scores[keep]
    if len(preds) == 0:
        return []

    boxes = []
    for cx, cy, bw, bh in preds[:, :4]:
        x1 = (cx - bw / 2 - pad_x) / scale
        y1 = (cy - bh / 2 - pad_y) / scale
        boxes.append([float(x1), float(y1), float(bw / scale), float(bh / scale)])

    idx = cv2.dnn.NMSBoxes(boxes, scores.astype(float).tolist(), conf_threshold, nms_threshold)
    result = []
    for i in np.array(idx).flatten():
        x, y, bw, bh = boxes[i]
        x1, y1 = max(0, int(x)), max(0, int(y))
        x2, y2 = min(img_w, int(x + bw)), min(img_h, int(y + bh))
        result.append(f"{x1},{y1},{x2},{y2}")
    return result


def detect_cars(image_base64):
    image = decode_image(image_base64)
    if image is None:
        print("[ERROR] Could not decode image")
        return []
    h, w = image.shape[:2]
    canvas, scale, pad_x, pad_y = letterbox(image)
    blob = cv2.dnn.blobFromImage(canvas, 1 / 255.0, (INPUT_SIZE, INPUT_SIZE), swapRB=True, crop=False)
    net = load_net()
    net.setInput(blob)
    output = net.forward()
    boxes = postprocess(output, scale, pad_x, pad_y, w, h)
    for b in boxes:
        print(f"[DETECTED] car at [{b}]")
    return boxes


def handler(params, context):
    if "img" not in params:
        return {}
    img = params["img"]
    car_boxes = detect_cars(img)
    return {
        "Img": img,
        "Count": len(car_boxes),
        "Detections": car_boxes,
    }