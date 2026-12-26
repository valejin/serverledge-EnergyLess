# Variante YOLO di DetectCar (car-detection).
#
# Stadio 1: esporta YOLOv8n in ONNX con Ultralytics (serve PyTorch solo qui,
# non nell'immagine finale). Timeout e tentativi alti per connessioni lente.
FROM python:3.10-slim AS export
ENV PIP_DEFAULT_TIMEOUT=300 PIP_RETRIES=10
RUN apt-get update && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*
# pip aggiornato (quello dell'immagine non gestisce bene l'indice di PyTorch);
# torch per CPU dall'indice di PyTorch, le sue dipendenze da PyPI.
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
         --extra-index-url https://pypi.org/simple \
    && pip install --no-cache-dir ultralytics onnx
WORKDIR /export
# Versione di YOLOv8 da usare: yolov8n, yolov8s, yolov8m, yolov8l, yolov8x.
# Default yolov8m (medium). Si cambia con --build-arg MODEL=yolov8n.
ARG MODEL=yolov8m
# Scarica i pesi ufficiali ed esporta il modello in ONNX (opset 12, letto
# senza problemi da OpenCV DNN 4.8), con un nome fisso per la funzione.
RUN yolo export model=${MODEL}.pt format=onnx opset=12 imgsz=640 \
    && mv ${MODEL}.onnx /export/model.onnx

# Stadio 2: si parte dall'immagine di mobilenetFunc di Pallagrosi, che ha gia'
# Python 3.9, OpenCV 4.8.1 e numpy 1.24.3: stesso runtime, quindi il confronto
# tra le due varianti dipende solo dal modello, e non si riscarica niente.
FROM mpallagrosi/mobilenet:latest
COPY --from=export /export/model.onnx /model.onnx
COPY executor.py /
COPY function.py /
WORKDIR /
CMD ["python", "executor.py"]