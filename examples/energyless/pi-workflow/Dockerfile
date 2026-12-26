# Immagine del workflow pi-integration, sullo stesso schema di quelle di
# Pallagrosi (python:3.9 + executor.py + function.py).
# BASE_IMAGE: python:3.9-slim (default) oppure un'immagine che ha già numpy,
# per esempio mpallagrosi/mobilenet:latest (così il build non scarica nulla da PyPI).
# Task, intervallo e metodo si fissano al build; il build completo è in build-pi-images.sh.
ARG BASE_IMAGE=python:3.9-slim
FROM ${BASE_IMAGE}

# numpy si installa solo se l'immagine di partenza non lo ha già
RUN python -c "import numpy" 2>/dev/null || \
    pip install --no-cache-dir --default-timeout=120 --retries 10 "numpy<2"

COPY executor.py /
COPY function.py /

ARG PI_TASK=integrate
ARG PI_CHUNK=0
ARG PI_METHOD=simpson
ARG PI_N=10000000
ENV PI_TASK=${PI_TASK} PI_CHUNK=${PI_CHUNK} PI_METHOD=${PI_METHOD} PI_N=${PI_N}

WORKDIR /
CMD ["python", "executor.py"]