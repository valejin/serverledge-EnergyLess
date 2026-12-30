#!/bin/sh
# Prometheus che legge il Pushgateway (prometheus-local.yml), per le metriche con etichetta node.
docker rm -f prometheusLocal 2>/dev/null
docker run --name prometheusLocal -d --rm -p 9090:9090 \
  --add-host=host.docker.internal:host-gateway \
  -v $(pwd)/prometheus-local.yml:/etc/prometheus/prometheus.yml \
  prom/prometheus:v2.37.1 --config.file=/etc/prometheus/prometheus.yml
