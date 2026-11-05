FROM golang:1.26 AS builder

RUN go install go.k6.io/xk6/cmd/xk6@v1.4.14

RUN xk6 build v2.3.0 \
      --with github.com/grafana/xk6-mqtt@v0.3.3 \
      --output /k6

FROM alpine:3.22

RUN apk add --no-cache ca-certificates

COPY --from=builder /k6 /usr/bin/k6
COPY script.js /app/script.js
COPY ../../../../test/images.tar /tmp/images.tar

RUN mkdir -p /data/images \
    && tar -xf /tmp/images.tar -C /data/images --strip-components=1 \
    && find /data/images -type f \( -iname '*.jpg' -o -iname '*.jpeg' -o -iname '*.png' \) \
       | sort \
       | awk -F/ '{ folder = $(NF - 1); if (++count[folder] <= 3) print }' \
       > /app/image-files.list \
    && test -s /app/image-files.list \
    && tr '\n' ',' < /app/image-files.list | sed 's/,$//' > /app/image-files.csv \
    && rm -f /tmp/images.tar

ENV K6_BINARY_PROVISIONING=false
ENV MQTT_BROKER_ADDRESS=mqtt://mqtt-broker.kafka-benchmark.svc.cluster.local:1883
ENV MQTT_TOPIC=images/test
ENV CLIENT_ID_PREFIX=k6-image-publisher
ENV IMAGE_FILES_CSV_PATH=/app/image-files.csv
ENV PUBLISH_INTERVAL_MS=1000
ENV VUS=1
ENV DURATION=30s
ENV SEED=42

ENTRYPOINT ["k6"]
CMD ["run", "/app/script.js"]
