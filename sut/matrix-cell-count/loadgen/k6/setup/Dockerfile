# k6 with xk6-kafka + xk6-prometheus, pinned. Use mostafa/xk6-kafka, not
# grafana/xk6-kafka (module-path mismatch: it builds but is unusable at runtime).
FROM golang:1.26.0 AS builder

RUN go install go.k6.io/xk6/cmd/xk6@v1.3.5

RUN xk6 build \
      --with github.com/mostafa/xk6-kafka@v1.3.0 \
      --with github.com/szkiba/xk6-prometheus@v0.3.0 \
      --output /k6

# Fail the build if an extension isn't actually usable.
RUN printf 'import "k6/x/kafka";\nexport default function () {}\n' > /tmp/check.js \
    && K6_BINARY_PROVISIONING=false /k6 archive /tmp/check.js -O /tmp/check.tar \
    && /k6 version | grep -q 'xk6-prometheus'

FROM alpine:3.19

RUN apk add --no-cache ca-certificates

COPY --from=builder /k6 /usr/bin/k6

# Without this, k6 v1.x silently downloads a replacement binary when an
# extension is missing.
ENV K6_BINARY_PROVISIONING=false

ENTRYPOINT ["k6"]
