# Multi-stage build for Tomato Live backend
FROM golang:1.26-alpine AS builder

RUN apk add --no-cache ca-certificates git
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/tomato-server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/tomato-simulator ./cmd/simulator

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S app && adduser -S app -G app

WORKDIR /app
COPY --from=builder /out/tomato-server /usr/local/bin/tomato-server
COPY --from=builder /out/tomato-simulator /usr/local/bin/tomato-simulator

USER app
EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:${PORT:-8080}/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/tomato-server"]
