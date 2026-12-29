# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/data-breaker-worker ./examples/kubernetes

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/data-breaker-worker /data-breaker-worker
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/data-breaker-worker"]
