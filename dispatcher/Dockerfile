# syntax=docker/dockerfile:1
FROM golang:1.27.4-bookworm AS build
WORKDIR /src
ENV GOWORK=off CGO_ENABLED=0
COPY go.mod go.sum ./
COPY main.go ./
COPY internal/ ./internal/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -o /out/dispatcher .

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /out/dispatcher /usr/local/bin/dispatcher
COPY configs/compose.yaml ./configs/compose.yaml
ENV PAYOUT_CONFIG=/app/configs/compose.yaml
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/dispatcher"]
