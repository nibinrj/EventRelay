# syntax=docker/dockerfile:1

ARG GO_VERSION=1.27

FROM golang:${GO_VERSION}-alpine AS builder

ARG TARGET=api
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOTOOLCHAIN=auto

RUN apk add --no-cache ca-certificates git

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN case "${TARGET}" in \
      api|publisher|worker|cli|mockreceiver) ;; \
      *) echo "Unsupported TARGET=${TARGET}. Expected one of: api, publisher, worker, cli, mockreceiver" >&2; exit 1 ;; \
    esac && \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${TARGET}

FROM alpine:3.21 AS runtime

RUN apk add --no-cache ca-certificates tzdata && \
    addgroup -S -g 10001 eventrelay && \
    adduser -S -u 10001 -G eventrelay -h /app -s /sbin/nologin eventrelay

WORKDIR /app

COPY --from=builder /out/app /usr/local/bin/eventrelay

USER eventrelay:eventrelay

EXPOSE 8080 8090 9101 9102 9103

ENTRYPOINT ["/usr/local/bin/eventrelay"]
