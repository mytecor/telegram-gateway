ARG TELEGRAM_BINARY_STAGE=compile

FROM golang:1.27 AS compile
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY client ./client
COPY internal ./internal
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOGC=60 GOMEMLIMIT=2100MiB GOMAXPROCS=2 \
    go build -p 2 -trimpath -o /telegram-gateway ./cmd/telegram-gateway

FROM scratch AS prebuilt
ARG TARGETARCH
COPY bin/telegram-gateway-linux-${TARGETARCH} /telegram-gateway

FROM ${TELEGRAM_BINARY_STAGE} AS binary

FROM postgres:17-alpine AS runtime-files
RUN mkdir -p /session/account && chmod 0700 /session/account

FROM scratch
COPY --from=runtime-files /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=runtime-files --chown=10001:10001 /session/ /var/lib/telegram-gateway/
COPY --from=binary /telegram-gateway /usr/local/bin/telegram-gateway
USER 10001:10001
ENV TELEGRAM_SESSION_DIR=/var/lib/telegram-gateway/account
ENTRYPOINT ["/usr/local/bin/telegram-gateway"]
CMD ["serve"]
