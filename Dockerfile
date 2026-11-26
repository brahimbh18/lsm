# Image with lsm-node (default), lsm-server and lsm-certs.
#   docker build -t lsm .
#   docker run --network host -e LSM_ID=1 -e LSM_RAFT=1=127.0.0.1:7001 \
#     -e LSM_CLIENTS=1=127.0.0.1:6381 -v lsm1:/data lsm
# See deploy/docker-compose.yml for a three-node cluster.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/lsm-node ./cmd/lsm-server ./cmd/lsm-certs

FROM alpine:3.22
# An unprivileged user owns the data and certificate directories, so named
# volumes mounted there start with the right owner.
RUN adduser -D -H -u 10001 lsm && mkdir -p /data /certs && chown lsm:lsm /data /certs
COPY --from=build /out/ /usr/local/bin/
USER lsm
ENV LSM_DATA_DIR=/data
VOLUME /data
ENTRYPOINT ["lsm-node"]
