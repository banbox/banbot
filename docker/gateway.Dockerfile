# syntax=docker/dockerfile:1
FROM golang:1.26.8 AS build

WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOWORK=off

RUN --mount=type=bind,target=/src \
    go build -mod=readonly -buildvcs=false -trimpath -o /out/banbot .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/banbot /usr/local/bin/banbot

USER 65532:65532
EXPOSE 8010
ENTRYPOINT ["/usr/local/bin/banbot", "mcp", "gateway", "--config", "/run/gateway/gateway.json"]
