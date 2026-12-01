FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum ./
ARG GOPROXY=https://proxy.golang.org,direct
RUN go mod download && go mod verify
COPY cmd/ cmd/
COPY internal/ internal/
COPY gen/ gen/
RUN mkdir -p /out/journal && touch /out/journal/.volume-init
ARG SERVICE=taskmesh-api
RUN CGO_ENABLED=0 go build -trimpath -o /out/taskmesh "./cmd/${SERVICE}"

FROM scratch
COPY --from=build --chown=65532:65532 /out/journal/ /var/lib/taskmesh/
COPY --from=build /out/taskmesh /usr/local/bin/taskmesh
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/taskmesh"]
