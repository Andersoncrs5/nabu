# syntax=docker/dockerfile:1
ARG GO_VERSION=1.27

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/nabu ./cmd/nabu \
 && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/nabu /nabu
# Diretório já com dono nonroot: um volume novo herda essa permissão.
COPY --from=build --chown=65532:65532 /out/data /data
VOLUME /data
ENTRYPOINT ["/nabu"]