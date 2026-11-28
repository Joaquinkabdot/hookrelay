# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
# modernc.org/sqlite is pure Go, so both binaries are fully static.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/hookrelay ./cmd/hookrelay \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/receiver ./examples/receiver \
 && mkdir -p /out/data

# Demo subscriber used by docker-compose.yml (`--target receiver`).
FROM gcr.io/distroless/static-debian12:nonroot AS receiver
COPY --from=build /out/receiver /receiver
EXPOSE 9000
ENTRYPOINT ["/receiver"]

# Default image: the hookrelay service, running as an unprivileged user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/hookrelay /hookrelay
COPY --from=build --chown=nonroot:nonroot /out/data /data
ENV HOOKRELAY_DB=/data/hookrelay.db
USER nonroot:nonroot
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["/hookrelay"]
