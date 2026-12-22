FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /raftkv ./cmd/raftkv && mkdir -p /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /raftkv /raftkv
# Owned by the nonroot user, so the Docker volume mounted here is writable.
COPY --from=build --chown=65532:65532 /data /data
USER nonroot
ENTRYPOINT ["/raftkv"]
