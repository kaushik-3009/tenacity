# Tenacity server and CLI in one static binary.
#   docker build -t tenacity .
#   docker run -p 127.0.0.1:7233:7233 -v tenacity-data:/data \
#     -v $PWD/keys:/keys:ro -e TENACITY_AUTH_KEYS=/keys tenacity
# Without API keys the server refuses to listen beyond loopback; pass
# -insecure only on a private network (docker-compose.yml does, for local use).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/tenacity ./cmd/tenacity \
 && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/tenacity /usr/local/bin/tenacity
COPY --from=build --chown=65532:65532 /out/data /data
EXPOSE 7233
VOLUME /data
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD ["tenacity", "health", "-server", "http://127.0.0.1:7233"]
ENTRYPOINT ["tenacity"]
CMD ["server", "-addr", "0.0.0.0:7233", "-data-dir", "/data"]
