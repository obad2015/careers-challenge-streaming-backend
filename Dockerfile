# Build stage
FROM golang:1.26-alpine AS builder

WORKDIR /src

# Module files first, for layer caching.
COPY service/go.mod service/go.sum ./
RUN go mod download

# Then the source (generated stubs in gen/ are committed).
COPY service/ ./

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/service .

# Runtime stage: minimal Alpine image.
FROM alpine:3.22 AS runtime

RUN addgroup -S app && adduser -S -G app app

COPY --from=builder /bin/service /bin/service

# The WAL and alarm log live here. It must be a volume: recovery after a hard
# kill replays from these files, so losing them on container recreation would
# silently discard the durability guarantee the service is built around.
RUN mkdir -p /data && chown app:app /data
VOLUME ["/data"]

USER app

EXPOSE 8080

ENV PORT=8080
ENV DATA_DIR=/data

ENTRYPOINT ["/bin/service"]
