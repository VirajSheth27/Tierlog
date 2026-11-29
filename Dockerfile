# syntax=docker/dockerfile:1
ARG GO_VERSION=1.27

# ---- protogen: buf + Go protobuf plugins (used by `docker compose run --rm buf`)
FROM golang:${GO_VERSION} AS protogen
RUN go install github.com/bufbuild/buf/cmd/buf@v1.50.0 \
 && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12 \
 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
WORKDIR /src
ENTRYPOINT ["buf"]
CMD ["generate"]

# ---- build: static binaries
FROM golang:${GO_VERSION} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

# ---- runtime image for brokers, controllers and the CLI
FROM alpine:3.22 AS runtime
RUN apk add --no-cache ca-certificates wget
COPY --from=build /out/ /usr/local/bin/
RUN mkdir -p /data
VOLUME ["/data"]
ENTRYPOINT []
