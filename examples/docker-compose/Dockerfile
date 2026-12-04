FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY gateway ./gateway
COPY examples/docker-compose/main.go ./examples/docker-compose/
COPY examples/docker-compose/catalogpb ./examples/docker-compose/catalogpb
RUN CGO_ENABLED=0 go build -trimpath -o /out/demo ./examples/docker-compose

FROM alpine:3.20
WORKDIR /demo
COPY --from=build /out/demo /usr/local/bin/demo
COPY examples/docker-compose/config ./config
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/demo"]
