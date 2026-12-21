FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY conf ./conf
COPY internal ./internal
COPY logger ./logger
COPY server ./server
COPY main.go ./
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "-w" -o /nats-server .

FROM alpine:3.22

COPY --from=builder /nats-server /usr/local/bin/nats-server
COPY savescum/nats/nats1.conf savescum/nats/nats2.conf savescum/nats/nats3.conf /etc/nats/

ENTRYPOINT ["/usr/local/bin/nats-server"]
