# Build nats-server from this repository's source so fixes under server/ are exercised.
FROM golang:1.26.11-alpine AS builder

ENV CGO_ENABLED=0 GOTOOLCHAIN=local GO111MODULE=on
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY conf ./conf
COPY internal ./internal
COPY logger ./logger
COPY server ./server
RUN go build -trimpath -ldflags "-w" -o /out/nats-server .

# Runtime stays the same image as before; only the nats-server binary is replaced.
FROM nats:2.15-alpine

COPY --from=builder /out/nats-server /usr/local/bin/nats-server
COPY savescum/nats/nats1.conf /etc/nats/nats1.conf
COPY savescum/nats/nats2.conf /etc/nats/nats2.conf
COPY savescum/nats/nats3.conf /etc/nats/nats3.conf

ENTRYPOINT ["/usr/local/bin/nats-server"]
