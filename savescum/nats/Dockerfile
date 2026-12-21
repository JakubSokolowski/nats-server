FROM golang:1.26-alpine AS builder
ENV GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/nats-server .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /usr/local/bin/nats-server /usr/local/bin/nats-server
COPY savescum/nats/nats1.conf /etc/nats/nats1.conf
COPY savescum/nats/nats2.conf /etc/nats/nats2.conf
COPY savescum/nats/nats3.conf /etc/nats/nats3.conf

ENTRYPOINT ["/usr/local/bin/nats-server"]
