FROM golang:1.24-alpine AS build
ENV GOTOOLCHAIN=auto
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /out/nats-server .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /out/nats-server /usr/local/bin/nats-server
COPY savescum/nats/nats1.conf /etc/nats/nats1.conf
COPY savescum/nats/nats2.conf /etc/nats/nats2.conf
COPY savescum/nats/nats3.conf /etc/nats/nats3.conf
COPY savescum/nats/nats4.conf /etc/nats/nats4.conf
COPY savescum/nats/nats5.conf /etc/nats/nats5.conf

ENTRYPOINT ["/usr/local/bin/nats-server"]
