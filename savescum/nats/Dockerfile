FROM nats:2.12-alpine

COPY nats1.conf /etc/nats/nats1.conf
COPY nats2.conf /etc/nats/nats2.conf
COPY nats3.conf /etc/nats/nats3.conf

ENTRYPOINT ["/usr/local/bin/nats-server"]
