#!/bin/sh
# Creates the Kafka topics. It does nothing for a topic that exists.
set -eu
BOOTSTRAP=${BOOTSTRAP:-kafka:19092}
for topic in station-events station-events-dlq; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1
done
