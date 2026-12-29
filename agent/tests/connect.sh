#!/usr/bin/env bash
# connect.sh up|down: a Kafka Connect worker with the built plugin, REST on 127.0.0.1:18083. Needs sinks.sh up.
set -e
P=$(cd "$(dirname "$0")/../../debezium-connector-derby/target" && pwd)
case $1 in
up) mkdir -p $P/plugins && tar xzf $P/*-plugin.tar.gz -C $P/plugins
 docker run -d --name derbycdc-t-connect --network host -v $P/plugins:/plugins:ro -e KAFKA_HEAP_OPTS=-Xmx1g --entrypoint bash apache/kafka:3.9.1 -c 'printf "%s\n" bootstrap.servers=127.0.0.1:55484 key.converter=org.apache.kafka.connect.json.JsonConverter value.converter=org.apache.kafka.connect.json.JsonConverter key.converter.schemas.enable=false value.converter.schemas.enable=false group.id=derbycdc-t config.storage.topic=_c offset.storage.topic=_o status.storage.topic=_s config.storage.replication.factor=1 offset.storage.replication.factor=1 status.storage.replication.factor=1 offset.flush.interval.ms=1000 plugin.path=/plugins listeners=http://127.0.0.1:18083 rest.advertised.host.name=127.0.0.1 connector.client.config.override.policy=All > /tmp/w.properties; exec /opt/kafka/bin/connect-distributed.sh /tmp/w.properties' >/dev/null
 for i in $(seq 60); do curl -sf 127.0.0.1:18083/connectors >/dev/null && exit; sleep 1; done; exit 1 ;;
down) docker rm -f derbycdc-t-connect >/dev/null 2>&1 || true ;;
esac
