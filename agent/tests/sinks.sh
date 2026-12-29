#!/usr/bin/env bash
# sinks.sh up|down: throwaway Postgres, ClickHouse and Kafka on loopback ports 55481, 55482/55483, 55484
set -e
case $1 in
up) docker run -d --name derbycdc-t-pg -e POSTGRES_PASSWORD=cdc -p 127.0.0.1:55481:5432 postgres:17-alpine >/dev/null
 docker run -d --name derbycdc-t-ch -e CLICKHOUSE_PASSWORD=cdc -p 127.0.0.1:55482:8123 clickhouse/clickhouse-server:24.8-alpine >/dev/null
 docker run -d --name derbycdc-t-kafka -p 127.0.0.1:55484:55484 -e KAFKA_MESSAGE_MAX_BYTES=20000000 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,HOST://:55484,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092,HOST://127.0.0.1:55484 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,HOST:PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 apache/kafka:3.9.1 >/dev/null ;;
down) docker rm -f derbycdc-t-pg derbycdc-t-ch derbycdc-t-kafka >/dev/null 2>&1 || true ;;
esac
