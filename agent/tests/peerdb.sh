#!/usr/bin/env bash
# peerdb.sh up <PeerDB checkout> <peer-flow binary built for Alpine> | down: PeerDB with the Derby source. Needs sinks.sh up.
set -e; N=derbycdc-t; L="--network $N --label $N"
case $1 in
up) docker network create $N >/dev/null; for c in pg ch; do docker network connect $N derbycdc-t-$c; done
 docker run -d $L --name $N-catalog -e POSTGRES_PASSWORD=postgres postgres:18-alpine -c wal_level=logical -c max_connections=300 >/dev/null
 docker run -d $L --name $N-s3 -e MINIO_ROOT_USER=derbycdctest -e MINIO_ROOT_PASSWORD=derbycdctest --entrypoint /bin/sh pgsty/silo:RELEASE.2026-09-16T00-00-00Z -c 'silo server /data & sleep 2; mc alias set m http://localhost:9000 derbycdctest derbycdctest; mc mb m/peerdb; wait' >/dev/null
 until docker exec $N-catalog pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep .3; done
 docker run -d $L --name $N-temporal -e DB=postgres12 -e DB_PORT=5432 -e POSTGRES_USER=postgres -e POSTGRES_PWD=postgres -e POSTGRES_SEEDS=$N-catalog -e DYNAMIC_CONFIG_FILE_PATH=config/dynamicconfig/development-sql.yaml -v $2/volumes/temporal-dynamicconfig:/etc/temporal/config/dynamicconfig:ro temporalio/auto-setup:1.29 >/dev/null
 for i in $(seq 90); do docker exec $N-temporal sh -c 'temporal operator namespace describe default --address $(hostname -i):7233' >/dev/null 2>&1 && break; sleep 1; done
 K='temporal operator search-attribute create --address $(hostname -i):7233 --name MirrorName --type Text --namespace default'; docker exec $N-temporal sh -c "$K" >/dev/null 2>&1 || true
 E="-e PEERDB_CATALOG_HOST=$N-catalog -e PEERDB_CATALOG_PORT=5432 -e PEERDB_CATALOG_USER=postgres -e PEERDB_CATALOG_PASSWORD=postgres -e PEERDB_CATALOG_DATABASE=postgres -e TEMPORAL_HOST_PORT=$N-temporal:7233 -e PEERDB_TEMPORAL_NAMESPACE=default -e PEERDB_CLICKHOUSE_AWS_CREDENTIALS_AWS_ACCESS_KEY_ID=derbycdctest -e PEERDB_CLICKHOUSE_AWS_CREDENTIALS_AWS_SECRET_ACCESS_KEY=derbycdctest -e PEERDB_CLICKHOUSE_AWS_CREDENTIALS_AWS_REGION=us-east-1 -e PEERDB_CLICKHOUSE_AWS_CREDENTIALS_AWS_ENDPOINT_URL_S3=http://$N-s3:9000 -e PEERDB_CLICKHOUSE_AWS_S3_BUCKET_NAME=peerdb"
 F="-v $3:/peer-flow:ro $E derbycdc-t-gobuild /peer-flow"
 docker run --rm $L $F migrate >/dev/null 2>&1
 docker run -d $L --name $N-api -p 127.0.0.1:55488:8113 $F api --port 8112 --gateway-port 8113 >/dev/null
 for w in worker snapshot-worker; do docker run -d $L --name $N-$w $F $w >/dev/null; done
 for i in $(seq 60); do curl -s -o /dev/null 127.0.0.1:55488/v1/peers/list && exit; sleep 1; done; exit 1 ;;
down) docker rm -f $N-api $N-worker $N-snapshot-worker $N-temporal $N-catalog $N-s3 >/dev/null 2>&1 || true
 for c in pg ch; do docker network disconnect $N derbycdc-t-$c 2>/dev/null || true; done; docker network rm $N >/dev/null 2>&1 || true ;;
esac
