#!/usr/bin/env bash
# Chaos run: app writes to embedded Derby while the CDC process is kill -9'd and restarted.
# Usage: run-chaos.sh [seconds] [threads] [kills] [seed]. Runs with different seeds are independent and can run in parallel.
set -euo pipefail; cd "$(dirname "$0")"; SECS=${1:-25} THREADS=${2:-6} KILLS=${3:-4} SEED=${4:-0}
RUN=run/chaos$SEED; rm -rf "$RUN"; mkdir -p "$RUN"; CP="out:lib/*"; PGP=$((55500+SEED)) DP=$((15270+SEED)) C=derbycdc-pg$SEED
PG="jdbc:postgresql://127.0.0.1:$PGP/postgres?user=postgres&password=cdc&reWriteBatchedInserts=true"; DU="jdbc:derby://127.0.0.1:$DP/$PWD/$RUN/appdb"; T=APP.ACCOUNTS,APP.DOCS,APP.KV
CDC=; APP=; trap 'kill -9 $CDC $APP 2>/dev/null || true; docker rm -f $C >/dev/null 2>&1 || true' EXIT
docker rm -f $C >/dev/null 2>&1 || true; docker run -d --name $C -e POSTGRES_PASSWORD=cdc -p 127.0.0.1:$PGP:5432 postgres:17-alpine >/dev/null
q(){ docker exec $C psql -U postgres -Atc "$1" 2>/dev/null || true; }
dead(){ echo "CDC DIED"; tail -12 $RUN/cdc.log; exit 1; }
mkfifo $RUN/in; java -Xmx1g -Dseed=$SEED -Dderby.stream.error.file=$RUN/app-derby.log -cp "$CP" cdc.App $PWD/$RUN/appdb $DP $SECS $THREADS <$RUN/in >$RUN/app.log 2>&1 & APP=$!; exec 9>$RUN/in
cdc(){ java -Xmx2g -Dsabotage=${SABOTAGE:-} -cp "$CP" cdc.Main $RUN/appdb "$DU" "$PG" $RUN/work $T $RUN/events.jsonl >>$RUN/cdc.log 2>&1 & CDC=$!; }
until docker exec $C pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep .2; done
until grep -q READY $RUN/app.log; do sleep .1; done; sleep 2; cdc
for i in $(seq $KILLS); do sleep $(( (SECS-3)/(KILLS+1) )); q "select sum(balance) from accounts" >>$RUN/sums.txt; kill -0 $CDC 2>/dev/null || dead; kill -9 $CDC; wait $CDC 2>/dev/null || true; cdc; done
until grep -q DONE $RUN/app.log; do sleep .2; q "select sum(balance) from accounts" >>$RUN/sums.txt; done; cat $RUN/app.log
prev=x; same=0; while [ $same -lt 3 ]; do sleep .6; kill -0 $CDC 2>/dev/null || dead; cur=$(tail -1 $RUN/cdc.log | sed 's/^[^ ]* //'); case "$cur" in "at "*) [ "$cur" = "$prev" ] && same=$((same+1)) || same=0;; esac; prev=$cur; done
grep -E "snapshot|streaming|Exception" $RUN/cdc.log; tail -1 $RUN/cdc.log; echo "distinct sum(balance) seen in pg: $(sort $RUN/sums.txt | uniq -c | tr '\n' ' ')"
java -cp "$CP" cdc.Verify "$DU" "$PG" $T && echo VERIFY-OK || echo VERIFY-FAILED
