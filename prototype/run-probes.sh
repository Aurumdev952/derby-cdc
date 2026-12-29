#!/usr/bin/env bash
# Operational hazards, each in its own JVM + Derby + Postgres database, in parallel.
set -uo pipefail; cd "$(dirname "$0")"; C=derbycdc-probes; rm -rf run/probes; mkdir -p run/probes; docker rm -f $C >/dev/null 2>&1; trap 'docker rm -f $C >/dev/null 2>&1' EXIT
docker run -d --name $C -e POSTGRES_PASSWORD=cdc -p 127.0.0.1:55498:5432 postgres:17-alpine >/dev/null; until docker exec $C pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep .2; done
S=(${@:-inplace compress truncate addcolumn createindex bulk import crash crashlive prune lostlog lostlive inflight inflightlong sab-inflight}); i=0
for s in "${S[@]}"; do docker exec $C psql -qU postgres -c "create database \"p_$s\""; done
one(){ s=$1 port=$2; J="java -Xmx512m -Dderby.stream.error.file=run/probes/$s.derby.log -cp out:lib/*"; U="jdbc:postgresql://127.0.0.1:55498/p_$s?user=postgres&password=cdc&reWriteBatchedInserts=true"
  J="$J"; [ $s = sab-inflight ] && { timeout 45 java -Dsabotage=inflight ${J#java} cdc.Probe inflight run/probes/$s $port "$U"; return; }
  if [ $s = crash ]; then timeout 45 $J cdc.Probe crash1 run/probes/$s $port "$U"; kill -9 $(cat run/probes/$s/pid); timeout 45 $J cdc.Probe crash2 run/probes/$s $port "$U"
  elif [ $s = crashlive ]; then timeout 45 $J cdc.Probe crash1 run/probes/$s $port "$U"; timeout 45 java -Dlive=1 ${J#java} cdc.Probe crash2 run/probes/$s $port "$U"; else timeout 45 $J cdc.Probe $s run/probes/$s $port "$U"; fi; }
for s in "${S[@]}"; do i=$((i+1)); one $s $((15300+i)) >run/probes/$s.txt 2>&1 & done; wait $(jobs -p)
for s in "${S[@]}"; do echo "== $s"; grep -v "^\s*at \|Killed" run/probes/$s.txt | cut -c1-330; done
