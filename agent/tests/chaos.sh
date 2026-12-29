#!/usr/bin/env bash
# chaos.sh <work dir> <classpath> <first seed> <last seed> [seconds] [ddl]: independent seeds, 4 at a time
cd "$(dirname "$0")/.."; W=$1 CP=$2 A=$3 B=$4; shift 4; mkdir -p "$W"
for i in $(seq $A $B); do timeout 150 python3 tests/chaos.py $W/c$i "$CP" $((7700+i)) $i "$@" > $W/c$i.out 2>&1 & [ $(((i-A+1)%4)) = 0 ] && wait; done; wait; for i in $(seq $A $B); do cut -c1-700 $W/c$i.out; done
