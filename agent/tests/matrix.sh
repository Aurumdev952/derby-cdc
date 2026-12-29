#!/usr/bin/env bash
# matrix.sh <jars dir with one directory per version> <classes> <work dir> versions...: run types_test.py for each version, 5 at a time
cd "$(dirname "$0")/.."; V=$1 J=$2 W=$3; shift 3; i=0
for v in "$@"; do i=$((i+1)); (timeout 100 python3 tests/types_test.py $W/m-$v "$J:$V/$v/*:$XALAN" $((7510+i)) > $W/m-$v.out 2>&1; tail -1 $W/m-$v.out; true) & [ $((i%5)) = 0 ] && wait; done; wait
