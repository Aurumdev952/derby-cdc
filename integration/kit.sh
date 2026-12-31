#!/bin/sh
# Packs what the application's developers need. Run build.sh first.
set -eu
cd "$(dirname "$0")"
rm -rf build/kit ../dist/pos-integration-kit.zip && mkdir -p build/kit/pos-integration-kit && K=build/kit/pos-integration-kit
cp ../docs/pos-integration.pdf GUIDE.md compose.yaml ../LICENSE build/warehouse-sync-0.1.0.jar build/sample-pos.jar "$K/"
cp -r gateway "$K/gateway" && cp -r sample-pos "$K/sample-pos-source"
(cd build/kit && python3 -m zipfile -c ../../../dist/pos-integration-kit.zip pos-integration-kit)
python3 -m zipfile -l ../dist/pos-integration-kit.zip
