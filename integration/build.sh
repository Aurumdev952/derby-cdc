#!/bin/sh
# Builds the agent for Windows and Linux, the library JAR that carries both, and the sample POS. Needs only Docker.
# Microsoft's toolchain is used for Windows (cargo-xwin downloads it, which accepts its licence): programs built with
# Debian's MinGW crashed at start on Windows Server 2022.
# Results: ../dist/derbycdc-windows-x86_64.exe, ../dist/derbycdc-linux-x86_64, build/warehouse-sync-0.1.0.jar, build/sample-pos.jar
set -eu
cd "$(dirname "$0")"
CACHE=${CACHE:-$PWD/build/cache}
mkdir -p build "$CACHE/cargo" "$CACHE/target" "$CACHE/m2" "$CACHE/xwin"
docker build -q -t derbycdc-cross - <<D
FROM rust:1-bookworm
RUN apt-get update -qq && apt-get install -yqq clang lld llvm musl-tools >/dev/null && rustup target add x86_64-pc-windows-msvc x86_64-unknown-linux-musl && cargo install --locked -q cargo-xwin
D
run() { docker run --rm -u "$(id -u):$(id -g)" "$@"; }
cargo() { run -e HOME=/tmp -e XWIN_ACCEPT_LICENSE=1 -e XWIN_CACHE_DIR=/x -v "$CACHE/xwin:/x" -e CARGO_HOME=/c -e CARGO_TARGET_DIR="/t/$1" -e RUSTFLAGS="$3" -v "$CACHE/cargo:/c" -v "$CACHE/target:/t" -v "$PWD/../agent:/s" -w /s derbycdc-cross cargo $4 build --release --locked --target "$2"; }
run -e CARGO_HOME=/c -v "$CACHE/cargo:/c" -v "$PWD/../agent:/s" -w /s derbycdc-cross cargo fetch -q --locked
cargo msvc x86_64-pc-windows-msvc -Ctarget-feature=+crt-static xwin & win=$!
cargo lin x86_64-unknown-linux-musl "" "" & lin=$!
wait $win; wait $lin
cp "$CACHE/target/msvc/x86_64-pc-windows-msvc/release/derbycdc.exe" ../dist/derbycdc-windows-x86_64.exe
cp "$CACHE/target/lin/x86_64-unknown-linux-musl/release/derbycdc" ../dist/derbycdc-linux-x86_64
rm -rf build/java && mkdir build/java && cp -r pos-library sample-pos build/java/
mkdir -p build/java/pos-library/src/main/resources/derbycdc && cp ../dist/derbycdc-windows-x86_64.exe ../dist/derbycdc-linux-x86_64 build/java/pos-library/src/main/resources/derbycdc/
run -e HOME=/tmp -v "$CACHE/m2:/m2" -v "$PWD/build/java:/s" -w /s maven:3-eclipse-temurin-25 sh -c 'mvn -q -Dmaven.repo.local=/m2 -f pos-library install && mvn -q -Dmaven.repo.local=/m2 -f sample-pos package'
cp build/java/pos-library/target/warehouse-sync-0.1.0.jar build/java/sample-pos/target/sample-pos.jar build/
ls -l build/*.jar ../dist
