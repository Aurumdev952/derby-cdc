#!/bin/sh
# Builds the agent, the library JAR that carries it, and the sample POS. Needs only Docker.
#   ./build.sh agents   the Windows and Linux agents for this computer's processor (x86_64 or aarch64)
#   ./build.sh java     the JARs, from the four agents in ../dist
# Run "agents" on one computer of each kind, and copy the results into ../dist before "java".
# Microsoft's toolchain is used for Windows (cargo-xwin downloads it, which accepts its licence): programs built with
# Debian's MinGW crashed at start on Windows Server 2022.
# Results: ../dist/derbycdc-{windows,linux}-<processor>, build/warehouse-sync-0.1.0.jar, build/sample-pos.jar
set -eu
cd "$(dirname "$0")"
CACHE=${CACHE:-$PWD/build/cache}
A=$(uname -m)
XC=clang-cl; [ "$A" = aarch64 ] && XC=clang # the TLS library's ARM code is not written for clang-cl
mkdir -p build ../dist "$CACHE/cargo" "$CACHE/target" "$CACHE/m2" "$CACHE/xwin"
run() { docker run --rm -u "$(id -u):$(id -g)" "$@"; }
agents() {
docker build -q -t derbycdc-cross - <<D
FROM rust:1-bookworm
RUN apt-get update -qq && apt-get install -yqq clang lld llvm musl-tools >/dev/null && rustup target add $A-pc-windows-msvc $A-unknown-linux-musl && cargo install --locked -q cargo-xwin
D
cargo() { run -e HOME=/tmp -e XWIN_ACCEPT_LICENSE=1 -e XWIN_ARCH="$A" -e XWIN_CROSS_COMPILER=$XC -e XWIN_CACHE_DIR=/x -v "$CACHE/xwin:/x" -e CARGO_HOME=/c -e CARGO_TARGET_DIR="/t/$1" -e RUSTFLAGS="$3" -v "$CACHE/cargo:/c" -v "$CACHE/target:/t" -v "$PWD/../agent:/s" -w /s derbycdc-cross cargo $4 build --release --locked --target "$2"; }
run -e CARGO_HOME=/c -v "$CACHE/cargo:/c" -v "$PWD/../agent:/s" -w /s derbycdc-cross cargo fetch -q --locked
cargo msvc $A-pc-windows-msvc -Ctarget-feature=+crt-static xwin & win=$!
cargo lin $A-unknown-linux-musl "" "" & lin=$!
wait $win; wait $lin
cp "$CACHE/target/msvc/$A-pc-windows-msvc/release/derbycdc.exe" "../dist/derbycdc-windows-$A.exe"
cp "$CACHE/target/lin/$A-unknown-linux-musl/release/derbycdc" "../dist/derbycdc-linux-$A"
}
java() {
rm -rf build/java && mkdir build/java && cp -r pos-library sample-pos build/java/
mkdir -p build/java/pos-library/src/main/resources/derbycdc && cp ../dist/derbycdc-windows-x86_64.exe ../dist/derbycdc-windows-aarch64.exe ../dist/derbycdc-linux-x86_64 ../dist/derbycdc-linux-aarch64 build/java/pos-library/src/main/resources/derbycdc/
run -e HOME=/tmp -v "$CACHE/m2:/m2" -v "$PWD/build/java:/s" -w /s maven:3-eclipse-temurin-25 sh -c 'mvn -q -Dmaven.repo.local=/m2 -f pos-library install && mvn -q -Dmaven.repo.local=/m2 -f sample-pos package'
cp build/java/pos-library/target/warehouse-sync-0.1.0.jar build/java/sample-pos/target/sample-pos.jar build/
ls -l build/*.jar ../dist
}
case "${1:-}" in agents | java) "$1" ;; *) sed -n 2,5p "$0"; exit 2 ;; esac
