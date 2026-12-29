#!/bin/sh
# install.sh <Derby database directory> [name]: install the agent as a service for one database. Derby keeps running.
# Run as root from the folder that holds this script and the derbycdc binary. Running it again upgrades the binary and keeps the config.
set -eu
die() { echo "install: $*" >&2; exit 1; }
[ $# -ge 1 ] || die "usage: install.sh <Derby database directory> [name]"
[ "$(id -u)" = 0 ] || die "run this as root"
DB=$(cd "$1" 2>/dev/null && pwd -P) || die "$1 is not a directory"
[ -f "$DB/service.properties" ] || die "$DB is not a Derby database (it has no service.properties)"
NAME=${2:-$(basename "$DB" | tr -c 'A-Za-z0-9\n' '-')}
HERE=$(cd "$(dirname "$0")" && pwd)
BIN=
for b in "$HERE/derbycdc" "$HERE/derbycdc-linux-$(uname -m)" "$HERE/../dist/derbycdc-linux-$(uname -m)"; do [ -f "$b" ] && BIN=$b && break; done
[ -n "$BIN" ] || die "no derbycdc binary for $(uname -m) next to this script"
# The agent runs as the database's owner: it can read every file, and may hard-link Derby's logs.
OWNER=$(stat -c %U "$DB/service.properties"); GROUP=$(stat -c %G "$DB/service.properties")
[ "$OWNER" != UNKNOWN ] || die "the owner of $DB has no account on this machine"
# Next to the database, because hard links only work inside one filesystem.
STATE="$(dirname "$DB")/.derbycdc-$NAME"
CONF=/etc/derbycdc/$NAME.toml
UNIT=derbycdc-$NAME

install -d -m 755 /etc/derbycdc /usr/local/bin
install -m 755 "$BIN" /usr/local/bin/derbycdc.new && mv /usr/local/bin/derbycdc.new /usr/local/bin/derbycdc
install -d -m 700 -o "$OWNER" -g "$GROUP" "$STATE"
if [ ! -f "$CONF" ]; then
    PORT=7432
    while grep -qs "listen.*:$PORT\"" /etc/derbycdc/*.toml; do PORT=$((PORT + 1)); done
    TOKEN=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
    (umask 077; cat > "$CONF" <<C
[derby]
path = "$DB"
state_dir = "$STATE"
# tables = ["APP.*"]        # default: every table
# exclude = ["APP.TMP_*"]

# For the Debezium connector and PeerDB. Listen on 0.0.0.0 to let other machines connect; the token protects it.
[server]
listen = "127.0.0.1:$PORT"
token = "$TOKEN"

# Direct delivery, without Kafka Connect or PeerDB. See examples/derbycdc.toml for all options.
# [[sink]]
# type = "postgres"
# url = "postgres://user:password@host:5432/db"
C
    )
    chown "$OWNER:$GROUP" "$CONF"
fi
if ! command -v systemctl >/dev/null || [ ! -d /run/systemd/system ]; then
    echo "Installed. This machine has no systemd; run as $OWNER: /usr/local/bin/derbycdc run $CONF"
    exit
fi
# No ProtectSystem=strict or ReadWritePaths here: they put the state directory on a mount of its own, where hard links fail.
cat > "/etc/systemd/system/$UNIT.service" <<C
[Unit]
Description=Change data capture for the Derby database $DB
After=network-online.target
Wants=network-online.target
RequiresMountsFor="$DB"
StartLimitIntervalSec=0

[Service]
User=$OWNER
Group=$GROUP
ExecStart=/usr/local/bin/derbycdc run $CONF
Restart=always
RestartSec=3
Nice=5
NoNewPrivileges=yes
ProtectSystem=full
ProtectKernelTunables=yes
ProtectControlGroups=yes
RestrictSUIDSGID=yes
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
C
systemctl daemon-reload
systemctl enable "$UNIT"
systemctl restart "$UNIT"
echo "Running as $UNIT. Config: $CONF  State: $STATE  Log: journalctl -u $UNIT"
