#!/usr/bin/env bash
# install_test.sh <work dir> <Derby classpath and test classes> <agent image>: installer in a clean Debian, the container image, and Postgres over TLS with a private authority
cd "$(dirname "$0")/.."; W=$1 CP=$2 IMG=$3; mkdir -p $W/data $W/tls; ok=1; N=derbycdc-t-inst; U=$(id -u):$(id -g)
say() { [ $1 = 0 ] && echo "PASS $2" || { echo "FAIL $2"; ok=0; }; }
printf 'create table t(id int primary key, v varchar(20))\ninsert into t values(1,%s),(2,%s)\nquit\n' "'one'" "'two'" | java -Dderby.stream.error.file=$W/derby.log -cp "$CP" Sql $W/data/db ';create=true' >/dev/null
docker run --rm --name $N-1 -v $PWD:/agent:ro -v $PWD/../dist:/dist:ro -v $W/data:/seed:ro debian:12-slim sh -c '
 useradd -m app; mkdir /srv/app; cp -r /seed/db /srv/app/db; chown -R app:app /srv/app; mkdir /k; cp /agent/install.sh /dist/derbycdc-linux-* /k
 /k/install.sh /nowhere && exit 9; /k/install.sh /srv/app/db || exit 1; T=$(sed -n "s/^token = //p" /etc/derbycdc/db.toml); /k/install.sh /srv/app/db >/dev/null; [ "$T" = "$(sed -n "s/^token = //p" /etc/derbycdc/db.toml)" ] || exit 2
 su app -c "/usr/local/bin/derbycdc run /etc/derbycdc/db.toml" 2>/tmp/log & sleep 2; cat /tmp/log; ls -la /srv/app /etc/derbycdc; grep -q "imaged 1 tables" /tmp/log && ls /srv/app/.derbycdc-db/wal | grep -q log' > $W/install.out 2>&1; say $? "installer in a clean Debian: refuses a wrong path, installs, keeps the token when repeated, agent follows as the database owner"
docker run --rm -u $U -v $W/data:/data:ro $IMG check /data/db > $W/image.out 2>&1; grep -q 'APP.T .* 2 rows' $W/image.out; say $? "container image as another user id, database mounted read-only"
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=test-authority -keyout $W/tls/ca.key -out $W/tls/ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout $W/tls/s.key -out $W/tls/s.csr 2>/dev/null; openssl x509 -req -in $W/tls/s.csr -CA $W/tls/ca.pem -CAkey $W/tls/ca.key -CAcreateserial -days 3 -extfile <(printf 'subjectAltName=DNS:localhost') -out $W/tls/s.pem 2>/dev/null
docker run -d --rm --name $N-pg -e POSTGRES_PASSWORD=cdc -p 127.0.0.1:55491:5432 -v $W/tls:/tls:ro postgres:17-alpine sh -c 'cp /tls/s.key /tls/s.pem /tmp; chown postgres /tmp/s.key; chmod 600 /tmp/s.key; printf "hostssl all all all scram-sha-256\nlocal all all trust\n" > /tmp/hba; exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/s.pem -c ssl_key_file=/tmp/s.key -c hba_file=/tmp/hba' >/dev/null
sleep 5; for c in "" "ca_file=\"$W/tls/ca.pem\""; do printf '[derby]\npath="%s"\nstate_dir="%s"\n[[sink]]\ntype="postgres"\nurl="postgres://postgres:cdc@localhost:55491/postgres?sslmode=require"\n%s\n' $W/data/db $W/state "$c" > $W/tls.toml; timeout 5 ${BIN:-target/release/derbycdc} run $W/tls.toml 2> $W/tls$([ -n "$c" ] && echo ca).log; done
grep -qi 'certificate' $W/tls.log && ! grep -q delivered $W/tls.log; say $? "TLS: an unknown authority is refused"
[ "$(docker exec $N-pg psql -U postgres -Atc 'select count(*) from "t"' 2>/dev/null || docker exec $N-pg psql -U postgres -Atc 'select count(*) from "T"')" = 2 ]; say $? "TLS: rows arrive with ca_file"
docker rm -f $N-pg >/dev/null; [ $ok = 1 ] && echo RESULT PASS || { echo RESULT FAIL; exit 1; }
