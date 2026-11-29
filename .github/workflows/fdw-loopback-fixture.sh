#!/usr/bin/env bash
set -euo pipefail
if (( $# < 2 )); then
    printf 'Usage: %s FIXTURE_SQL COMMAND [ARGS...]\n' "$0" >&2
    exit 64
fi
fixture=$(realpath "$1")
shift
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/bicdb-fdw-postgres.XXXXXX")
container=${work##*/}
trap 'docker rm -f "$container" >/dev/null 2>&1 || true; rm -rf -- "$work"' EXIT
server_image='postgres@sha256:a02db8cac496f15b094798a38254f14d6e00741f709360e5e00bb6668ea31636'
export BICDB_TEST_FDW_TLS_NAME=localhost BICDB_TEST_FDW_DATABASE=fdw_fixture BICDB_TEST_FDW_USER=fdw_fixture
export BICDB_TEST_FDW_PASSWORD=disposable-fdw-tls-scram-login
export BICDB_TEST_FDW_CA="$work/ca.pem"
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 -keyout "$work/ca.key" -out "$BICDB_TEST_FDW_CA" \
    -subj '/CN=BicDB disposable PostgreSQL test root' -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' > "$work/openssl.log" 2>&1
openssl req -new -newkey rsa:2048 -nodes -sha256 -keyout "$work/server.key" -out "$work/server.csr" \
    -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost' >> "$work/openssl.log" 2>&1
openssl x509 -req -sha256 -days 1 -in "$work/server.csr" -CA "$BICDB_TEST_FDW_CA" -CAkey "$work/ca.key" \
    -CAcreateserial -copy_extensions copy -out "$work/server.pem" >> "$work/openssl.log" 2>&1

docker run -d --name "$container" --memory 512m --cpus 1 -p '127.0.0.1::5432' \
    -e "POSTGRES_USER=$BICDB_TEST_FDW_USER" -e "POSTGRES_PASSWORD=$BICDB_TEST_FDW_PASSWORD" \
    -e "POSTGRES_DB=$BICDB_TEST_FDW_DATABASE" -e POSTGRES_HOST_AUTH_METHOD=scram-sha-256 \
    "$server_image" > "$work/container"
BICDB_TEST_FDW_ADDRESS=$(docker port "$container" 5432/tcp)
[[ $BICDB_TEST_FDW_ADDRESS =~ ^127\.0\.0\.1:[0-9]+$ ]]
export BICDB_TEST_FDW_ADDRESS
port=${BICDB_TEST_FDW_ADDRESS##*:}
probe=(docker exec "$container" psql -XAtqw -U "$BICDB_TEST_FDW_USER" -d "$BICDB_TEST_FDW_DATABASE" -v ON_ERROR_STOP=1)
for _ in $(seq 1 45); do
    if [[ $("${probe[@]}" -c 'SHOW server_version_num' 2>/dev/null) == 180004 ]]; then break; fi
    sleep 1
done
test "$("${probe[@]}" -c 'SHOW server_version_num')" = 180004
test "$("${probe[@]}" -c 'SELECT rolpassword LIKE '\''SCRAM-SHA-256$%'\'' FROM pg_authid WHERE rolname = current_user')" = t

docker cp "$work/server.pem" "$container:/tmp/bicdb-fdw-server.pem"
docker cp "$work/server.key" "$container:/tmp/bicdb-fdw-server.key"
docker exec -u 0 "$container" sh -eu -c '
    cp /tmp/bicdb-fdw-server.pem "$PGDATA/server.crt"
    cp /tmp/bicdb-fdw-server.key "$PGDATA/server.key"
    chown postgres:postgres "$PGDATA/server.crt" "$PGDATA/server.key"
    chmod 0600 "$PGDATA/server.key"
    printf "%s\n" "local all all trust" "hostssl all all 0.0.0.0/0 scram-sha-256" > "$PGDATA/pg_hba.conf"
    chown postgres:postgres "$PGDATA/pg_hba.conf"
'
"${probe[@]}" -c 'ALTER SYSTEM SET ssl = on'
test "$("${probe[@]}" -c 'SELECT pg_reload_conf()')" = t
docker exec -i "$container" psql -Xq -U "$BICDB_TEST_FDW_USER" -d "$BICDB_TEST_FDW_DATABASE" \
    -v ON_ERROR_STOP=1 -f - < "$fixture"

# Keep the listener loopback-only. Pass only disposable credentials to the test.
for _ in $(seq 1 45); do
    ssl=$(PGPASSWORD="$BICDB_TEST_FDW_PASSWORD" PGSSLMODE=verify-full PGSSLROOTCERT="$BICDB_TEST_FDW_CA" \
        psql -XAtqw -h "$BICDB_TEST_FDW_TLS_NAME" -p "$port" -U "$BICDB_TEST_FDW_USER" \
        -d "$BICDB_TEST_FDW_DATABASE" -c 'SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()' 2>/dev/null || true)
    if [[ $ssl == t ]]; then break; fi
    sleep 1
done
test "$ssl" = t
"$@"
