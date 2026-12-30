#!/usr/bin/env bash
# Source from the checkout on a fresh ubuntu-24.04 GitHub-hosted runner.
set +x
set -euo pipefail
: "${RUNNER_TEMP:?Missing runner workspace}"
export MODE="${MODE:-bench}" USE_MINIO="${USE_MINIO:-1}"
export JAVA_HOME="${JAVA_HOME_21_X64:-/usr/lib/jvm/java-21-openjdk-amd64}"
export PATH="$JAVA_HOME/bin:/usr/lib/postgresql/16/bin:$PATH"
export JVM_HEAP_SIZE=1g
bench_home="$(mktemp -d "$RUNNER_TEMP/rw-env.XXXXXXXX")"
export CONNECTOR_LIBS_PATH="$bench_home/libs"
export RW_BIN="$RUNNER_TEMP/binary/risingwave"
release_url=https://github.com/risingwavelabs/risingwave/releases/download/v3.1.0
if [[ "$MODE" == smoke ]]; then
    export RW_BIN="$bench_home/risingwave"
    asset=risingwave-v3.1.0-x86_64-unknown-linux-all-in-one.tar.gz
else
    asset=risingwave-connector-v3.1.0.tar.gz
fi

if ! curl -fsSL --retry 3 --connect-timeout 20 --max-time 300 -o "$bench_home/rw.tar.gz" "$release_url/$asset" ||
   ! tar -xzf "$bench_home/rw.tar.gz" -C "$bench_home"; then
    echo 'Using connector artifacts from the official v3.1.0 image.'
    cid="$(docker create risingwavelabs/risingwave:v3.1.0)"
    mkdir -p "$CONNECTOR_LIBS_PATH"
    docker cp "$cid:/risingwave/bin/connector-node/libs/." "$CONNECTOR_LIBS_PATH"
    if [[ "$MODE" == smoke ]]; then
        docker cp "$cid:/risingwave/bin/risingwave" "$RW_BIN"
    fi
    docker rm "$cid" >/dev/null
fi
if [[ "$MODE" == smoke && ! -f "$RW_BIN" ]]; then
    RW_BIN="$(find "$bench_home" -name risingwave -type f -print -quit)"
fi
if [[ ! -d "$CONNECTOR_LIBS_PATH" ]]; then
    CONNECTOR_LIBS_PATH="$(find "$bench_home" -name libs -type d -print -quit)"
fi
echo "Using $RW_BIN and $CONNECTOR_LIBS_PATH"
test -f "$RW_BIN"
chmod +x "$RW_BIN"
test -d "$CONNECTOR_LIBS_PATH"
ls "$CONNECTOR_LIBS_PATH" | grep -Ei 'risingwave|source-cdc|debezium-connector-postgres' || true
if [[ ! -x /usr/lib/postgresql/16/bin/initdb || ! -x "$JAVA_HOME/bin/java" ]] ||
   ldd "$RW_BIN" | grep 'not found'; then
    sudo apt-get -o Acquire::Retries=3 update -qq
    sudo apt-get -o Acquire::Retries=3 install -y --no-install-recommends postgresql-16 openjdk-21-jdk-headless libsasl2-2 libblas3 liblapack3 libomp-dev libzstd1 libprotobuf-dev
fi
"$JAVA_HOME/bin/java" -version
"$RW_BIN" --version
packages=(psycopg2-binary)
if [[ "$USE_MINIO" == 1 ]]; then packages+=(boto3); fi
python3 -m pip install --disable-pip-version-check --quiet --target "$bench_home/python" "${packages[@]}"
export PYTHONPATH="$bench_home/python${PYTHONPATH:+:$PYTHONPATH}"
export PGDATA="$bench_home/pgdata"
PGPASSWORD="$(openssl rand -hex 16)"
export PGPASSWORD
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then echo "::add-mask::$PGPASSWORD"; fi
initdb -D "$PGDATA" --no-locale --encoding=UTF8 -U postgres --auth-local=trust --auth-host=scram-sha-256 --pwfile=<(printf '%s\n' "$PGPASSWORD") >"$bench_home/initdb.log"
cat >>"$PGDATA/postgresql.conf" <<SQL
listen_addresses = '127.0.0.1'
port = 55432
unix_socket_directories = '$bench_home'
wal_level = logical
max_replication_slots = 32
max_wal_senders = 32
track_commit_timestamp = on
SQL
pg_ctl -D "$PGDATA" -l "$bench_home/postgres.log" -w start
psql -h 127.0.0.1 -p 55432 -U postgres -d postgres -Atc 'show wal_level; show track_commit_timestamp;'

if [[ "$USE_MINIO" == 1 ]]; then
    MINIO_ROOT_USER="rw$(openssl rand -hex 6)"
    MINIO_ROOT_PASSWORD="$(openssl rand -hex 16)"
    export MINIO_ROOT_USER MINIO_ROOT_PASSWORD
    if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
        echo "::add-mask::$MINIO_ROOT_USER"
        echo "::add-mask::$MINIO_ROOT_PASSWORD"
    fi
    minio_tag=RELEASE.2025-09-07T16-13-09Z
    minio_image="quay.io/minio/minio:$minio_tag"
    if ! docker pull -q "$minio_image"; then minio_image="minio/minio:$minio_tag"; fi
    docker run -d --rm --name rw-bench-minio -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
        -p 127.0.0.1:9000:9000 "$minio_image" server /data >/dev/null
    curl -fsS --retry 25 --retry-connrefused --retry-delay 1 --max-time 5 http://127.0.0.1:9000/minio/health/ready >/dev/null
    python3 - <<'PY'
import os
import boto3
s3 = boto3.client('s3', endpoint_url='http://127.0.0.1:9000', region_name='us-east-1',
                  aws_access_key_id=os.environ['MINIO_ROOT_USER'],
                  aws_secret_access_key=os.environ['MINIO_ROOT_PASSWORD'])
s3.create_bucket(Bucket='bench')
s3.head_bucket(Bucket='bench')
PY
    export RW_STATE_STORE="hummock+minio://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@127.0.0.1:9000/bench"
    export RW_DATA_DIRECTORY=hummock_001
    unset MINIO_ROOT_USER MINIO_ROOT_PASSWORD
else
    unset RW_STATE_STORE RW_DATA_DIRECTORY
fi
echo "PostgreSQL and connector dependencies ready (mode=$MODE, MinIO=$USE_MINIO)."
