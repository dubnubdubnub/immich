#!/usr/bin/env bash
# Fork-only (dubnubdubnub/immich s3): a throwaway single-node Garage for the S3 integration test, no Docker needed.
#
#   server/test/s3/garage.sh start   # prints the IMMICH_TEST_S3_* exports
#   server/test/s3/garage.sh stop
#
# Needs the `garage` binary on PATH (macOS: `brew install garage`; elsewhere: a release binary from
# https://garagehq.deuxfleurs.fr/download/). Listens on 127.0.0.1:3900 (S3) and 3901 (RPC); state lives in
# ${GARAGE_TEST_DIR:-/tmp/immich-garage-test} and is wiped on start and stop.
set -euo pipefail

DIR="${GARAGE_TEST_DIR:-/tmp/immich-garage-test}"
CONFIG="$DIR/garage.toml"
PIDFILE="$DIR/garage.pid"
BUCKET=immich-test
# fixed test-only credentials (Garage key ids are GK + 24 hex chars, secrets 64 hex chars)
KEY_ID=GK0123456789abcdef01234567
SECRET=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

stop() {
  if [[ -f "$PIDFILE" ]]; then
    kill "$(cat "$PIDFILE")" 2>/dev/null || true
    sleep 1
  fi
  rm -rf "$DIR"
}

start() {
  command -v garage >/dev/null || { echo "garage not found on PATH" >&2; exit 1; }
  stop
  mkdir -p "$DIR/meta" "$DIR/data"
  chmod 700 "$DIR"
  cat >"$CONFIG" <<EOF
metadata_dir = "$DIR/meta"
data_dir = "$DIR/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "127.0.0.1:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "$(openssl rand -hex 32)"

[s3_api]
s3_region = "garage"
api_bind_addr = "127.0.0.1:3900"
root_domain = ".s3.garage.localhost"
EOF
  chmod 600 "$CONFIG"

  garage -c "$CONFIG" server >"$DIR/garage.log" 2>&1 &
  echo $! >"$PIDFILE"

  for _ in $(seq 1 50); do
    garage -c "$CONFIG" status >/dev/null 2>&1 && break
    sleep 0.2
  done

  local node
  node=$(garage -c "$CONFIG" node id -q 2>/dev/null | cut -d@ -f1)
  garage -c "$CONFIG" layout assign -z dc1 -c 1G "$node" >/dev/null
  garage -c "$CONFIG" layout apply --version 1 >/dev/null
  garage -c "$CONFIG" key import --yes -n immich-test "$KEY_ID" "$SECRET" >/dev/null
  garage -c "$CONFIG" bucket create "$BUCKET" >/dev/null
  garage -c "$CONFIG" bucket allow --read --write --owner "$BUCKET" --key immich-test >/dev/null

  cat <<EOF
export IMMICH_TEST_S3_ENDPOINT=http://127.0.0.1:3900
export IMMICH_TEST_S3_REGION=garage
export IMMICH_TEST_S3_BUCKET=$BUCKET
export IMMICH_TEST_S3_ACCESS_KEY_ID=$KEY_ID
export IMMICH_TEST_S3_SECRET_ACCESS_KEY=$SECRET
EOF
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  *) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
