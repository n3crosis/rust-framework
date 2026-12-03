#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Exercise the same multi-module bundle and Cap'n Proto template that Vorker loads.
stage=$(mktemp -d)
server_pid=
cleanup() {
    if [[ -n "$server_pid" ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -rf "$stage"
}
trap cleanup EXIT

wrangler deploy --dry-run --outdir "$stage/src"
sed -e 's/{{.UID}}/laravel/g' -e 's/{{.Entry}}/index.js/g' \
    -e 's/{{.HostName}}/127.0.0.1/g' -e 's/{{.Port}}/0/g' \
    vorker.capnp.tmpl > "$stage/workerd.capnp"

workerd serve "$stage/workerd.capnp" --control-fd=3 3>"$stage/port" &
server_pid=$!
for ((i=0; i<120; i++)); do
    kill -0 "$server_pid"
    [[ -s "$stage/port" ]] && break
    sleep 0.25
done
port=$(node -e 'const events = require("fs").readFileSync(process.argv[1], "utf8").trim().split("\n").map(JSON.parse); console.log(events.find(e => e.event === "listen" && e.socket === "laravel").port)' "$stage/port")
url="http://localhost:$port"
for name in Ada Kai; do
    status=$(curl -sS --noproxy '*' --max-time 20 -D "$stage/headers" -o "$stage/body" -w '%{http_code}' \
        --data-binary "$name payload" "$url/api/echo/$name")
    if [[ "$status" != 201 ]]; then
        echo "POST /api/echo/$name returned $status" >&2
        cat "$stage/body" >&2
        exit 1
    fi
    grep -iq '^x-handler: laravel' "$stage/headers"
    [[ "$(cat "$stage/body")" == "$name: $name payload" ]]
done
[[ "$(curl -sS --noproxy '*' --max-time 20 -o /dev/null -w '%{http_code}' "$url/missing")" == 404 ]]
echo "Two Laravel POST requests and the missing route passed."
