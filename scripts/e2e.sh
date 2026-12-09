#!/usr/bin/env bash
# Drives the echo example through a real Bowire host, the way an operator
# and the workbench's UI do, over one transport:
#
#   scripts/e2e.sh stdio <echo-binary>   the host spawns the sidecar
#   scripts/e2e.sh http  <echo-binary>   the sidecar runs on its own and the
#                                        manifest points the host at it
#
# Both install the example the way an operator does, as a sidecar zip, and
# run the same checks: one contract, two wires. The binary for http needs
# the http feature (cargo build --release --features http --example echo).
#
# Talks to the workbench over bowire.invoke.v1 (Bowire 2.14 or later): the
# transcoded /api/v1/invoke routes and the channel's WebSocket.
#
# Needs `bowire` (the Bowire CLI), curl, jq and Python (for the zip and the
# WebSocket client scripts/ws-channel.py; set PYTHON if it is not
# `python3`) on PATH. Every wait is on a signal: a line the sidecar or the
# host prints once it accepts connections, a stream request returning when
# the host ends the stream, and the channel's WebSocket closing when the
# host is done.

set -euo pipefail

transport=$1
bin=$2
id=echo-rs
target="$id@http://localhost:1"
work=$(mktemp -d)
plugins="$work/plugins"
here=$(cd "$(dirname "$0")/.." && pwd)
sidecar=

# Waits for the first line of $1 matching $2 and prints it.
await_line() {
  timeout 60 grep -m1 "$2" <(tail -n +1 -f "$1")
}

stop_all() {
  [ -n "${host:-}" ] && kill "$host" 2>/dev/null || true
  [ -n "$sidecar" ] && kill "$sidecar" 2>/dev/null || true
  echo "--- host log"; cat "$work/host.log" 2>/dev/null || true
  echo "--- sidecar log"; cat "$work/sidecar.log" 2>/dev/null || true
}
trap stop_all EXIT

echo "== package the example as a $transport sidecar"
mkdir -p "$work/stage"
case "$transport" in
  stdio)
    cp "$bin" "$work/stage/"
    cp "$here/examples/echo/sidecar.json" "$work/stage/"
    ;;
  http)
    # The host does not own an http sidecar: start it here, on a port the
    # OS picks, and read the port off the line it prints once it listens.
    "$bin" --http 127.0.0.1:0 > "$work/sidecar.log" 2>&1 &
    sidecar=$!
    endpoint=$(await_line "$work/sidecar.log" "listening on" | grep -o 'http://[^ ]*')
    echo "sidecar at $endpoint"
    jq --arg url "$endpoint" 'del(.executable, .envPrefix, .shutdownTimeoutMs)
        | .packageId += ".Http" | .transport = "http" | .url = $url' \
      "$here/examples/echo/sidecar.json" > "$work/stage/sidecar.json"
    ;;
  *)
    echo "transport must be stdio or http, not '$transport'" >&2
    exit 2
    ;;
esac
cat "$work/stage/sidecar.json"
(cd "$work/stage" && "${PYTHON:-python3}" -m zipfile -c "$work/echo-rs.zip" ./*)
bowire --plugin-dir "$plugins" plugin install --file "$work/echo-rs.zip"
bowire --plugin-dir "$plugins" plugin list --verbose

echo "== discover through the CLI"
out=$(bowire --plugin-dir "$plugins" discover --url "$target")
echo "$out"
echo "$out" | grep -q "DemoService"

echo "== start the workbench"
bowire --plugin-dir "$plugins" --no-browser --port 0 > "$work/host.log" 2>&1 &
host=$!
banner=$(await_line "$work/host.log" "Bowire is running at")
url=$(echo "$banner" | grep -o 'http://[^ ]*' | sed 's:/*$::')
echo "host at $url"
mkdir -p "$work/ws"
# The host reads this path itself; under Git Bash on Windows it needs the
# Windows form of the MSYS one.
ws=$(cygpath -m "$work/ws" 2>/dev/null || echo "$work/ws")
q="workspaceId=e2e&storageRoot=$ws&serverUrl=$target"
# The workspace stays in the query; the call itself is the JSON body.
wq="workspaceId=e2e&storageRoot=$ws"

# The body of an InvokeRequest for $1 with the one JSON message $2.
call() {
  jq -nc --arg target "$target" --arg id "$id" --arg method "$1" --arg message "$2" \
    '{serverUrl: $target, protocol: $id, service: "DemoService", method: $method, messages: [$message]}'
}

# Settings end to end: the declaration reaches the Settings dialog's
# endpoint with the options a select needs, and a value set in a workspace
# reaches the plugin on the next call, then falls back to the default once
# cleared. The CLI has no workspace, so this goes through the workbench.
echo "== settings"
curl -sf "$url/api/protocols?$q" | jq -e '.[] | select(.id == "echo-rs") | .settings[] | select(.key == "transform")
           | .type == "select" and ([.options[].value] == ["none","upper","lower"])'

# Asserts that Echo of {"message":"hi"} comes back as {"echoed": $1}.
echo_hi() {
  curl -sf -X POST "$url/api/v1/invoke?$wq" -H 'content-type: application/json' \
    -d "$(call Echo '{"message":"hi"}')" \
    | jq -e --argjson want "$1" '.response | fromjson | .echoed == $want'
}
echo_hi '{"message":"hi"}'
curl -sf -X PUT "$url/api/plugins/settings/echo-rs/transform?$q" \
  -H 'content-type: application/json' -d '{"value":"upper"}' > /dev/null
echo_hi '{"MESSAGE":"HI"}'
curl -sf -X PUT "$url/api/plugins/settings/echo-rs/transform?$q" \
  -H 'content-type: application/json' -d '{"value":null}' > /dev/null
echo_hi '{"message":"hi"}'

# A server stream: InvokeStream, which runs the host's invokeStream. Over
# http its frames reach the host as $/stream/data on the sidecar's SSE
# stream, and $/stream/end is what ends this request. The answer is one JSON
# object per line: the trace id, then the frames; a clean stream just ends,
# a failed one ends with a google.rpc.Status line (an object with a code).
echo "== server stream"
curl -sfN -X POST "$url/api/v1/invoke:stream?$wq" -H 'content-type: application/json' \
  -d "$(call Count '{"message":"hi"}')" > "$work/stream.txt"
cat "$work/stream.txt"
jq -s -e '(.[0].traceId | type == "string")
  and all(.[]; has("code") | not)
  and ([.[] | select(.frame) | .frame.data | fromjson]
       | [.[].n] == [1,2,3] and all(.echoed.message == "hi"))' "$work/stream.txt"

# A duplex method. The CLI has no duplex mode (`bowire call --stream`
# drives invokeStream, not openChannel), so this goes through the
# workbench's channel WebSocket exactly as the browser UI does: open, send
# twice, half-close, read until the host closes. `done` and close code 1000
# are the host having received `$/channel/closed`. curl cannot hold a
# WebSocket portably, hence scripts/ws-channel.py.
echo "== duplex channel"
open=$(jq -nc --argjson call "$(call Chat '{}')" '{open: {call: ($call | del(.messages)), methodType: "Duplex"}}')
"${PYTHON:-python3}" "$here/scripts/ws-channel.py" "${url/#http/ws}/api/v1/channel" "$open" \
  '{"send":"{\"message\":\"one\"}"}' '{"send":"{\"message\":\"two\"}"}' '{"close":true}' \
  > "$work/channel.txt"
cat "$work/channel.txt"
jq -s -e '(.[0].opened.serverStreaming == true)
  and ([.[] | select(.sent) | .sent.sequence] == [1,2])
  and ([.[] | select(.frame) | .frame.data | fromjson | .echoed.message] == ["one","two"])
  and (.[-2].done.sentCount == 2)
  and (.[-1].closeCode == 1000)' "$work/channel.txt"

# The hand-entry form the example declares (Kuestenlogik/Bowire#1003). A
# host before 2.11 has no ManualEntry service (404): a note, not a failure,
# until the released tool is 2.11.
echo "== hand-entry form"
status=$(curl -s -o "$work/forms.json" -w '%{http_code}' "$url/api/v1/manual-entry-forms?pageSize=200")
if [ "$status" = "404" ]; then
  echo "skipped, this host predates Bowire 2.11"
else
  jq -e '.forms[] | select(.protocol == "echo-rs")
         | [.callKinds[] | "\(.id):\(.methodType)"] == ["echo:Unary","count:ServerStreaming","chat:Duplex"]' "$work/forms.json"
fi

# An http sidecar is not the host's to stop, so it has to stop when told to,
# while the host still holds its SSE stream open. `wait` returns the
# sidecar's exit code: 0 is a clean shutdown.
if [ -n "$sidecar" ]; then
  echo "== stop the http sidecar, host still connected"
  kill -TERM "$sidecar"
  wait "$sidecar"
  sidecar=
fi

kill "$host"
wait "$host" 2>/dev/null || true
host=

trap - EXIT
echo "== all $transport checks passed"
