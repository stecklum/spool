#!/usr/bin/env bash
set -euo pipefail

image=${1:?Usage: container-smoke.sh IMAGE}
work=$(mktemp -d)
container="spool-smoke-${work##*.}"
volume="$container-data"
poll_pid=

cleanup() {
  if [[ -n "$poll_pid" ]]; then
    kill "$poll_pid" 2>/dev/null || true
    wait "$poll_pid" 2>/dev/null || true
  fi
  docker rm -f "$container" >/dev/null 2>&1 || true
  docker volume rm "$volume" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

token=$(openssl rand -hex 32)
printf '%s\r\n' "$token" > "$work/bootstrap"
chmod 0444 "$work/bootstrap"
docker volume create "$volume" >/dev/null

start() {
  docker run -d --name "$container" --read-only --cap-drop ALL \
    --security-opt no-new-privileges --tmpfs /tmp:rw,nosuid,nodev,noexec,mode=1777 \
    --stop-timeout 60 --publish 127.0.0.1::3000 \
    --mount "type=volume,source=$volume,target=/var/lib/spool" \
    --mount "type=bind,source=$work/bootstrap,target=/run/secrets/spool_bootstrap,readonly" \
    --env SPOOL_API_TOKEN_FILE=/run/secrets/spool_bootstrap \
    --env SPOOL_BIND_ADDR=0.0.0.0:3000 --env SPOOL_ALLOW_REMOTE_BIND=1 \
    --env "SPOOL_TELEMETRY=$1" --env OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1 \
    "$image" >/dev/null
  url="http://$(docker port "$container" 3000/tcp)"
  for ((attempt = 0; attempt < 60; attempt++)); do
    if curl --noproxy '*' --silent --fail --max-time 1 "$url/readyz" >/dev/null; then
      return
    fi
    if [[ "$(docker inspect --format '{{.State.Running}}' "$container")" != true ]]; then
      break
    fi
    sleep 0.5
  done
  docker logs "$container" >&2
  return 1
}

post() {
  local route=$1 payload=$2 expected=$3 status
  status=$(curl --noproxy '*' --silent --show-error --max-time 55 \
    --header "Authorization: Bearer $token" --header 'Content-Type: application/json' \
    --data "$payload" --output "$work/response" --write-out '%{http_code}' "$url$route")
  if [[ "$status" != "$expected" ]]; then
    printf 'POST %s returned %s, expected %s\n' "$route" "$status" "$expected" >&2
    return 1
  fi
}

stop() {
  local start_time=$SECONDS elapsed exit_status
  docker stop --timeout 60 "$container" >/dev/null
  elapsed=$((SECONDS - start_time))
  exit_status=$(docker inspect --format '{{.State.ExitCode}}' "$container")
  printf 'SIGTERM: exit=%s, stop=%ss\n' "$exit_status" "$elapsed"
  [[ "$exit_status" == 0 && "$elapsed" -lt 60 ]]
}

start otlp
docker exec "$container" sh -ec '
  test "$(id -u):$(id -g)" = "10001:10001"
  test -r /run/secrets/spool_bootstrap
  test -w /var/lib/spool
  test ! -w /
  test -s /etc/ssl/certs/ca-certificates.crt
  curl -fsS --max-time 3 http://127.0.0.1:3000/livez >/dev/null
'
echo 'Unprivileged container, mounted secret, writable data and health checks passed.'

namespace=/v1/namespaces/smoke
post /v1/namespaces '{"name":"smoke"}' 201
post "$namespace/queues" '{"name":"jobs"}' 201
post "$namespace/queues" '{"name":"idle"}' 201
publication='{"target":{"kind":"queue","name":"jobs"},"subject":"smoke.test","contentType":"text/plain","payloadBase64":"U1BPT0w=","deduplicationKey":"restart-test"}'
post "$namespace/publish" "$publication" 201
message_id=$(jq -er 'select(.outcome == "created") | .messageId' "$work/response")
curl --noproxy '*' --silent --fail --max-time 5 "$url/readyz" >/dev/null
echo 'Readiness and Publish succeeded with the collector unreachable.'

curl --noproxy '*' --silent --show-error --fail --max-time 55 \
  --header "Authorization: Bearer $token" --header 'Content-Type: application/json' \
  --data '{"target":{"kind":"queue","name":"idle"},"waitMs":30000}' \
  "$url$namespace/receive" > "$work/long-poll" &
poll_pid=$!
sleep 1
kill -0 "$poll_pid"
stop
wait "$poll_pid"
poll_pid=
jq -e '.deliveries == []' "$work/long-poll" >/dev/null
echo 'The in-flight long poll returned an empty JSON batch during shutdown.'
docker rm "$container" >/dev/null

start off
docker logs "$container" 2>&1 | grep 'broker listening' >/dev/null
post "$namespace/publish" "$publication" 200
jq -e --arg id "$message_id" '.outcome == "existing" and .messageId == $id' "$work/response" >/dev/null
post "$namespace/receive" '{"target":{"kind":"queue","name":"jobs"},"waitMs":0}' 200
delivery_id=$(jq -er --arg id "$message_id" '.deliveries | select(length == 1) | .[0] | select(.message.messageId == $id) | .deliveryId' "$work/response")
settlement=$(jq -ec '{leaseToken: .deliveries[0].lease.token}' "$work/response")
post "$namespace/deliveries/$delivery_id/complete" "$settlement" 204
echo 'Recreation preserved the pending delivery and its deduplication receipt. Local logs were active with telemetry off.'
stop
