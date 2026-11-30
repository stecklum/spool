#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 ]]; then
    echo "Usage: $0 <image> <local-package-directory|--nuget-org> <package-version>" >&2
    exit 2
fi

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
volume="spool-package-smoke-${scratch##*.}"
container=
cleanup() {
    if [[ -n $container ]]; then
        docker rm --force "$container" >/dev/null 2>&1 || true
    fi
    docker volume rm "$volume" >/dev/null 2>&1 || true
    rm -rf -- "$scratch"
}
trap cleanup EXIT

token=$(openssl rand -hex 32)
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
    printf '::add-mask::%s\n' "$token"
fi
printf '%s\n' "$token" > "$scratch/bootstrap"
chmod 0444 "$scratch/bootstrap"
docker volume create "$volume" >/dev/null
container=$(docker run --detach --read-only --tmpfs /tmp \
    --cap-drop ALL --security-opt no-new-privileges --publish 127.0.0.1::3000 \
    --mount "type=bind,src=$scratch/bootstrap,dst=/run/secrets/spool_bootstrap,readonly" \
    --mount "type=volume,src=$volume,dst=/var/lib/spool" \
    --env SPOOL_ALLOW_REMOTE_BIND=1 --env SPOOL_BIND_ADDR=0.0.0.0:3000 \
    --env SPOOL_TELEMETRY=off --env SPOOL_API_TOKEN_FILE=/run/secrets/spool_bootstrap "$1")

address="http://$(docker port "$container" 3000/tcp)"
if ! curl --noproxy '*' --fail --silent --show-error --retry 30 --retry-all-errors --retry-delay 1 \
    --max-time 2 --retry-max-time 35 "$address/readyz" >/dev/null; then
    docker logs "$container"
    exit 1
fi

SPOOL_PACKAGE_PROBE_URL="$address" SPOOL_PACKAGE_PROBE_BOOTSTRAP_TOKEN="$token" \
    bash "$script_dir/../../sdk/dotnet/Spool.PackageProbe/run.sh" "$2" "$3"
docker stop --timeout 60 "$container" >/dev/null
test "$(docker inspect --format '{{.State.ExitCode}}' "$container")" = 0
docker cp "$container:/var/lib/spool/spool.db" "$scratch/spool.db"
test "$(sqlite3 -batch -bail -readonly "file:$scratch/spool.db?immutable=1" 'PRAGMA user_version;')" = 11
