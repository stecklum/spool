#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 || ! $1 =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$ ]]; then
    echo "Usage: $0 <version> <candidate-directory>" >&2
    exit 2
fi

version=$1
candidates=$2
repository=stecklum/spool
image="docker.io/$repository"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

token=$(curl --silent --show-error --fail --max-time 30 --get https://auth.docker.io/token \
    --data-urlencode 'service=registry.docker.io' --data-urlencode "scope=repository:$repository:pull" |
    jq -er '.token')

# Use the anonymous pull API so the same checks also prove public visibility.
get_manifest() {
    local status
    status=$(curl --silent --show-error --max-time 30 --output "$scratch/manifest" \
        --write-out '%{http_code}' --header "Authorization: Bearer $token" \
        --header 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
        "https://registry-1.docker.io/v2/$repository/manifests/$1") || exit 1
    case "$status" in
        200) return 0 ;;
        404) return 1 ;;
        *) printf 'Docker Hub returned HTTP %s for %s\n' "$status" "$1" >&2; exit 1 ;;
    esac
}

manifest_digest() {
    printf 'sha256:%s\n' "$(sha256sum "$scratch/manifest" | cut -d ' ' -f 1)"
}

verify_index() {
    jq -e --arg amd64 "$amd64_digest" --arg arm64 "$arm64_digest" '
        (.manifests | length) == 2 and
        any(.manifests[]; .platform.os == "linux" and .platform.architecture == "amd64" and .digest == $amd64) and
        any(.manifests[]; .platform.os == "linux" and .platform.architecture == "arm64" and .digest == $arm64)
    ' "$scratch/manifest" >/dev/null
}

for arch in amd64 arm64; do
    candidate="$candidates/candidate-$arch"
    expected=$(sed -n 's/^image_id=//p' "$candidate/release.txt")
    [[ $expected =~ ^sha256:[0-9a-f]{64}$ ]]
    tag="$version-$arch"
    if ! get_manifest "$tag"; then
        docker load --input "$candidate/spool-image.tar.gz" >&2
        test "$(docker image inspect "spool:$version" --format '{{.Id}} {{.Os}}/{{.Architecture}}')" = "$expected linux/$arch"
        docker tag "spool:$version" "$image:$tag"
        docker push "$image:$tag" >&2
        get_manifest "$tag"
    fi
    if ! jq -e --arg expected "$expected" '.config.digest == $expected' "$scratch/manifest" >/dev/null; then
        echo "Docker Hub tag $tag points to different image content" >&2
        exit 1
    fi
    if [[ $arch == amd64 ]]; then
        amd64_digest=$(manifest_digest)
    else
        arm64_digest=$(manifest_digest)
    fi
done

if ! get_manifest "$version"; then
    docker buildx imagetools create --tag "$image:$version" \
        "$image@$amd64_digest" "$image@$arm64_digest" >&2
    get_manifest "$version"
fi
if ! verify_index; then
    echo "Docker Hub tag $version points to a different or incomplete image index" >&2
    exit 1
fi
manifest_digest
