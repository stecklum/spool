#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 || ! $2 =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?$ ]]; then
    echo "Usage: $0 <local-package-directory> <package-version>" >&2
    exit 2
fi

probe_dir=$(cd -- "$(dirname -- "$0")" && pwd)
repository=$(cd -- "$probe_dir/../../.." && pwd)
package_version=$2
package_name="Spool.Client.$package_version.nupkg"
package_file="$1/$package_name"
if [[ ! -f $package_file ]]; then
    echo "Missing local package $package_file" >&2
    exit 2
fi

scratch=$(mktemp -d /tmp/spool-package-probe.XXXXXXXX)
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/feed"
cp -- "$package_file" "$scratch/feed/$package_name"
cp -- "$probe_dir/Spool.PackageProbe.csproj" "$probe_dir/Program.cs" "$scratch/"
export NUGET_PACKAGES="$scratch/packages"
export NUGET_HTTP_CACHE_PATH="$scratch/http-cache"

cat >"$scratch/NuGet.Config" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local" value="$scratch/feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="local">
      <package pattern="Spool.Client" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
EOF

cd -- "$repository"
project="$scratch/Spool.PackageProbe.csproj"
dotnet restore "$project" --configfile "$scratch/NuGet.Config" -p:SpoolPackageVersion="$package_version"
cached_name=${package_name,,}
if ! cmp -s "$scratch/feed/$package_name" "$NUGET_PACKAGES/spool.client/${package_version,,}/$cached_name"; then
    echo "Restored package bytes differ from the local artifact" >&2
    exit 1
fi
printf 'Restored %s with SHA-256 ' "$package_name"
sha256sum "$scratch/feed/$package_name" | cut -d ' ' -f 1

dotnet run --project "$project" --configuration Release --no-restore -p:SpoolPackageVersion="$package_version"
