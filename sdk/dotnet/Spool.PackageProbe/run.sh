#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 || ! $2 =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?$ ]]; then
    echo "Usage: $0 <local-package-directory|--nuget-org> <package-version>" >&2
    exit 2
fi

probe_dir=$(cd -- "$(dirname -- "$0")" && pwd)
repository=$(cd -- "$probe_dir/../../.." && pwd)
package_version=$2
package_name="Spool.Client.$package_version.nupkg"
package_file=
scratch=$(mktemp -d /tmp/spool-package-probe.XXXXXXXX)
trap 'rm -rf -- "$scratch"' EXIT
cp -- "$probe_dir/Spool.PackageProbe.csproj" "$probe_dir/Program.cs" "$scratch/"
export NUGET_PACKAGES="$scratch/packages"
export NUGET_HTTP_CACHE_PATH="$scratch/http-cache"

if [[ $1 == --nuget-org ]]; then
    cat > "$scratch/NuGet.Config" <<'CONFIG'
<configuration>
  <packageSources>
    <clear />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
CONFIG
else
    package_file="$1/$package_name"
    if [[ ! -f $package_file ]]; then
        echo "Missing local package $package_file" >&2
        exit 2
    fi
    mkdir "$scratch/feed"
    cp -- "$package_file" "$scratch/feed/$package_name"
    package_file="$scratch/feed/$package_name"
    cat > "$scratch/NuGet.Config" <<CONFIG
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
CONFIG
fi

cd -- "$repository"
project="$scratch/Spool.PackageProbe.csproj"
dotnet restore "$project" --configfile "$scratch/NuGet.Config" -p:SpoolPackageVersion="$package_version"
cached_name=$(printf '%s' "$package_name" | tr '[:upper:]' '[:lower:]')
cached_version=$(printf '%s' "$package_version" | tr '[:upper:]' '[:lower:]')
restored="$NUGET_PACKAGES/spool.client/$cached_version/$cached_name"
if [[ -n $package_file ]] && ! cmp -s "$package_file" "$restored"; then
    echo "Restored package bytes differ from the local artifact" >&2
    exit 1
fi
printf 'Restored %s with SHA-256 ' "$package_name"
sha256sum "$restored" | cut -d ' ' -f 1

dotnet run --project "$project" --configuration Release --no-restore -p:SpoolPackageVersion="$package_version"
