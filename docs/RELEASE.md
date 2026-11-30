# Release and artifact verification

Broker and SDK versions match the release tag. The first public version is `1.0.0-rc.1`. Its broker serves HTTP API `/v1` and supports SQLite schema 11. [Upgrade and restore](UPGRADE.md)

| Artifact | Installation |
| --- | --- |
| Broker container | `docker pull stecklum/spool:1.0.0-rc.1` |
| .NET SDK | `dotnet add package Spool.Client --version 1.0.0-rc.1` |

The container supports Linux amd64 and arm64. For repeatable deployment, use the image index digest from the GitHub release. The inspection command lists both platform entries. [GitHub releases](https://github.com/stecklum/spool/releases)

```sh
docker buildx imagetools inspect stecklum/spool:1.0.0-rc.1
```

## Validate a release

The release workflow verifies the version, runs CI, builds on both supported architectures and checks crash recovery, backup and restore, SDK process integration, and the container lifecycle. It also runs the SDK probe against a broker container using the packed NuGet artifact.

Run the workflow in its default verification mode to build candidates. To publish a verified version, run it on the corresponding `v<version>` tag with publication enabled. The tag must point to a commit on the default branch. The publication job uses the tested images and package from that workflow run. Pull the prerelease using its versioned tag.

The published release notes identify the commit, the Docker Hub index digest, the package and the SHA-256 of the package before NuGet repository signing. Install the SDK from NuGet.org and pull the container by digest for a reproducible installation.

## Publishing credentials

Create the `release` environment under **Settings → Environments** in the GitHub repository that will publish the artifacts. Add these entries to that environment.

| Name | Type | Value |
| --- | --- | --- |
| `DOCKERHUB_USERNAME` | Environment variable | Docker Hub account name with push access to `stecklum/spool`. |
| `DOCKERHUB_TOKEN` | Environment secret | Docker Hub access token with push permission. |
| `NUGET_USER` | Environment variable | NuGet.org account name. |

Register a NuGet Trusted Publishing policy for `stecklum/spool`, workflow `release.yml`, environment `release`, and package ID `Spool.Client`, including permission for the first publication.
