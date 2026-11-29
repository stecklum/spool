# SPOOL Release 1.0

| Gegenstand | Release-Kandidat | Vertrag |
| --- | --- | --- |
| Broker | `1.0.0-rc.1` | Version des Linux-Programms, beim Start im lokalen Log sichtbar |
| .NET-SDK | `1.0.0-rc.1` | NuGet-Vorabversion von `Spool.Client` |
| HTTP-API | `/v1` | Vertrag für Broker und Client |
| SQLite-Schema | `11` | Bei erfolgreichem Start angewendete Struktur der Datenbank |

Die Versionsnummern entwickeln sich unabhängig. Migration 011 ergänzt Indizes für Retention. Der Kapitel-59-Broker `0.1.0` kann Datenbanken bis Schema 10 öffnen. Der Release-Kandidat migriert unterstützte ältere Schemas auf 11. Ein Rückweg auf Kapitel 59 benötigt die zugehörige Schema-10-Sicherung. [Upgrade und Rückweg](UPGRADE.md)

## Betrieb

Genau ein Brokerprozess verwendet die produktive SQLite-Datenbank auf einem lokalen persistenten Dateisystem des Ubuntu-Hosts. Statistikreader und Online Backup API dürfen zusätzliche SQLite-Verbindungen öffnen. Persistente Operationen werden nach dem Commit bestätigt. Ein verlorener HTTP-Response kann einen unbekannten Operationserfolg bedeuten. Zustellungen können sich nach Fehlern wiederholen. Consumer müssen fachliche Seiteneffekte entsprechend behandeln. Die Broker-Readiness ist unabhängig vom Collector.

```mermaid
flowchart TD
    A[".NET-Anwendung"] -->|"HTTPS"| T["Traefik"]
    T -->|"HTTP im Docker-Netz"| B["SPOOL, eine Instanz"]
    B --> D["Persistentes SQLite-Verzeichnis"]
    B -->|"OTLP"| C["Collector"]
    C --> M["Prometheus und Grafana"]
    D -->|"SQLite Online Backup API"| S["Geprüfte Sicherung"]
```

## Build und Artefakte

Die Kapitel-59-Basis stammt aus `stecklum/spool` bei Commit `b025ea4b6fdd231d093876aa9bac9a6e0a555a31`. Das im Auftrag benannte ZIP war im Workspace nicht verfügbar. Der gefundene Stand enthielt bereits den Exporttimeout für alle drei Signale und die Backlog-Bedingung in Alarm und Dashboard. Die Betriebsprobe und die zusätzlichen Regeltests sichern diese Anforderungen ab.

Rust ist auf `1.100.1` und das .NET SDK auf `10.0.404` festgelegt. Der Docker-Build verwendet denselben Rust-Pin und für beide Stufen eine Debian-trixie-slim-Manifestliste mit festem Digest. Cargo löst über das eingecheckte Lockfile auf. Native Debian-Pakete werden aus den konfigurierten Debian-Quellen installiert. Die Prüfsummen identifizieren jeweils den tatsächlich erzeugten Build.

Ermittle auf dem vorgesehenen Ubuntu-Host mit `uname -m` die Architektur. `x86_64` entspricht `linux/amd64`, `aarch64` entspricht `linux/arm64`. Die Release-Pipeline verlangt einen nativen Runner zur gewählten Plattform.

```sh
version=1.0.0-rc.1
platform=linux/amd64  # an die Ausgabe von uname -m anpassen
cargo build --release --locked
docker build --platform "$platform" --tag "spool:$version" \
  --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
  --label "org.opencontainers.image.version=$version" .
dotnet pack sdk/dotnet/Spool.Client/Spool.Client.csproj \
  --configuration Release --output artifacts/nuget -p:PackageVersion="$version"
```

Wenn der Build über einen TLS-Proxy läuft, kann ein kombinierter Trust Store mit `--secret id=build_ca,src=/pfad/zum/ca-bundle.crt` vorübergehend in den Buildschritten eingebunden werden.

Die GitHub-Actions-Ausführung **Release artifacts** verknüpft Git-Commit, Versionen, API, Schema, Plattform, Toolchains, Image-ID, NuGet-Datei, SHA-256 und Prüfberichte. Sie speichert das Image als ladbares Image-Archiv und lädt die Artefakte nach den Prüfungen hoch. Das NuGet-Paket wird lokal installiert und praktisch geprüft. [Release-Workflow](../.github/workflows/release.yml)

Die Abnahme trennt die lokale Linux-Probe von der Prüfung auf dem vorgesehenen Ubuntu-Host. Nach vollständiger Kandidatenabnahme werden Broker, Cargo.lock und SDK auf `1.0.0` gesetzt. Die finalen Artefakte werden aus dem stabilen Commit gebaut und erneut geprüft. [Protokoll](ACCEPTANCE.md)

## Lokal erzeugter Kandidat

| Merkmal | Identität |
| --- | --- |
| Baucommit | `26b2aaa36b43981c302ef5ad26bf578ee14d8bd5` |
| Laufzeitprüfung | Debian 13, `x86_64`. Docker Engine 29.9.2, Compose v2.40.3 |
| Container | `spool:1.0.0-rc.1`, `linux/amd64`, UID:GID `10001:10001` |
| Lokale Image-ID | `sha256:70631050d466bc2af717a464b0bd9f275a4f157ce310ef9ca64f44797e120fe3` |
| Image-Archiv-SHA-256 | `edb57162cab4fc692afe5d230b95e696841ec8656b3533bb06db70a3050dffbb` |
| NuGet-Datei | `Spool.Client.1.0.0-rc.1.nupkg` |
| Paket-SHA-256 | `8eac31f4caa580131580d6a59eee94797727939ad55dca6253b46095b3cb5ece` |
| Toolchains | `rustc 1.100.1 (20ddd0171 2026-11-25)`, `.NET SDK 10.0.404` |
| API und SQLite | `/v1`, `user_version=11` |

Das Paket wurde mit `ContinuousIntegrationBuild=true` gepackt und enthält den Baucommit in den Repository-Metadaten. Das Image trägt denselben Commit als OCI-Label. Die Abgabedokumentation ergänzt die Ergebnisse nach dem Build. Das lokale Release-Verzeichnis enthält die Prüfsummendatei und Prüfberichte. [Abnahmeprotokoll](ACCEPTANCE.md)
