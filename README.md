# SPOOL

SPOOL ist ein persistenter Nachrichtenbroker für Queues und Topic-Subscriptions. Der Broker stellt die HTTP-API unter `/v1` bereit. Für .NET-Anwendungen gibt es das NuGet-Paket `Spool.Client`.

## Betriebsmodell und Voraussetzungen

- Genau ein Brokerprozess greift auf die produktive SQLite-Datenbank zu. Statistikreader und die SQLite Online Backup API dürfen zusätzliche Verbindungen verwenden.
- Das vollständige SQLite-Verzeichnis liegt auf einem lokalen persistenten Dateisystem des Ubuntu-Hosts. Im WAL-Modus können bestätigte Schreibvorgänge in der WAL-Datei liegen.
- Der Broker bestätigt persistente Operationen nach dem Commit. Bei einem verlorenen HTTP-Response kann der Erfolg einer Operation unbekannt bleiben. Zustellungen können wiederholt werden. Consumer müssen ihre fachlichen Seiteneffekte entsprechend behandeln.
- Traefik terminiert HTTPS und erreicht den Broker über ein gemeinsames externes Docker-Netz. Der Broker veröffentlicht keinen Host-Port. Der Collector empfängt Telemetrie unabhängig von der Betriebsbereitschaft.

Für die Installation benötigst du Docker mit Compose v2 auf Ubuntu, einen vorhandenen Traefik mit HTTPS-Entrypoint und Zertifikatsresolver, einen passenden DNS-Eintrag sowie `curl`, `jq`, `openssl` und die SQLite-CLI für die Betriebsbefehle. Das SDK und die .NET-Beispiele benötigen .NET 10.

## Installation

Ermittle auf dem Zielhost die Architektur mit `uname -m`. Verwende für `x86_64` die Plattform `linux/amd64` und für `aarch64` die Plattform `linux/arm64`. Prüfe das Image für genau diese Plattform. Verwende als `SPOOL_IMAGE` das bereits identifizierte Kandidaten-Image. Die Zuordnung von Commit und Artefakten steht im [Release-Dokument](docs/RELEASE.md).

Ein passendes Image-Archiv der Release-Pipeline kannst du nach der Prüfsummenprüfung mit `docker load --input spool-image.tar.gz` laden.

Wenn du das Image selbst aus dem freigegebenen Quellstand baust, führe im Repository zum Beispiel für `x86_64` aus:

```sh
docker build --platform linux/amd64 --tag spool:1.0.0-rc.1 .
docker image inspect spool:1.0.0-rc.1 --format '{{.Id}} {{.Os}}/{{.Architecture}} {{.Config.User}}'
```

Richte beim ersten Start die lokalen Verzeichnisse und das Secret ein. Die Befehle verwenden die UID und GID `10001:10001` des Containers. Bei Docker mit Benutzernamensraum oder Rootless Docker prüfe die Zuordnung und den Zugriff mit dem unten angegebenen Container-Test.

```sh
sudo install -d -o 10001 -g 10001 -m 0750 /srv/spool/data
sudo install -d -o root -g 10001 -m 0750 /srv/spool/config
sudo install -d -o root -g root -m 0700 /srv/spool/secrets
sudo sh -c 'set -eu; set -C; umask 077; openssl rand -hex 32 > /srv/spool/secrets/spool_bootstrap
  chown 10001:10001 /srv/spool/secrets/spool_bootstrap
  chmod 0400 /srv/spool/secrets/spool_bootstrap'
```

Lege die Compose-Variablen in einer separaten Datei ab, zum Beispiel `/srv/spool/production.env`. Passe Image, Hostname, Netz, Entrypoint und Resolver an den Zielhost an. Für den ersten Start enthält die Datei keine zielabhängige Konfiguration.

```dotenv
SPOOL_IMAGE=spool:1.0.0-rc.1
SPOOL_HOSTNAME=spool.example.org
SPOOL_TRAEFIK_NETWORK=traefik-public
SPOOL_TRAEFIK_ENTRYPOINT=websecure
SPOOL_TRAEFIK_CERTRESOLVER=letsencrypt
SPOOL_DATA_DIR=/srv/spool/data
SPOOL_CONFIG_DIR=/srv/spool/config
SPOOL_BOOTSTRAP_SECRET=/srv/spool/secrets/spool_bootstrap
SPOOL_TELEMETRY=off
```

Verwende für alle Produktionsbefehle dieselbe Compose-Datei und denselben Projektnamen. Prüfe mit `docker network inspect traefik-public`, ob das in der Variablendatei angegebene Netz existiert und Traefik unter `Containers` aufgeführt ist. Ist Traefik per Compose eingerichtet, sollte das gemeinsame Netz auch dort im Service eingetragen sein, damit die Verbindung bei einer Neuerstellung erhalten bleibt. Richte den DNS-Eintrag so ein, dass er auf den HTTPS-Einstieg dieses Traefik zeigt. Übernimm Entrypoint und Resolver aus der wirksamen statischen Traefik-Konfiguration und prüfe die Erreichbarkeit von Port 443.

```sh
spool_compose() {
  docker compose --project-name spool --env-file /srv/spool/production.env -f ops/compose.production.yml "$@"
}
spool_compose config --quiet
spool_compose up -d
spool_compose exec -T spool sh -c 'test "$(id -u):$(id -g)" = 10001:10001 &&
  test -r /run/secrets/spool_bootstrap && test -w /var/lib/spool'
curl --fail --silent --show-error --max-time 5 --retry-all-errors \
  --retry 15 --retry-delay 2 --retry-max-time 35 https://spool.example.org/readyz
```

Der Container-Healthcheck verwendet `/livez`. Traefik verwendet `/readyz` und das konfigurierte Docker-Netz. Die Restart-Policy greift bei einem beendeten Container. `unhealthy` allein löst keinen Neustart aus.

Setze für die Abnahme am tatsächlichen HTTPS-Entrypoint ein Write-Timeout von 60 Sekunden, zum Beispiel `--entryPoints.websecure.transport.respondingTimeouts.writeTimeout=60s` bei statischer CLI-Konfiguration. Ergänze bei einer statischen YAML-Konfiguration den bestehenden Entrypoint um `transport.respondingTimeouts.writeTimeout: 60s` und übernimm die Änderung beim nächsten geordneten Traefik-Neustart. Das Write-Timeout umfasst das Schreiben der Antwort. Prüfe auch Timeouts vorgeschalteter Komponenten und setze das Clientbudget für die Probe auf 60 Sekunden. Bei einem Receive mit `waitMs=30000` bleibt so Zeit für Authentifizierung und Netzwerk. Für schreibende Anfragen gilt der Vertrag für unbekannte Operationsergebnisse auch hinter Traefik. Eine allgemeine Retry-Middleware würde diese Anfragen erneut ausführen.

## Bootstrap

Für eine leere Datenbank sind zwei Starts vorgesehen. Lege zunächst Namespace, Queues, Topic und Subscriptions mit dem Bootstrap-Token an. Das Beispiel verwendet den Host aus der Compose-Datei. Führe die Befehle im Administrator-Terminal aus und halte die Credential-Werte aus dem Abnahmeprotokoll heraus.

```sh
base=https://spool.example.org
bootstrap=$(sudo cat /srv/spool/secrets/spool_bootstrap)
admin() {
  printf 'Authorization: Bearer %s\n' "$bootstrap" |
    curl --fail-with-body --silent --show-error --header @- \
      --header 'Content-Type: application/json' "$@"
}
admin "$base/v1/namespaces" --data '{"name":"demo"}'
admin "$base/v1/namespaces/demo/queues" --data '{"name":"jobs"}'
admin "$base/v1/namespaces/demo/queues" --data '{"name":"restricted"}'
admin "$base/v1/namespaces/demo/topics" --data '{"name":"work"}'
admin "$base/v1/namespaces/demo/topics/work/subscriptions" --data '{"name":"audit","filters":["work.*"]}'
admin "$base/v1/namespaces/demo/topics/work/subscriptions" --data '{"name":"archive","filters":["work.*"]}'

issued=$(admin "$base/v1/namespaces/demo/api-keys" --data '{"application":"dotnet-demo"}')
SPOOL_CLIENT_API_KEY=$(printf '%s' "$issued" | jq -er .apiKey)
key_id=$(printf '%s' "$issued" | jq -er .keyId)
export SPOOL_CLIENT_API_KEY
unset issued
```

Hinterlege den Anwendungsschlüssel im Secret Store deiner Anwendung. SPOOL gibt den vollständigen API-Key nur beim Ausstellen zurück. Die öffentliche `keyId` dient der Verwaltung.

Installiere nun die Authorization-Policy und bei Bedarf die OAuth2-, Monitoring- und Webhook-Konfiguration. Die Mounts unter `/etc/spool` sind im Container schreibgeschützt.

```sh
sudo install -m 0640 -o root -g 10001 /dev/stdin /srv/spool/config/authorization.toml <<'POLICY'
[[applications]]
namespace = "demo"
application = "dotnet-demo"
publish = ["queue:jobs", "topic:work"]
consume = ["queue:jobs", "subscription:work/audit", "subscription:work/archive"]
POLICY

sudo install -m 0640 -o root -g 10001 /dev/stdin /srv/spool/config/monitoring.toml <<'MONITORING'
[[targets]]
namespace = "demo"
target = "queue:jobs"

[[targets]]
namespace = "demo"
target = "subscription:work/audit"
MONITORING
```

Ergänze in der Compose-Variablendatei diese Pfade. Für OAuth2 setze bei Bedarf `SPOOL_OAUTH2_CONFIG` auf den Containerpfad der Datei mit Issuer, Audience, HTTPS-JWKS-Endpunkt und den Bindings zu vorhandenen Namespaces und Anwendungen. Für einen Webhook setze Namespace, Target und URL gemeinsam, nachdem das Ziel angelegt wurde. [Konfiguration](docs/CONFIGURATION.md)

```dotenv
SPOOL_AUTHORIZATION_CONFIG=/etc/spool/authorization.toml
SPOOL_MONITORING_CONFIG=/etc/spool/monitoring.toml
```

Stoppe den Broker geordnet und erstelle den Container mit der aktualisierten Konfiguration neu. Mit `up -d` übernimmt Compose geänderte Einstellungen aus der Variablendatei.

```sh
spool_compose stop spool
spool_compose up -d spool
curl --fail --silent --show-error --max-time 5 --retry-all-errors \
  --retry 15 --retry-delay 2 --retry-max-time 35 https://spool.example.org/readyz
```

## Anwendung anbinden

Die Anwendung verwendet ihren API-Key oder ihr OAuth2-Access-Token. Das Paket-README beschreibt die Einrichtung des Pakets, Veröffentlichung, Consumer und Fehlersemantik. [Spool.Client](sdk/dotnet/Spool.Client/README.md)

Für die .NET-Entwicklung lädt VS Code `Spool.slnx`. `global.json` legt die SDK-Version fest. Eine lokale Installation unter `.dotnet/` ist möglich, wenn diese Version in der Hostinstallation fehlt.

Für eine Quellcode-Demo mit der oben angelegten Queue und dem Anwendungsschlüssel:

```sh
export SPOOL_CLIENT_BASE_ADDRESS=https://spool.example.org
dotnet run --project examples/dotnet/Spool.Demo -- publish job-60
dotnet run --project examples/dotnet/Spool.Demo -- consume
```

Ein erneuter identischer Publish mit derselben Job-ID liefert das ursprüngliche Receipt. Bei einer verlorenen Antwort kann das SDK `SpoolFailureOutcome.Unknown` melden. Halte beim Retry desselben fachlichen Publish die Requestdaten und den Deduplizierungsschlüssel stabil. Ein authentifizierter Schlüssel ohne passende Zielberechtigung erhält HTTP 403. Ein widerrufener Schlüssel erhält für neue Anfragen HTTP 401. [Abnahme](docs/ACCEPTANCE.md)

## Monitoring

Für den Produktionsbetrieb setze `SPOOL_TELEMETRY=otlp` und `OTEL_EXPORTER_OTLP_ENDPOINT` auf den über das Containernetz erreichbaren OTLP/gRPC-Empfänger, zum Beispiel `http://collector:4317`. Nutze diesen Namen, wenn der Collector im gemeinsamen Netz unter dem DNS-Namen `collector` erreichbar ist und auf Port 4317 lauscht. Ergänze das Netz bei Bedarf in der bestehenden Collector-Konfiguration. Der Collector kann parallel in seinem Prometheus-Netz bleiben. Verifiziere aus dem Brokercontainer den für deine Konfiguration nötigen Zugriff auf HTTPS-JWKS- und Webhook-Ziele.

Prometheus liest die Metriken vom Collector. Lade die [Prometheus-Regeln](ops/prometheus/spool-alerts.yml) und importiere das [Grafana-Dashboard](ops/grafana/spool-operations.json). Der lokale Referenzaufbau steht in [ops/compose.yml](ops/compose.yml) mit der [Collector-Konfiguration](ops/collector.yml) und der [Prometheus-Konfiguration](ops/prometheus/prometheus.yml). Die [Regeltests](ops/prometheus/spool-alerts.test.yml) prüfen insbesondere den Übergang zu leerem Backlog bei einem noch exponierten Alterswert.

`SPOOL_TELEMETRY=off` lässt lokale Logs aktiv. Ein OTLP-Exportaufruf ist auf zwei Sekunden begrenzt. Beim Beenden stehen nacheinander bis zu drei Sekunden je Provider zur Verfügung, zusätzlich zum Broker-Shutdown. Ein nicht erreichbarer Collector verhindert weder Broker-Readiness noch den erfolgreichen Exit eines ansonsten geordneten Shutdowns. [Betriebsleitfaden](docs/OPERATIONS.md)

## Backup und Upgrade

Verwende die SQLite Online Backup API über das Repository-Skript. Der aufrufende Benutzer braucht Lesezugriff auf die Datenbank und ihre WAL-Dateien sowie Schreibzugriff auf das Backup-Ziel. Das Skript prüft Integrität und Fremdschlüssel, bevor es eine fertige Backup-Datei veröffentlicht.

```sh
sudo ./ops/backup.sh /srv/spool/data/spool.db /srv/spool/backups
```

Sichere die zum Datenstand passende Konfiguration sowie die benötigten Credentials separat. Der Upgrade-Ablauf beschreibt das Backup nach Ende aller Schreibaktivität, den Schemawechsel, die Prüfung und die Wiederherstellung in einem separaten Verzeichnis. [Upgrade und Restore](docs/UPGRADE.md)

## Weiterführende Dokumentation

- [Release-Vertrag und Artefaktidentität](docs/RELEASE.md)
- [Konfigurationsreferenz](docs/CONFIGURATION.md)
- [End-to-End-Abnahme](docs/ACCEPTANCE.md)
- [Health, Telemetrie und Retention](docs/OPERATIONS.md)
- [Crash-Konsistenz und reproduzierbare Prüfungen](docs/CRASH_CONSISTENCY.md)
- [Historische Performance-Baseline](benchmarks/BASELINE.md) und [Storage-Optimierungen](benchmarks/OPTIMIZATION.md)
