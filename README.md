# SPOOL

## Betrieb

Der Broker bietet Readiness, OpenTelemetry-Metriken, Bootstrap-geschützte Statistiken und kontrollierte Retention. Der Betriebsleitfaden dokumentiert den geprüften Backup- und Restore-Ablauf sowie die lokalen Monitoring-Artefakte. [Betriebsleitfaden](docs/OPERATIONS.md)

## SQLite-Baseline aus Kapitel 39

```sh
cargo test --release benchmark_single_message_commits -- --ignored --nocapture
```

Der Benchmark misst den synchronen Message Store mit einer SQLite-Verbindung, WAL und `synchronous=FULL`. Nach 100 Aufwärm-Inserts folgen 5.000 sequenzielle Inserts mit je 1 KiB Payload und einem Commit pro Nachricht. SQLite verwendet den automatischen Checkpoint-Standardwert.

Erster Lauf am 25. November 2026 auf einem MacBook Pro (Mac16,7, Apple M4 Pro, 24 GB RAM) mit macOS 27.2.1, lokalem APFS, Rust 1.99.0 und SQLite 3.54.1 (`rusqlite` 0.43.0, `bundled`). Die temporäre SQLite-Datei lag auf dem lokalen APFS-Datenvolume. Für einen Lauf auf einem anderen Datenträger kann `TMPDIR` auf ein dort vorhandenes Verzeichnis gesetzt werden.

| Messwert | Ergebnis |
| --- | ---: |
| Gesamtdauer | 239,164 ms |
| Durchsatz | 20.906,13 Nachrichten/s |
| P50 | 40,167 µs |
| P95 | 98,750 µs |
| P99 | 150,709 µs |
| Maximum | 883,041 µs |

## Publish-Benchmark aus Kapitel 41

```sh
cargo test --release benchmark_transactional_publishing -- --ignored --nocapture
```

Jedes Szenario verwendet eine frische SQLite-Datei, eine synchrone Verbindung mit WAL und `synchronous=FULL` sowie genau eine Nachricht pro Transaktion. Auf 100 Aufwärmoperationen folgen 5.000 sequenzielle Operationen mit je 1 KiB Payload. Ressourcen, Nachrichten und Schlüssel werden vor der Zeitmessung vorbereitet. Das fünfte Szenario verwendet pro Queue-Publish einen eindeutigen Deduplizierungsschlüssel und lässt sich direkt mit dem Queue-Szenario ohne Schlüssel vergleichen.

Messung am 25. November 2026 auf einem MacBook Pro (Mac16,7, Apple M4 Pro, 24 GB RAM) mit macOS 27.2.1, lokalem APFS, Rust 1.99.0 und SQLite 3.54.1 (`rusqlite` 0.43.0, `bundled`). Die Tabelle zeigt einen Release-Lauf. Der Low-Level-INSERT aus demselben Lauf dient als Vergleichsbasis.

| Szenario | Deliveries pro Operation | Dauer (ms) | Nachrichten/s | P50 (µs) | P95 (µs) | P99 (µs) | Max (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low-Level-INSERT | 0 | 234,579 | 21.314,75 | 40,959 | 71,875 | 85,834 | 895,834 |
| Queue-Publish | 1 | 341,767 | 14.629,84 | 62,750 | 81,959 | 115,542 | 843,042 |
| Topic-Publish mit 3 Subscriptions | 3 | 432,104 | 11.571,29 | 78,875 | 105,625 | 171,459 | 2.995,542 |
| Topic-Publish mit 10 Subscriptions | 10 | 530,825 | 9.419,29 | 99,416 | 125,375 | 158,792 | 979,917 |
| Queue-Publish mit eindeutigem Dedup-Key | 1 | 410,467 | 12.181,25 | 75,625 | 98,416 | 150,625 | 861,041 |

## Performance-Baseline aus Kapitel 56

Am 28. November 2026 wurden die historischen SQLite-Workloads auf dem aktuellen Broker-Stand erneut gemessen. Die Tabelle enthält den Median aus drei Release-Läufen mit je 100 Aufwärmoperationen, 5.000 Messoperationen, 1 KiB Payload und lokalem SQLite mit WAL und `synchronous=FULL`.

| Workload | Läufe | Dauer ms | Messages/s | P50 µs | P95 µs | P99 µs | Max µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low-Level INSERT (Kapitel 39) | 3 | 303,99 | 16 447,83 | 53,75 | 79,92 | 180,08 | 1 171,29 |
| Low-level INSERT | 3 | 266,37 | 18 771,05 | 48,21 | 69,46 | 103,75 | 777,46 |
| Queue-Publish | 3 | 428,54 | 11 667,58 | 79,46 | 102,17 | 138,04 | 759,42 |
| Topic-Publish (3 Subscriptions) | 3 | 554,01 | 9 025,14 | 102,54 | 129,96 | 580 | 1 136 |
| Topic-Publish (10 Subscriptions) | 3 | 1 004,58 | 4 977,23 | 179,71 | 224,50 | 982,21 | 3 678,42 |
| Queue-Publish (eindeutiger Dedup-Key) | 3 | 545,85 | 9 159,97 | 98,38 | 132,46 | 568,33 | 1 893,04 |

Die vollständige Baseline enthält zusätzlich Payload- und Receive-Workloads, Actor-Nebenläufigkeit, HTTP mit Standard- und Capacity-Profil sowie SDK-Latenzen, Backlog und Ressourcenmessungen für den separaten Broker-Prozess. [Performance-Report](benchmarks/BASELINE.md)

## Storage-Optimierung und Batch-Complete

Schema-Version 10 übernimmt bestehende Message-Ablaufzeitpunkte in die Deliveries. Zwei Partial Indexes unterstützen die TTL- und Max-Attempts-Recovery. Der Vergleich umfasst SQLite, den StorageActor, HTTP und das .NET-SDK. [Optimierungsreport](benchmarks/OPTIMIZATION.md)

Der operative Endpunkt `POST /v1/namespaces/{namespace}/deliveries/complete-batch` akzeptiert 1 bis 16 eindeutige Delivery-IDs mit dem jeweiligen LeaseToken. Der Batch verbraucht einen Request-Token. Nach erfolgreichem Commit antwortet der Broker mit HTTP 200 und je Eintrag mit `completed` oder `lease_lost` in Request-Reihenfolge. Im .NET-SDK steht die Operation als `ISpoolClient.CompleteBatchAsync` zur Verfügung. Bei einer verlorenen Antwort signalisiert das SDK `SpoolFailureOutcome.Unknown`. Der gehostete Consumer bestätigt seine Deliveries weiterhin direkt über den LeaseCoordinator.

## SQLite-Abfragepläne für Receive aus Kapitel 42

`EXPLAIN QUERY PLAN` lief mit der gebündelten SQLite-Version 3.54.1 auf einer In-Memory-Datenbank mit den Migrationen 001 bis 004. Die Testdatenbank enthielt 4.000 Deliveries, davon 500 im Zustand `available`. Vor der Analyse der Abfragepläne lief `ANALYZE`.

Für die Queue `veyra / exports` und den Entscheidungszeitpunkt `100000` nutzte SQLite den partiellen Queue-Index.

```text
SEARCH deliveries USING INDEX deliveries_receive_queue (namespace=? AND target_name=? AND available_at_unix_ms<?)
```

Für die Subscription `veyra / work / audit` zum selben Zeitpunkt nutzte SQLite den partiellen Subscription-Index.

```text
SEARCH deliveries USING INDEX deliveries_receive_subscription (namespace=? AND target_name=? AND subscription_name=? AND available_at_unix_ms<?)
```

Die beiden Indizes liefern die Reihenfolge für `ORDER BY available_at_unix_ms, id`. Die Ausgabe gilt für diese SQLite-Version und die beschriebenen Testdaten.

## SQLite-Abfragepläne für Lease-Recovery aus Kapitel 44

`EXPLAIN QUERY PLAN` lief mit der gebündelten SQLite-Version 3.54.1 auf einer isolierten In-Memory-Datenbank mit den Migrationen 001 bis 005. Die Testdatenbank enthielt 4.000 Deliveries, davon 500 `available`, 500 `leased` und 3.000 `completed`. Vor der Analyse lief `ANALYZE`.

Für die Queue `veyra / exports` mit dem Zeit-Snapshot `130000` verwendete SQLite den partiellen Queue-Recovery-Index.

```text
SEARCH deliveries USING INDEX deliveries_expired_queue (namespace=? AND target_name=? AND lease_expires_at_unix_ms<?)
```

Für `veyra / work / audit` zum selben Zeitpunkt verwendete SQLite den partiellen Subscription-Recovery-Index.

```text
SEARCH deliveries USING INDEX deliveries_expired_subscription (namespace=? AND target_name=? AND subscription_name=? AND lease_expires_at_unix_ms<?)
```

Die Indizes begrenzen die Suche auf das Empfangsziel und den Ablaufzeitpunkt. In Kapitel 44 gab das jeweilige Update alle in diesem Bereich abgelaufenen Leases innerhalb der Receive-Transaktion frei.

Seit Kapitel 45 wählt SQLite die abgelaufenen Leases aus. Rust berechnet für jede Delivery den nächsten Retry oder den Dead-Letter-Übergang innerhalb derselben Receive-Transaktion. [Queue-Auswahl](src/broker/store/scripts/select_expired_queue.sql), [Subscription-Auswahl](src/broker/store/scripts/select_expired_subscription.sql)

## Webhook-Adapter lokal ausprobieren

Starte den Beispiel-Empfänger in einem Terminal.

```sh
cargo run --example delivery_receiver
```

Starte den Broker-Smoke-Test in einem zweiten Terminal.

```sh
cargo test webhook_example_receiver_smoke_test -- --ignored --nocapture
```

Der Test sendet an `http://127.0.0.1:4000/webhook`. `delivery.ok` wird bestätigt. `delivery.slow` überschreitet das HTTP-Zeitbudget von 500 ms und wird vom Broker mit derselben Delivery-ID erneut zugestellt.

## Broker lokal starten und mit .NET verwenden

SPOOL startet standardmäßig im Legacy-Modus. Mit `SPOOL_MODE=broker` startet die versionierte Broker-API auf einer Loopback-Adresse. Die Demo benötigt .NET 10.

Für den Prozess-Shutdown benötigt der bestehende Telemetrieexport einen erreichbaren OTLP/gRPC-Collector. Die Konfiguration für einen lokalen Collector auf Port 4317 liegt in [otel-collector.yml](otel-collector.yml).

```sh
export SPOOL_MODE=broker
export SPOOL_BIND_ADDR=127.0.0.1:3000
export SPOOL_BROKER_DB=spool.db
export SPOOL_API_TOKEN="$(openssl rand -hex 32)"
cargo run
```

Verwende in den weiteren Terminals dieselbe Bind-Adresse. Registriere bei einer neuen Datenbank mit dem Bootstrap-Token `SPOOL_API_TOKEN` zuerst den Namespace `demo` und lege darin die Queue `jobs` an.

```sh
curl -i http://127.0.0.1:3000/v1/namespaces \
  -H "Authorization: Bearer $SPOOL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"demo"}'

curl -i http://127.0.0.1:3000/v1/namespaces/demo/queues \
  -H "Authorization: Bearer $SPOOL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"jobs"}'
```

Die Queues im Namespace kannst du paginiert abfragen.

```sh
curl -s 'http://127.0.0.1:3000/v1/namespaces/demo/queues?limit=10' \
  -H "Authorization: Bearer $SPOOL_API_TOKEN"
```

Stelle mit dem Bootstrap-Token einen API-Key für die Demo aus. Der vollständige Schlüssel wird einmalig zurückgegeben. Der folgende Befehl speichert ihn für den lokalen Test in `SPOOL_CLIENT_API_KEY`.

```sh
export SPOOL_CLIENT_API_KEY="$(curl -fsS http://127.0.0.1:3000/v1/namespaces/demo/api-keys \
  -H "Authorization: Bearer $SPOOL_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"application":"dotnet-demo"}' \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["apiKey"])')"
```

### Ressourcenberechtigungen für die Demo

Speichere die Berechtigungen für `dotnet-demo` in `authorization.toml`.

```toml
[[applications]]
namespace = "demo"
application = "dotnet-demo"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
```

Beende SPOOL mit Ctrl+C und starte es mit derselben Datenbank und aktivierter Policy neu.

```sh
export SPOOL_AUTHORIZATION_CONFIG=./authorization.toml
cargo run
```

Die Demo wählt beim Start in dieser Reihenfolge: vorhandenes `SPOOL_CLIENT_ACCESS_TOKEN`, konfigurierter OAuth2-Token-Endpunkt, `SPOOL_CLIENT_API_KEY`, `SPOOL_API_TOKEN`. Ein Authentifizierungsfehler beendet den Aufruf mit dem ausgewählten Credential. Die Policy erlaubt der Anwendung, aus `demo/jobs` zu lesen und Nachrichten dorthin zu veröffentlichen. Für administrative Zugriffe verwendest du den Bootstrap-Token.

Veröffentliche zunächst ohne Consumer.

```sh
dotnet run --project examples/dotnet/Spool.Demo -- publish
```

Beende SPOOL danach mit Ctrl+C, starte es mit derselben Datenbank und Konfiguration erneut und rufe den Consumer auf.

```sh
dotnet run --project examples/dotnet/Spool.Demo -- consume
```

Beim ersten `publish` meldet die Demo `created`. Der nach dem Neustart gestartete Consumer erhält die Nachricht und bestätigt sie. Bei einer erneuten Veröffentlichung mit derselben Job-ID meldet SPOOL `existing` und liefert die ursprüngliche Message-ID und den ursprünglichen Annahmezeitpunkt. Ein weiterer `consume` liefert eine leere Liste.

Für eine neue Nachricht und einen Consumer-Abbruch vor Complete verwende eine neue Job-ID.

```sh
dotnet run --project examples/dotnet/Spool.Demo -- publish job-recovery
dotnet run --project examples/dotnet/Spool.Demo -- consume --leave-leased
```

Rufe `consume` erneut auf, sobald der 30-Sekunden-Lease und die erste Retry-Verzögerung von einer Sekunde abgelaufen sind. Der Broker liefert dieselbe Delivery-ID mit Attempt 2 und einem neuen LeaseToken. Der normale Consumer bestätigt diese Zustellung. Die Demo gibt Payload und IDs aus und hält den LeaseToken intern.

### Automatisierten SDK-Worker ausprobieren

Die Demo verwendet `Spool.Client`. `consume` reserviert und bestätigt wie zuvor einen einzelnen Auftrag. `worker` startet einen gehosteten Consumer mit automatischer Lease-Erneuerung und eigenem DI-Scope pro Delivery.

```sh
dotnet run --project examples/dotnet/Spool.Demo -- publish job-54
dotnet run --project examples/dotnet/Spool.Demo -- worker --slow
```

`--slow` verarbeitet eine JSON-Message 70 Sekunden lang. Die Demo veröffentlicht mit fünf Minuten TTL. Ctrl+C beendet die Annahme neuer Arbeit. Der aktuelle Batch darf innerhalb des Drain-Budgets von 45 Sekunden abschließen. Starte den Worker mit `--fail-first`, um beim ersten Verarbeitungsversuch ein Abandon und anschließend eine erneute Zustellung zu beobachten.

Für die binäre Variante verwende `publish --binary job-54-bin` und anschließend `consume`. Eine erneute Veröffentlichung mit derselben Job-ID gibt das ursprüngliche Receipt zurück.

### API-Key rotieren

Stelle für `dotnet-demo` einen weiteren Schlüssel aus, aktualisiere `SPOOL_CLIENT_API_KEY` und prüfe Publish und Consume. Ermittle die öffentliche ID des alten Schlüssels über die administrative Liste und widerrufe ihn mit dem Bootstrap-Token.

```sh
curl -fsS 'http://127.0.0.1:3000/v1/namespaces/demo/api-keys?limit=50' \
  -H "Authorization: Bearer $SPOOL_API_TOKEN"

curl -i -X POST "http://127.0.0.1:3000/v1/namespaces/demo/api-keys/$OLD_KEY_ID/revoke" \
  -H "Authorization: Bearer $SPOOL_API_TOKEN"
```

Der widerrufene Schlüssel liefert bei neuen Anfragen HTTP 401. Bereits authentifizierte Anfragen können ihre Verarbeitung abschließen.

### Externes OAuth2-Access-Token verwenden

Lege Namespace `demo` und Queue `jobs` mit dem Bootstrap-Token an, bevor du OAuth2 für diese Datenbank aktivierst. Speichere die Zuordnung deiner externen Anwendungsidentität in `oauth2.toml`. Ersetze die Beispielwerte durch die Angaben deines Authorization Servers.

```toml
issuer = "https://identity.example.org"
audience = "spool"
jwks_url = "https://identity.example.org/keys"

[[bindings]]
subject = "demo-service-account"
client_id = "dotnet-demo"
namespace = "demo"
application = "dotnet-demo"
```

Setze `SPOOL_OAUTH2_CONFIG` auf den Pfad zu dieser Datei und starte den Broker mit derselben Datenbank neu. Der Broker prüft beim Start die Ziel-Namespaces und lädt die öffentlichen Schlüssel über HTTPS. Er erwartet RS256-Access-Tokens mit `typ` gleich `at+jwt` oder `application/at+jwt`, passendem Issuer und passender Audience sowie höchstens einer Stunde Gültigkeit.

Beziehe ein Access-Token vom Authorization Server und stelle es der Demo in `SPOOL_CLIENT_ACCESS_TOKEN` bereit. `publish` und `consume` verwenden dann die konfigurierte Zuordnung und die Ressourcenberechtigungen für `dotnet-demo`. Die Ausstellung und Erneuerung des Tokens erfolgen beim Authorization Server. Admin-Endpunkte benötigen weiterhin den Bootstrap-Token.

SPOOL speichert öffentliche Prüfschlüssel bis zu fünf Minuten im Cache und aktualisiert den Schlüsselbestand bei Bedarf. Ein Ausfall des Authorization Servers verhindert JWT-Prüfungen, sobald dafür ein Refresh nötig ist. Bootstrap und lokale API-Keys bleiben verfügbar.

Für automatische Beschaffung und Erneuerung setze `SPOOL_CLIENT_OAUTH2_TOKEN_ENDPOINT` (HTTPS), `SPOOL_CLIENT_OAUTH2_CLIENT_ID` und `SPOOL_CLIENT_OAUTH2_CLIENT_SECRET`. Optional ist `SPOOL_CLIENT_OAUTH2_SCOPE`. Ohne ein vorgegebenes `SPOOL_CLIENT_ACCESS_TOKEN` verwendet die Demo diesen Client-Credentials-Provider. Der Authorization Server muss Client-ID und Secret als Formularfelder akzeptieren.

### Betrieb und Upgrade von Schema-Version 8

- Anwendungsberechtigungen gelten für API-Keys und zugeordnete OAuth2-Identitäten derselben Anwendung. Ohne Policy oder passenden Eintrag liefern operative Anfragen dieser Anwendungen HTTP 403. Verwalte Namespaces, Ressourcen und Credentials weiterhin mit dem Bootstrap-Token.
- Die Policy wird beim Startup geladen. Ziel-Namespaces müssen registriert sein. Erlaubte Queues, Topics und Subscriptions können danach angelegt werden. Verwende `queue:<name>` und `topic:<name>` für Publish sowie `queue:<name>` und `subscription:<topic>/<name>` für Consume. Teile reine Producer und Consumer über getrennte Anwendungseinträge mit jeweils einer Berechtigungsart auf.
- Lasse Consumer vor dem Upgrade auslaufen. Migration 009 ergänzt den Lease Owner und übernimmt bestehende Zustellungen. Historische aktive Leases haben zunächst keinen Owner. Bootstrap und interne Consumer können solche Leases mit gültigem Token bearbeiten. Die reguläre Recovery verarbeitet abgelaufene Leases. Neue Anwendungs-Leases erlauben Settlement mit einem gültigen Token und passender Consume-Berechtigung der reservierenden Anwendung. Ein Credential-Wechsel innerhalb derselben Anwendung ist möglich.
- Geschützte Anfragen teilen sich 100 Requests/s bei einem Burst von 200 sowie 64 gleichzeitig laufende Anfragen. Pro konfigurierter Anwendung gelten 20 Requests/s bei einem Burst von 40 sowie zwei parallele Receive-Anfragen. Brokerweit sind acht HTTP-Receive-Anfragen und 16 gleichzeitige API-Key- oder OAuth2-Prüfungen möglich. Zeitbasierte Ablehnungen liefern HTTP 429 und `Retry-After: 1`. Für JSON gelten fünf Sekunden Lesezeit und 512 KiB.
- Der Broker lauscht auf Loopback. Bei späterem externem Netzwerkbetrieb sollte ein vertrauenswürdiger Reverse Proxy TLS, Verbindungs- und Headergrenzen durchsetzen.
- Dependency-Audit mit `cargo audit`. Der Kapitel-53-Audit hat [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592) für `url` gemeldet. Das Lockfile verwendet dafür die korrigierte Version 2.5.9.

### Optionaler Webhook im Broker-Modus

Lege zuerst die Queue `webhook-jobs` im Namespace `demo` über den Queue-Endpunkt an. Starte den [lokalen Beispiel-Empfänger](#webhook-adapter-lokal-ausprobieren) und starte den Broker anschließend mit diesen zusätzlichen Variablen neu.

```sh
export SPOOL_WEBHOOK_NAMESPACE=demo
export SPOOL_WEBHOOK_TARGET=queue:webhook-jobs
export SPOOL_WEBHOOK_URL=http://127.0.0.1:4000/webhook
cargo run
```

Sende per `POST /v1/namespaces/demo/publish` eine Nachricht an `{"kind":"queue","name":"webhook-jobs"}` mit Subject `delivery.ok`. Verwende denselben Bearer-Token. Die drei Webhook-Variablen werden gemeinsam gesetzt. Für eine Subscription lautet die Target-Syntax `subscription:work/integrations`.

## Spool.Client in .NET einbinden

Das SDK zielt auf .NET 10. `SpoolClient` bietet die operativen Broker-Methoden. `SpoolAdministrationClient` bekommt einen separat konfigurierten `BootstrapCredentialProvider`.

```csharp
builder.Services
    .AddSpool(options =>
    {
        options.BaseAddress = new Uri("http://127.0.0.1:3000");
        options.Namespace = "demo";
    })
    .UseApiKey(apiKey)
    .AddConsumer<ExportRequested, ExportHandler>(DeliveryTarget.Queue("jobs"));
```

`ExportHandler` implementiert `IMessageHandler<ExportRequested>`. `MessagePublisher` kann als Dienst bezogen werden. Für OAuth2 ersetzt `UseOAuth2(options)` den API-Key. Bei einem Drain-Budget von 45 Sekunden sollte die Shutdown-Frist des Hosts mindestens 60 Sekunden betragen. Der Handler beendet sich kooperativ über seinen CancellationToken.

Ein stabiles fachliches `DeduplicationKey` erlaubt sichere Publish-Wiederholungen mit demselben Request. Nach einem Netzwerkfehler, einer verlorenen Antwort oder Abbruch kann `Outcome == SpoolFailureOutcome.Unknown` bedeuten, dass der Broker die Operation bereits ausgeführt hat. Die automatische Lease-Verwaltung überlässt unsichere Zustellungen der Broker-Recovery. SPOOL liefert At-least-once. Fachliche Idempotenz kann über eine Inbox mit Broker-Identität, Namespace und Delivery-ID abgesichert werden. Eine Outbox kann ihre stabile Eintrags-ID als Deduplizierungsschlüssel verwenden.

| Unbekanntes Ergebnis | Wiederherstellungsstrategie |
| --- | --- |
| Publish mit Deduplizierungsschlüssel | Identische Nachricht mit demselben Schlüssel wiederholen. |
| Publish ohne Deduplizierungsschlüssel | Fachlichen Zustand oder Outbox prüfen, bevor ein weiterer Publish ausgelöst wird. |
| Receive | Die automatische Wiederfreigabe nach dem Lease-Ablauf abwarten. |
| Renew | Die Verarbeitung abbrechen und den Broker über eine mögliche erneute Zustellung entscheiden lassen. |
| Complete | Eine mögliche Redelivery anhand der Delivery-ID idempotent verarbeiten. |
| Batch-Complete | Mögliche Redeliveries idempotent behandeln und auf einen automatischen Fallback zu Einzel-Complete verzichten. |

Die Crash-Suite prüft persistierte Daten und Wiederanlauf nach einem abrupten Prozessabbruch. [Crash-Konsistenz und Testprotokoll](docs/CRASH_CONSISTENCY.md)

Das lokale Vorabpaket entsteht unter `artifacts/nuget`. Der Prozessintegrationstest startet auf macOS oder Linux einen Broker mit temporärer SQLite-Datei und eigenem OTLP-Testendpunkt.

```sh
dotnet build sdk/dotnet/Spool.Client --configuration Release
dotnet test sdk/dotnet/Spool.Client.Tests
dotnet build examples/dotnet/Spool.Demo
cargo test

cargo build
SPOOL_INTEGRATION_BINARY="$PWD/target/debug/spool" \
  dotnet test sdk/dotnet/Spool.Client.Tests --filter Category=Integration

dotnet pack sdk/dotnet/Spool.Client --configuration Release --output artifacts/nuget
```
