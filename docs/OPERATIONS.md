# SPOOL betreiben

## Health und Betriebsbereitschaft

`GET /livez` beantwortet, ob der HTTP-Server läuft. `GET /readyz` gibt HTTP 200 zurück, sobald der SQLite-Actor die erste Leseprüfung erfolgreich ausgeführt hat. Fehlgeschlagene Checks, ein seit drei Sekunden ausstehendes Erfolgssignal und der beginnende Shutdown ergeben HTTP 503. Der HealthMonitor prüft einmal pro Sekunde und reserviert höchstens einen Channel-Platz. Bei voller Queue wartet er auf den nächsten Prüftakt. Wiederholte HTTP-Probes lesen denselben Snapshot.

Der Check liest die `messages`-Tabelle. Er bewertet die Actor-Leseverfügbarkeit. Eine vollständige Integritätsprüfung und die verfügbare Schreibkapazität werden separat geprüft. Der OTLP-Collector ist unabhängig von der Readiness.

## Telemetrie

`SPOOL_TELEMETRY=otlp` ist der Standard und exportiert per OTLP/gRPC. `OTEL_EXPORTER_OTLP_ENDPOINT` konfiguriert den Empfänger. `SPOOL_TELEMETRY=off` lässt die strukturierten lokalen Logs aktiv. Für ungültige Moduswerte schlägt der Start fehl.

Das Exportbudget beträgt zwei Sekunden je OTLP-Aufruf. Beim Herunterfahren hat jeder der drei Provider ein Shutdown-Budget von drei Sekunden. Fehlgeschlagene Exporte werden lokal diagnostiziert. Der Exit-Status eines ansonsten erfolgreichen Broker-Shutdowns bleibt erfolgreich.

Storage-Metriken trennen die Zeit vom Einreihen bis zur Verarbeitung von der synchronen Ausführungszeit. `spool.broker.storage.channel.used` enthält eingereihte und reservierte Channel-Plätze. Histogramme messen Sekunden. Persistente Ergebnisse werden nach dem jeweiligen Commit gezählt, auch wenn der wartende Client seine Verbindung verloren hat. Counter können beim Prozessneustart zurückgesetzt werden. Ein Prozessabbruch zwischen Commit und Metrikaufzeichnung kann ein einzelnes Ereignis fehlen lassen.

Per-Request-Spans bilden HTTP, Authentication, bei Bedarf JWKS-Refresh und die Storage-Commands auf dem separaten Thread ab. Webhook-Versuche haben einen eigenen Span mit ausgehendem TraceContext. Die Broker-Counter sind global. Ihre Attribute bleiben auf definierte Operationen, Statuscodes, Routen-Templates und Gründe begrenzt. Beobachtete Queue- und Subscription-Namen stammen ausschließlich aus der Monitoring-Konfiguration.

## Zielstatistiken und Administratorzugriff

Kleine Monitoring-Datei für eine bereits registrierte Queue und Subscription:

```toml
[[targets]]
namespace = "demo"
target = "queue:jobs"

[[targets]]
namespace = "demo"
target = "subscription:work/audit"
```

`SPOOL_MONITORING_CONFIG` zeigt auf diese Datei. Beim Start werden maximal 32 eindeutige Ziele validiert. Der Sampler liest alle 15 Sekunden mit eigener Read-only-Connection in einer gemeinsamen Transaktion. Das Query-Budget beträgt eine Sekunde, der SQLite-Busy-Timeout 100 Millisekunden. Der Broker veröffentlicht nur vollständige Snapshots. Das Budget kann blockierende Dateisystemzugriffe nicht hart unterbrechen.

`GET /v1/operations/statistics` benötigt den Bootstrap-Token. `disabled` bedeutet fehlende Konfiguration, `unavailable` einen ausstehenden ersten Snapshot. Ab 45 Sekunden wird der letzte Snapshot als `stale` ausgewiesen. Er erscheint mit ursprünglichem Zeitstempel weiter in der API. Ziel-Gauges werden nur aus einem frischen Snapshot beobachtet. Dashboard und Alerts verknüpfen Zielwerte zusätzlich mit dem Freshness-Gauge, weil ein Collector frühere Werte vorhalten kann.

Die physischen Zustände sind `available`, `leased`, `completed` und `deadLettered`. `ready` und `delayed` sind fachliche Teilmengen der verfügbaren Deliveries unterhalb der Attempt-Grenze und ohne fällige TTL. `expiredLeases` zählt Leases am oder nach ihrem Ablauf. `ttlDue` zählt TTL-fällige nicht terminale Deliveries. `oldestPendingAgeMs` bezieht sich auf den Annahmezeitpunkt der ältesten nicht terminalen Message und ist bei leerem Backlog `null`. Die Abfrage verändert keine Zustände.

## Retention

Der Bootstrap-geschützte Endpunkt ist `POST /v1/namespaces/{namespace}/maintenance/prune`. Pro Aufruf sind höchstens 100 Message-IDs und 1.000 zu löschende Deliveries vorgesehen. Berechtigungen und Eignung werden bei jedem Aufruf geprüft. Ein Message-Fan-out wird als Einheit gelöscht. Alle Deliveries müssen abgeschlossen sein, der letzte Complete-Zeitpunkt muss am oder vor dem Cutoff liegen, und die Message muss frei von Deduplizierungsschlüssel und Deduplizierungseintrag sein.

1. Setze `completedBeforeUnixMs` auf einen Zeitpunkt vor mindestens sieben Tagen. Beginne mit `afterMessageId = "0"` und `dryRun = true`.
2. Prüfe die geplanten Löschzahlen. Führe denselben Batch mit `dryRun = false` aus, wenn die Löschung gewollt ist.
3. Folge dem Cursor `nextAfterMessageId` aus dem tatsächlichen Löschlauf. Eine volle Seite kann einen Cursor zu einer leeren Folgeseite ergeben. Übersprungene geschützte IDs zählen im Cursor mit.
4. Prüfe `skippedOversizedFanouts`. Ein einzelner Fan-out oberhalb des Limits bleibt erhalten. Passt ein zulässiger Fan-out nur deshalb nicht mehr in den Aufruf, weil das verbleibende Budget zu klein ist, setzt die Folgeseite vor dieser Message wieder auf.

Aktive, fehlgeschlagene und deduplizierte Messages bleiben erhalten. SQLite kann freigegebene Seiten wiederverwenden. Die Dateigröße schrumpft dabei nicht zwangsläufig.

## Online-Backup und Restore

```sh
./ops/backup.sh "$SPOOL_BROKER_DB" ./backups
```

Das Skript verwendet die SQLite-CLI und die Online Backup API. Es öffnet die Quelle nur lesend, legt die Kopie in einem privaten temporären Verzeichnis an und veröffentlicht sie unter einem neuen Namen erst nach `integrity_check` und `foreign_key_check`. Eine fertig validierte Backup-Datei hat unter Unix Modus `0600`. Die SQLite-Datei eines laufenden Brokers muss über diesen Backup-Pfad einschließlich ihres committed WAL-Zustands gelesen werden.

Für eine Wiederherstellung kopiere das fertige Backup in ein neues leeres Verzeichnis. Prüfe dort die Integrität und starte eine isolierte Broker-Instanz mit einer anderen Loopback-Adresse. Verwende die zum Sicherungszeitpunkt passende Authorization-, OAuth2- und Monitoring-Konfiguration. Externe Konfigurationsdateien und die zur Wiederinbetriebnahme benötigten Zugangsdaten werden gesondert gesichert.

Das Backup stellt den Zustand zum Sicherungszeitpunkt wieder her. Spätere Publishes und Settlements können fehlen. Ein API-Key, der erst nach dem Backup widerrufen wurde, kann im Restore wieder gültig sein. Stimme vor einer Freigabe des Restores die Key-Widerrufe und nachfolgenden fachlichen Änderungen mit den Betreibern ab.

Das Restore-Experiment ist separat ausführbar und benutzt zwei reale Loopback-Server mit aktiven Leases:

```sh
cargo test --locked broker_backup_can_be_restored_consistently -- --ignored --nocapture
```

Im Experiment überlebten ein aktiver Lease, das ursprüngliche deduplizierte Receipt und ein vor dem Backup widerrufener Key. Der erst danach widerrufene Key wurde im Restore wie erwartet wieder angenommen. Die ursprüngliche Delivery konnte nach kontrolliert vorgezogenem Lease-Ablauf mit Attempt 2 und neuem Token erneut reserviert werden. Bootstrap-Schutz für Statistiken und Retention war ebenfalls wirksam.

## Prometheus und Grafana

```sh
docker compose -f ops/compose.yml up -d
```

Der lokale Collector empfängt OTLP/gRPC auf `127.0.0.1:4317`. Prometheus liest den Exporter auf Port 9464 und ist lokal auf Port 9090 erreichbar. Die Beispielpipeline sendet Traces und Logs an den Collector-Debug-Exporter. In einer vorhandenen Grafana-Installation kann dieser bei Bedarf um die OTLP-Exporter für Tempo und Loki ergänzt werden.

Importiere [das Operations-Dashboard](../ops/grafana/spool-operations.json) und weise ihm die Prometheus-Datenquelle zu. Die Panel-Queries verwenden die im Prometheus-Textformat beobachteten Namen, darunter `spool_broker_ready`, `spool_broker_messages_created_total` und `spool_broker_storage_command_duration_seconds_bucket`. Die Alerts liegen als [Prometheus-Regeln](../ops/prometheus/spool-alerts.yml) bei. Frische-Gates schützen Backlog- und Alters-Alerts vor gecachten, veralteten Zielwerten. Exportierte Messzeitstempel erlauben dem Missing-Metrics-Alert, das tatsächliche Datenalter zu berücksichtigen.

`MessageTooOld` und das zugehörige Alters-Panel setzen einen positiven Backlog desselben Ziels voraus. So verschwindet der gecachte Alterswert einer geleerten Queue bereits mit dem frischen Snapshot, der null offene Deliveries meldet. Der [Promtool-Regeltest](../ops/prometheus/spool-alerts.test.yml) prüft diesen Übergang und die Isolation gegenüber einer gleichnamigen Queue in einem anderen Namespace.

## Messung des Telemetrie-Aufwands

Die Release-Workloads liefen auf Apple M4 Pro mit SQLite 3.54.1, WAL und `synchronous=FULL`. Es wurden je drei 30-Sekunden-Läufe pro Modus und Workload durchgeführt. Der aktivierte Modus exportierte im Sekundentakt an einen realen Collector 0.165.0. Beide Profile erfassten den Broker-Prozess im Sekundentakt. Ziel-Sampling war während der Benchmarks deaktiviert. SDK-C verwendete Batch-Complete und Standardlimits.

| Workload | Telemetrie | Erfolge/s | P99 ms | Broker-CPU % | RSS-Spitze MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| HTTP Open Loop bei 100 Starts/s | Aus | 99,80 | 8,02 | 9,39 | 15,16 |
| HTTP Open Loop bei 100 Starts/s | OTLP | 99,97 | 8,41 | 12,66 | 20,47 |
| SDK-C mit Batch-Complete | Aus | 21,07 | 1.017,34 | 0,41 | 14,86 |
| SDK-C mit Batch-Complete | OTLP | 21,07 | 1.019,42 | 0,54 | 20,95 |

Die Tabelle zeigt Mediane. HTTP-P99 misst erfolgreiche Publish-Requests vom geplanten Start bis zur Antwort. SDK-P99 misst den Lebenszyklus einschließlich Drain. CPU ist der Median der mittleren `ps`-Stichproben pro Lauf. RSS ist der Median der höchsten beobachteten Stichprobe pro Lauf.

Die historischen Referenzen lagen bei 99,97 HTTP-Publishes/s und 7,43 ms HTTP-P99 sowie 21,03 bestätigten Deliveries/s und 1.017,00 ms SDK-P99. In diesem Lastbereich blieb der Durchsatz praktisch gleich. Der aktivierte Modus erhöhte im direkten HTTP-Vergleich die beobachtete CPU um 3,27 Prozentpunkte und den RSS-Peak um 5,31 MiB. Die Last war vorgegeben und misst keine maximale Kapazität. Die zwei initialen Nullwerte für Dead-Letter-Serien wurden nach der Messreihe ergänzt, damit Prometheus schon für das erste Ereignis einen Ausgangswert hat. [OTLP-Einzelläufe](../benchmarks/results/telemetry-otlp/) · [Einzelläufe ohne Export](../benchmarks/results/telemetry-off/)

Zum Wiederholen mit einer laufenden lokalen Collector-Instanz:

```sh
python3 benchmarks/run.py process --runs 3 --sdk-workload SDK-C --sdk-settlement-mode batch \
  --telemetry otlp --otlp-endpoint http://127.0.0.1:4317 \
  --sqlite-results benchmarks/results/baseline --output /tmp/spool-operations-otlp
```

Für die Kontrollreihe `--telemetry off` und einen separaten Ausgabepfad wählen.

## Verifikation

Der lokale Live-Test bestätigte alle 14 in Dashboard und Alerting referenzierten Broker-Metriknamen inklusive exportierter Messzeitstempel. Der reguläre Release-Broker meldete auch bei einem unerreichbaren Collector Readiness, nahm einen Publish an und beendete sich per SIGINT erfolgreich. Eine Monitoring-Konfiguration mit einem unbekannten Ziel führte zum Startup-Fehler. Promtool akzeptierte sieben Alerts und eine Recording Rule.

226 reguläre Rust-Tests, der separat ausgeführte Online-Backup- und Restore-Test, die sieben Crash-Tests und 18 .NET-Tests einschließlich Broker-Integration bestanden. Formatprüfung, `cargo check`, Clippy und der Release-Build waren erfolgreich.
