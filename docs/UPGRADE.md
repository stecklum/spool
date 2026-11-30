# Upgrade auf Schema 11 und Restore

Der Upgrade-Pfad setzt einen Brokerprozess pro Datenbank und ein lokales, persistentes Datenverzeichnis voraus. Die folgenden Compose-Befehle verwenden das Projekt `spool` und die Datei `/srv/spool/production.env` wie bei der [Erstinstallation](../README.md#installation).

## Versionskompatibilität

| Binary | Unterstütztes aktuelles Schema | Verhalten beim Öffnen |
| --- | ---: | --- |
| Kapitel 59, Broker `0.1.0` | 10 | Öffnet Schema 10 und migriert unterstützte ältere Schemata bis 10. Lehnt Schema 11 ab. |
| Kapitel 60, Broker `1.0.0-rc.1` | 11 | Öffnet Schema 11 und migriert Schema 10 sowie unterstützte ältere Schemata bis 11. |

Die HTTP-API bleibt bei `/v1`. Migration 011 legt `messages_by_namespace_id` auf `messages(namespace, id)` und `deduplication_by_message` auf `publish_deduplication(message_id)` an. Die Migrationszeit und der zusätzliche Speicherbedarf hängen von der Größe beider Tabellen ab. Miss Zeit und Platzbedarf vor dem Upgrade mit einer repräsentativen, separaten Kopie. Plane Platz für die Indizes, die anfallenden SQLite-Nebendateien und das Backup ein.

## Wartungsfenster

1. Erfasse den bisherigen Release-Stand, den unveränderlichen Image-Digest oder die lokale Image-ID und das aktuelle Schema. Lege die passenden Konfigurationsdateien und den Credential-Stand verschlüsselt und getrennt ab. Halte Pfade und Prüfwerte im Wartungsprotokoll fest.
2. Stelle das geprüfte Image für die Zielarchitektur und bei Bedarf das bisherige Image für den Rückweg bereit. Erfasse die neue Image-ID und die SDK-Paketidentität. [Release](RELEASE.md)
3. Pausiere Producer und Consumer kontrolliert. Warte auf laufende fachliche Seiteneffekte und Settlements. Erfasse ausstehende oder beim Client unbekannt gebliebene Operationen.
4. Stoppe den alten Broker geordnet und prüfe den Container-Exit. Das Speicherverzeichnis bleibt vollständig erhalten.
5. Sichere und prüfe den endgültigen Schema-10-Datenstand mit `ops/backup.sh`. Der Zeitpunkt nach Ende der Schreibaktivität definiert den Rückkehrpunkt.
6. Setze `SPOOL_IMAGE` für das Compose-Projekt auf den Kandidaten und starte ihn mit demselben Datenverzeichnis.
7. Prüfe Readiness, Schema 11, beide Indizes und einen kleinen Publish-, Receive- und Complete-Durchlauf mit einem Anwendungsschlüssel. Grenze die Probenachrichten klar ab. Prüfe anschließend einen weiteren Start.
8. Nimm die Clients nach bestandener Prüfung wieder auf.

Für das Beispiel läuft die alte Version in einem Container. Setze `legacy_container` auf dessen tatsächlichen Namen oder seine ID. Kapitel 59 verwendet SIGINT für geordnetes Herunterfahren. Bei einem nativ betriebenen Broker beende den Prozess entsprechend über seinen bisherigen Signal- oder Dienstpfad und warte auf dessen erfolgreichen Exit.

```sh
spool_compose() {
  docker compose --project-name spool --env-file /srv/spool/production.env -f ops/compose.production.yml "$@"
}
db=/srv/spool/data/spool.db
docker inspect "$legacy_container" --format 'image={{.Image}} reference={{.Config.Image}}'
test "$(docker inspect "$legacy_container" --format '{{.State.Running}}')" = true
sudo sqlite3 -batch -bail -readonly "$db" 'PRAGMA user_version;'

# Erst nach dem kontrollierten Pausieren der Clients ausführen.
docker stop --signal SIGINT --timeout 60 "$legacy_container"
test "$(docker inspect "$legacy_container" --format '{{.State.ExitCode}}')" = 0
test "$(sudo sqlite3 -batch -bail -readonly "$db" 'PRAGMA user_version;')" = 10
backup=$(sudo ./ops/backup.sh "$db" /srv/spool/backups)
printf '%s\n' "$backup"
sudo sha256sum "$backup"
test "$(sudo sqlite3 -batch -bail -readonly "$backup" 'PRAGMA user_version;')" = 10
```

Fahre bei einem fehlgeschlagenen Prüfschritt erst nach Klärung fort. Das Skript liest die Quelle über die Online Backup API und prüft die Kopie. Dieselbe Sicherungsmethode eignet sich auch im laufenden Betrieb. Eine ältere Online-Sicherung enthält nur den Stand ihres eigenen Sicherungszeitpunkts.

Nachdem die Variable `SPOOL_IMAGE` auf den Kandidaten geändert wurde:

```sh
spool_compose config --quiet
spool_compose up -d spool
curl --fail --silent --show-error --max-time 5 --retry-all-errors \
  --retry 15 --retry-delay 2 --retry-max-time 35 "https://$SPOOL_HOSTNAME/readyz"
test "$(sudo sqlite3 -batch -bail -readonly "$db" 'PRAGMA user_version;')" = 11
sudo sqlite3 -batch -bail -readonly "$db" \
  "SELECT name FROM sqlite_schema WHERE type='index' AND name IN
   ('messages_by_namespace_id','deduplication_by_message') ORDER BY name;"
```

Setze für den `curl`-Befehl `SPOOL_HOSTNAME` auch in der aktuellen Shell oder verwende die tatsächliche HTTPS-Adresse. Die Abfrage muss beide Indizes zeigen. Führe danach die fachliche Probe und einen erneuten geordneten Start durch. [Abnahme](ACCEPTANCE.md)

## Geprüfter Rückweg

Der alte Broker kann Schema 11 nicht öffnen. Verwende für den Rückwechsel das endgültige Schema-10-Backup aus Schritt 5 zusammen mit dem erfassten Kapitel-59-Image und dessen Konfiguration. Ein manuelles Zurücksetzen von `PRAGMA user_version` ersetzt diesen Rückweg nicht. Bei Rückkehr zu Kapitel 59 müssen Bind-Adresse und Bootstrap-Token-Quelle zur alten Binary passen. Die neue Produktions-Compose-Datei setzt eine Netzwerkbindung und einen Token-Dateipfad voraus, die erst Kapitel 60 unterstützt. Bewahre die frühere funktionierende Startkonfiguration zusammen mit dem Rückkehrpunkt auf.

Stoppe den Kandidaten geordnet. Stelle das Backup in einem zuvor unbenutzten Datenverzeichnis wieder her. Belasse den Datenstand des Kandidaten in seinem eigenen Verzeichnis. Prüfe den Restore isoliert, bevor das frühere Betriebssetup auf das wiederhergestellte Verzeichnis zeigt.

Alle späteren Datenbankänderungen fehlen im zurückgesetzten Stand. Dazu gehören nach dem Backup bestätigte Publishes, Completions sowie ausgesprochene Schlüsselwiderrufe. Stimme den Rückkehrpunkt mit Producer, Consumer und Schlüsselverwaltung ab. Sperre die Verwendung von Schlüsseln, deren Widerruf durch den Restore verloren ging, und widerrufe sie im Restore erneut vor der Freigabe.

## Restore-Probe auf separater Datenkopie

Wähle ein geprüftes Backup und das dafür passende Image beziehungsweise Binary. Beispiel für eine Wiederherstellung zum Kandidaten mit UID 10001:

```sh
restore_dir=$(sudo mktemp -d /srv/spool/restore.XXXXXXXX)
sudo chown 10001:10001 "$restore_dir"
sudo install -m 0600 -o 10001 -g 10001 "$backup" "$restore_dir/spool.db"
test "$(sudo sqlite3 -batch -bail -readonly "file:$restore_dir/spool.db?immutable=1" 'PRAGMA integrity_check;')" = ok
foreign_keys=$(sudo sqlite3 -batch -bail -readonly "file:$restore_dir/spool.db?immutable=1" 'PRAGMA foreign_key_check;')
test -z "$foreign_keys"
sudo sqlite3 -batch -bail -readonly "file:$restore_dir/spool.db?immutable=1" 'PRAGMA user_version;'
```

In einem neuen Verzeichnis gibt es keine vorhandenen WAL-/SHM-Dateien einer anderen Datenbank. Nutze `immutable=1` für diese Prüfungen vor dem ersten Start nur auf der eigenständigen Backup-Kopie. Eine aktive WAL-Datenbank wird anders gelesen.

Stelle die zum Backup passende Authorization-Konfiguration und die benötigten Zugangsdaten bereit. Isoliere die Probe von Produktionsclients und halte ausgehende Webhooks deaktiviert, damit zurückgesetzte Zustellungen keine produktiven Wirkungen auslösen. Verwende für OAuth2- oder Webhook-Proben ausdrücklich geeignete Testziele. Beispiel für eine isolierte Kandidaten-Instanz ohne Host-Port:

```sh
docker network create --internal spool-restore-check
docker run -d --name spool-restore-check --network spool-restore-check \
  --read-only --tmpfs /tmp --stop-timeout 60 \
  --mount "type=bind,src=$restore_dir,dst=/var/lib/spool" \
  --mount "type=bind,src=$restore_config,dst=/etc/spool,readonly" \
  --mount "type=bind,src=$restore_bootstrap,dst=/run/secrets/spool_bootstrap,readonly" \
  -e SPOOL_MODE=broker -e SPOOL_BIND_ADDR=127.0.0.1:3000 \
  -e SPOOL_BROKER_DB=/var/lib/spool/spool.db \
  -e SPOOL_API_TOKEN_FILE=/run/secrets/spool_bootstrap \
  -e SPOOL_AUTHORIZATION_CONFIG=/etc/spool/authorization.toml -e SPOOL_TELEMETRY=off \
  "$restore_image"
docker exec spool-restore-check curl --fail --silent --show-error --retry 10 \
  --retry-connrefused --retry-delay 1 http://127.0.0.1:3000/readyz
```

Setze `restore_config`, `restore_bootstrap` und `restore_image` auf die geprüften Werte. Führe die fachlichen HTTP-Proben aus der Instanz über `docker exec` und Loopback aus. Die Anwendungsauthentifizierung kann mit Test-API-Keys unabhängig von OAuth2 geprüft werden. Prüfe die erwarteten Nachrichten, erneut gesendete deduplizierte Publishes mit derselben Message-ID und das Verhalten vorhandener Leases vor und nach Ablauf. Vergleiche widerrufene und zum Sicherungszeitpunkt aktive Testschlüssel. Protokolliere die absichtlich erst nach der Sicherung erzeugten Änderungen und ihren Zustand im Restore. Die Testbefehle und erwarteten Ergebnisse stehen im [Abnahmeprotokoll](ACCEPTANCE.md#restore-probe).

Ein Consumer muss seinen Inbox-Stand und bereits ausgeführte externe Seiteneffekte mit dem wiederhergestellten Brokerstand abstimmen. IDs aus einer späteren, verlorenen Datenbankgeschichte reichen für den Schutz vor Wiederholung nicht aus. Dokumentiere die fachliche Rückabwicklung oder die Gegenmaßnahmen, bevor der Restore Produktionsverkehr erhält.
