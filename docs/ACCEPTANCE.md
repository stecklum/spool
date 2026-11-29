# End-to-End-Abnahme auf Ubuntu

## Kandidat und Nachweisstand

| Merkmal | Wert |
| --- | --- |
| Broker und Paket | `1.0.0-rc.1` |
| HTTP-API | `/v1` |
| Zielschema | 11 |
| Ausgangspunkt der Upgrade-Probe | Kapitel 59, Broker `0.1.0`, Schema 10 |
| Commit, Toolchain, Image-ID und Paketprüfung | [Release](RELEASE.md) |
| Ubuntu-Zielhost, Architektur, TLS-Endpunkt und Zeitpunkt | Ausstehend |
| Status der Zielhost-Abnahme | Ausstehend. Es steht kein Zugang zum vorgesehenen Ubuntu-Host und dessen Traefik bereit. |

Die nachstehenden Szenarien verwenden den genannten Kandidaten. Bei einem neuen Kandidaten oder stabilen Release erfasse erneut die tatsächliche Version, den Commit, Image-ID oder Registry-Digest, Architektur und SHA-256 des verwendeten Pakets. Speichere Zeitpunkte in UTC, bereinigte HTTP-Status und Laufzeiten, fachliche IDs sowie die Pfade zu Testberichten. Lasse API-Keys, Bootstrap- und Lease-Tokens aus den Aufzeichnungen heraus.

## Szenarien

| Szenario | Ablauf und erwartetes Ergebnis | Beobachtet auf Ubuntu |
| --- | --- | --- |
| Leere Erstinstallation | Zwei Starts gemäß [README](../README.md#bootstrap) mit leerem persistenten Verzeichnis. Bootstrap legt die Ressourcen an. Die zweite Instanz lädt die Konfiguration. UID und GID sind 10001, das Secret ist lesbar und das Root-Dateisystem schreibgeschützt. | Ausstehend |
| HTTPS und Readiness | `curl` prüft die Zertifikatskette und den Hostnamen mit dem üblichen Trust Store. `/readyz` gibt HTTP 200 zurück. | Ausstehend |
| API-Key | Publish ergibt 201, Receive 200 mit erwarteter Message-ID, Complete 204. | Ausstehend |
| Fehlende Berechtigung | Der gültige Anwendungsschlüssel erhält beim Zugriff auf `queue:restricted` HTTP 403. | Ausstehend |
| Widerrufener Key | Bootstrap widerruft einen separaten Schlüssel. Ein neuer Publish mit diesem Schlüssel erhält HTTP 401. | Ausstehend |
| Topic mit mehreren Subscriptions | Ein Publish mit `work.requested` erzeugt zwei Deliveries. Beide Subscriptions erhalten ihre eigene Delivery zur selben Message-ID und bestätigen sie unabhängig. | Ausstehend |
| 30-Sekunden-Long-Poll | Leeres Ziel über die öffentliche HTTPS-Adresse abfragen. Die Antwort ist HTTP 200 mit leerer Liste nach rund 30 Sekunden. Effektives Proxy- und Clientbudget jeweils 60 Sekunden. | Ausstehend |
| Container neu erstellen | Eine bestätigte, noch nicht abgeschlossene Nachricht im Verzeichnis lassen. Der neue Container erhält sie. Der gleiche deduplizierte Publish ergibt 200 und die ursprüngliche Message-ID. | Ausstehend |
| SIGTERM bei laufender Anfrage | Einen Long Poll starten und den Container per Compose stoppen. Exit 0 und Dauer innerhalb 60 Sekunden. Dieselbe Datenbank lässt sich danach wieder öffnen. | Ausstehend |
| Collector nicht erreichbar | Testcontainer mit unerreichbarem OTLP-Endpunkt meldet Readiness und bestätigt Publish. SIGTERM während eines weiteren Long Polls führt zu Exit 0 innerhalb 60 Sekunden. | Ausstehend |
| Altes Alters-Gauge nach Leeren | Queue zunächst altern lassen und leeren. Der nächste frische Snapshot meldet null Pending und `oldestPendingAgeMs: null`. Altersalarm und Panel zeigen keinen Wert für die Queue, auch solange die Rohmetrik noch sichtbar ist. | Ausstehend |
| Retention | Großer eigener Testbestand bestätigt Kandidatenreihenfolge, Schutz, Limits und geeignete Indexpfade. Lauf und EXPLAIN-Ausgabe werden erfasst. [Retention](RETENTION.md) | Ausstehend |
| Upgrade 10 → 11 | Separater Schema-10-Datenbestand mit nicht abgeschlossener Nachricht, Deduplizierung und Schlüsseln. Nach dem [Upgrade](UPGRADE.md#wartungsfenster) bleiben Daten erhalten, beide Indizes sind vorhanden und erneuter Start gelingt. | Ausstehend |
| Restore | Isolierte Kopie des Backups enthält erwartete Nachrichten, Deduplizierung und Leases. Key-Status entspricht dem Sicherungszeitpunkt. Die absichtlichen Änderungen danach fehlen. | Ausstehend |
| NuGet-Paketprobe | Separates Projekt mit isoliertem Cache lädt das gepackte SDK, veröffentlicht, empfängt und bestätigt. Ein absichtlicher Deduplizierungskonflikt ergibt den dokumentierten Fehler. | Ausstehend |

## Vorbereitung

Verwende für den Lauf ein eigenes Compose-Projekt, ein separates leeres Datenverzeichnis, einen eigenen Test-Hostnamen mit regulärem Zertifikat sowie Test-Konfiguration und Test-Keys. Führe die [Erstinstallation](../README.md#installation) dafür mit den abweichenden Pfaden und dem Projektnamen durch. Wenn derselbe Traefik bereits einen SPOOL-Broker bedient, verwende für die Probe einen separaten Traefik oder eindeutige Testnamen für Router und Service in den Labels. Nutze auf dem Zielhost `uname -m` und überprüfe die Plattform am tatsächlich betriebenen Image. Dokumentiere Reichweite und Namensauflösung des Traefik- und Collector-Netzes.

Setze die Shell-Helfer `spool_compose` und `admin` wie im README auf dieses Projekt und auf sein Secret. Die folgenden Befehle übernehmen die dort angelegten Ressourcen im Namespace `demo` und den API-Key aus `SPOOL_CLIENT_API_KEY`. `base` ist die tatsächliche HTTPS-Adresse. Lege den Evidenzordner mit eingeschränkten Rechten an. Bewahre darin nur bereinigte Ausgaben auf.

```sh
umask 077
set -o pipefail
version=1.0.0-rc.1
uname -m
cid=$(spool_compose ps -q spool)
docker inspect "$cid" --format 'id={{.Id}} image={{.Image}} read_only={{.HostConfig.ReadonlyRootfs}}'
docker image inspect "$(docker inspect "$cid" --format '{{.Image}}')" \
  --format '{{.Id}} {{.Os}}/{{.Architecture}} {{.Config.User}}'
spool_compose exec -T spool sh -c 'test "$(id -u):$(id -g)" = 10001:10001 &&
  test -r /run/secrets/spool_bootstrap && test -w /var/lib/spool'
curl --fail --silent --show-error -w '\nstatus=%{http_code} verify=%{ssl_verify_result}\n' "$base/readyz"
```

Rufe die fachlichen Proben mit dem Anwendungsschlüssel auf. Der Helfer erwartet den Schlüssel als erstes Argument, den erwarteten HTTP-Status als zweites und den Namespace-Pfad als drittes Argument. Er gibt den Body aus. Fange Antworten mit Leases in einer Shell-Variablen ab.

```sh
call() {
  local credential=$1 expected=$2 endpoint=$3 result status
  shift 3
  result=$(printf 'Authorization: Bearer %s\n' "$credential" |
    curl --silent --show-error --max-time 60 --header @- \
      --header 'Content-Type: application/json' -w '\n%{http_code}' \
      "$base/v1/namespaces/demo/$endpoint" "$@") || return
  status=${result##*$'\n'}
  if [ "$status" != "$expected" ]; then
    printf 'HTTP %s erwartet, %s empfangen\n' "$expected" "$status" >&2
    return 1
  fi
  printf '%s\n' "${result%$'\n'*}"
}
make_publish() {
  jq -nc --arg target "$1" --arg key "$2" --arg kind "${3:-queue}" --arg subject "${4:-jobs.requested}" \
    '{target:{kind:$kind,name:$target},subject:$subject,contentType:"text/plain",
      payloadBase64:"YWNjZXB0YW5jZQ==",deduplicationKey:$key}'
}
finish() {
  local delivery=$1 id settlement
  id=$(printf '%s' "$delivery" | jq -er .deliveryId) || return
  settlement=$(printf '%s' "$delivery" | jq -ce '{leaseToken:.lease.token}') || return
  call "$SPOOL_CLIENT_API_KEY" 204 "deliveries/$id/complete" --data "$settlement"
}
test_run="rc1-$(date -u +%Y%m%dT%H%M%S)"
jobs='{"target":{"kind":"queue","name":"jobs"},"waitMs":0}'
```

## HTTPS, API-Key und Fan-out

```sh
receipt=$(call "$SPOOL_CLIENT_API_KEY" 201 publish --data "$(make_publish jobs "$test_run-jobs")")
message_id=$(printf '%s' "$receipt" | jq -er 'select(.outcome=="created") | .messageId')
delivery=$(call "$SPOOL_CLIENT_API_KEY" 200 receive --data "$jobs" |
  jq -ce --arg id "$message_id" '.deliveries[] | select(.message.messageId==$id)')
finish "$delivery"

call "$SPOOL_CLIENT_API_KEY" 403 publish --data "$(make_publish restricted "$test_run-denied")"

revoked=$(admin "$base/v1/namespaces/demo/api-keys" --data '{"application":"dotnet-demo"}')
revoked_id=$(printf '%s' "$revoked" | jq -er .keyId)
revoked_key=$(printf '%s' "$revoked" | jq -er .apiKey)
admin -X POST "$base/v1/namespaces/demo/api-keys/$revoked_id/revoke"
call "$revoked_key" 401 publish --data "$(make_publish jobs "$test_run-revoked")"
unset revoked revoked_key delivery

topic_receipt=$(call "$SPOOL_CLIENT_API_KEY" 201 publish --data "$(make_publish work "$test_run-topic" topic work.requested)")
topic_id=$(printf '%s' "$topic_receipt" | jq -er 'select(.deliveryCount==2) | .messageId')
audit=$(call "$SPOOL_CLIENT_API_KEY" 200 receive --data '{"target":{"kind":"subscription","topic":"work","subscription":"audit"}}' |
  jq -ce --arg id "$topic_id" '.deliveries[] | select(.message.messageId==$id)')
archive=$(call "$SPOOL_CLIENT_API_KEY" 200 receive --data '{"target":{"kind":"subscription","topic":"work","subscription":"archive"}}' |
  jq -ce --arg id "$topic_id" '.deliveries[] | select(.message.messageId==$id)')
test "$(printf '%s' "$audit" | jq -er .deliveryId)" != "$(printf '%s' "$archive" | jq -er .deliveryId)"
finish "$audit"
finish "$archive"
unset audit archive
```

## Long Poll und Container-Neuerstellung

Vergewissere dich, dass die Test-Queue leer ist. Führe den Long Poll einmal ohne parallelen Stop aus und protokolliere die Laufzeit und HTTP-Antwort.

```sh
long_poll='{"target":{"kind":"queue","name":"jobs"},"waitMs":30000}'
time call "$SPOOL_CLIENT_API_KEY" 200 receive --data "$long_poll" | jq -e '.deliveries == []'

pending=$(make_publish jobs "$test_run-restart")
before=$(call "$SPOOL_CLIENT_API_KEY" 201 publish --data "$pending")
old_cid=$(spool_compose ps -q spool)
spool_compose up -d --force-recreate spool
new_cid=$(spool_compose ps -q spool)
test "$old_cid" != "$new_cid"
curl --fail --silent --show-error --retry 15 --retry-delay 2 "$base/readyz"
replay=$(call "$SPOOL_CLIENT_API_KEY" 200 publish --data "$pending")
test "$(printf '%s' "$before" | jq -er .messageId)" = "$(printf '%s' "$replay" | jq -er 'select(.outcome=="existing") | .messageId')"
resumed=$(call "$SPOOL_CLIENT_API_KEY" 200 receive --data "$jobs" |
  jq -ce --arg id "$(printf '%s' "$before" | jq -er .messageId)" '.deliveries[] | select(.message.messageId==$id)')
finish "$resumed"
unset resumed
```

## Echter SIGTERM und unerreichbarer Collector

Lasse die Queue nach dem vorigen Durchlauf leer. Starte den Long Poll in einem Terminal. Warte im zweiten Terminal bis die Anfrage läuft und sende über Docker Compose das konfigurierte Stoppsignal SIGTERM. Prüfe den tatsächlichen Container-Exit und die Zeit bis zum Stop. Anschließend öffnet derselbe Container dieselbe persistente Datenbank erneut.

```sh
cid=$(spool_compose ps -q spool)
started=$(date +%s)
spool_compose stop spool
elapsed=$(($(date +%s) - started))
printf 'stop_seconds=%s\n' "$elapsed"
test "$elapsed" -le 60
test "$(docker inspect "$cid" --format '{{.State.ExitCode}} {{.State.OOMKilled}}')" = '0 false'
spool_compose start spool
curl --fail --silent --show-error --retry 15 --retry-delay 2 "$base/readyz"
```

Wiederhole mit `SPOOL_TELEMETRY=otlp` und `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1` in der Compose-Variablendatei des Testprojekts. Übernimm die Änderung mit `up -d`, verifiziere Readiness und führe einen neuen Publish samt Receive und Complete aus. Prüfe, dass der Exportfehler in lokalen Logs erkennbar ist. Stoppe mit obigem Signalpfad während eines neuen Long Polls. Erfasse Laufzeit, Exit und nachfolgende Readiness. Aktiviere anschließend wieder den vorgesehenen Collector-Endpunkt. Prüfe zusätzlich den lokalen Log-Ausstoß eines Laufs mit `SPOOL_TELEMETRY=off`.

## Monitoring und Retention

Bestätige die sichtbare `spool_broker_ready`-Metrik und die Aktualisierung von `spool_broker_target_deliveries` für `demo/queue:jobs` im bestehenden Prometheus. Prüfe gegebenenfalls OAuth2 gegen den konfigurierten JWKS-Endpunkt und bestätige eine Webhook-Zustellung an ein Testziel.

Veröffentliche einen eindeutigen Test-Publish ohne parallelen Consumer. Warte, bis für `namespace="demo", target="queue:jobs"` im Snapshot ein Alter größer als 60 Sekunden sichtbar ist und `MessageTooOld` aktiv wird. Erfasse Rohmetrik, Backlog und Alarm. Empfange und bestätige die Nachricht. Nach dem nächsten frischen Snapshot und darauf folgenden Scrape erfasse den Backlogwert 0, die API-Antwort von `admin "$base/v1/operations/statistics"` und die Auswertung der tatsächlichen Dashboard- und Alarmabfragen. Die API meldet `oldestPendingAgeMs: null`. Wenn der Collector während der Probe den vorherigen Alterswert noch exponiert, zeichne dessen gleichzeitige Sichtbarkeit mit dem bereits verschwundenen Alarm und Panelwert auf.

Führe im Quellstand die Regeltests und den gezielten Retention-Nachweis aus. Der Retention-Test verwendet eine eigene SQLite-Testdatenbank. Erfasse die Ausgaben und die absichtlich entfernten und erhaltenen Stichproben. Führe die Prune-Operationen ausschließlich auf dem abgegrenzten Testbestand aus.

```sh
(cd ops/prometheus && promtool check rules spool-alerts.yml && promtool test rules spool-alerts.test.yml)
cargo test --release --locked broker::store::retention -- --nocapture
```

## Upgrade-Probe

Verwende den Kapitel-59-Broker auf einem separaten Datenverzeichnis. Lege Namespace, Queue und Schlüssel an und lasse einen bestätigten deduplizierten Publish ohne Complete in der Queue. Erfasse Message-ID und alten Schema-Wert. Führe den [Wartungsablauf](UPGRADE.md#wartungsfenster) auf diesen Testdaten mit dem echten Backup-Skript aus. Vergleiche nach der Migration das deduplizierte Receipt mit der ursprünglichen ID. Verarbeite und bestätige die Message mit dem zuvor ausgestellten Anwendungsschlüssel. Prüfe beide Indexnamen und starte erneut. Dokumentiere die alte und neue Image-ID beziehungsweise Binary-Identität, Datenbankgröße, Dauer und Prüfergebnisse. Prüfe den Rückweg mit dem alten Binary und einer isolierten Kopie des Schema-10-Backups.

## Restore-Probe

Erzeuge einen markierten Testbestand im Restore-Quellprojekt. Erfasse die Message-ID eines deduplizierten Publish, dessen Delivery-ID und das öffentliche Ablaufdatum seines aktiven Leases. Widerrufe einen Test-Key vor dem Backup. Belasse einen zweiten Test-Key zu diesem Zeitpunkt aktiv. Erstelle das geprüfte Backup, widerrufe anschließend den zweiten Schlüssel, bestätige die Delivery und veröffentliche noch eine separat markierte Nachricht. Halte nur IDs und Zeitpunkte fest.

Stelle das Backup wie im [Restore-Ablauf](UPGRADE.md#restore-probe-auf-separater-datenkopie) wieder her. Prüfe vor dem Start des Restores Datenbankintegrität, Fremdschlüssel, Schema und den Lease-Zustand, zum Beispiel mittels `SELECT id, state, lease_expires_at_unix_ms FROM deliveries WHERE id=<Delivery-ID>;` mit der zuvor erfassten, numerischen ID. Verwende dafür die separate Backup-Kopie. Starte danach die isolierte Instanz und führe folgende Fachproben aus:

1. Sende denselben deduplizierten Publish erneut. Erwarte HTTP 200 mit der ursprünglichen Message-ID und dasselbe Annahmedatum.
2. Prüfe, dass die nach dem Backup veröffentlichte Nachricht fehlt. Vor Lease-Ablauf darf kein neuer Lease für die reservierte Delivery entstehen. Nach Ablauf und Retry-Verzögerung erwarte dieselbe Delivery-ID, einen erhöhten Attempt-Zähler und einen neuen Lease-Token. Bestätige die Delivery im Restore.
3. Prüfe die Authentifizierung beider Schlüssel. Der vor dem Backup widerrufene Schlüssel liefert HTTP 401. Der erst nach dem Backup widerrufene Schlüssel ist im Restore zunächst aktiv. Vergleiche mit der administrativen API-Key-Liste.
4. Halte die Unterschiede zum Stand nach dem Backup fest. Beende die isolierte Instanz geordnet und belasse Backup und Produktivdaten getrennt.

Der automatisierte Gegencheck verwendet zwei reale Broker-Prozesse und eine getrennte Backup-Kopie.

```sh
cargo test --release --locked broker_backup_can_be_restored_consistently -- --ignored --nocapture
```

## NuGet-Paketprobe

Führe die Probe über die echte HTTPS-Adresse mit einer ausschließlich für diese Abnahme bereitgestellten, leeren Queue und dem passenden Anwendungsschlüssel aus. Das Beispiel verwendet dafür `demo/jobs` aus dem Testprojekt. Verwende das zum Image gehörige lokale Paket aus dem Kandidatenlauf.

```sh
sha256sum artifacts/nuget/Spool.Client.1.0.0-rc.1.nupkg
export SPOOL_PACKAGE_PROBE_URL="$base"
export SPOOL_PACKAGE_PROBE_NAMESPACE=demo
export SPOOL_PACKAGE_PROBE_QUEUE=jobs
export SPOOL_PACKAGE_PROBE_API_KEY="$SPOOL_CLIENT_API_KEY"
bash sdk/dotnet/Spool.PackageProbe/run.sh artifacts/nuget 1.0.0-rc.1
unset SPOOL_PACKAGE_PROBE_API_KEY
```

Protokolliere die aufgelöste Paketversion, Publish, Receive und Complete sowie die erfolgreich erkannte Deduplizierungskollision. Der PackageReference-Verbrauch verwendet einen eigenen NuGet-Paketcache. Vermerke bei geänderten Paketinhalten die neu gepackte Kandidatenversion. Gib die stabile Version nach erfolgreicher Kandidatenabnahme frei und wiederhole die Artefaktprüfung für die daraus entstandenen Dateien.
