# Crash-Konsistenz

Die Crash-Suite prüft die Persistenzgrenzen des Brokers mit echten Prozessabbrüchen. Der Parent führt jeden Fall fünfmal mit einer eigenen temporären SQLite-Datei aus. WAL und SQLite-Sidecars bleiben bis zum Ende des jeweiligen Falls am ursprünglichen Pfad.

## Ausführen

```sh
cargo build --release --locked
cargo test --release --locked crash_parent_ -- --ignored --nocapture --test-threads=1
```

Der Filter wählt sieben Parent-Tests aus. `crash_test_child` ist ein separater ignorierter Einstiegspunkt, den der Parent mit einem eindeutigen CrashPoint startet. Der Release-Smoke-Test verwendet `target/release/spool` beziehungsweise den Pfad aus `SPOOL_RELEASE_BINARY`. Bei einem angepassten Cargo-Zielverzeichnis kann `CARGO_TARGET_DIR` verwendet werden.

Der Test-Child signalisiert den erreichten Punkt über stdout, leert den Ausgabepuffer und blockiert auf seiner stdin-Pipe. Der Parent liest stdout fortlaufend und wartet höchstens 15 Sekunden je Signal. Dann beendet er ausschließlich den gestarteten Kindprozess und sammelt seinen Exit-Status ein. Unter Unix verifiziert er SIGKILL. Bei der Test-Binary prüft er zusätzlich, dass ein Rust-Destructor seine Markierungsdatei nicht geschrieben hat. Bei einem Testfehler übernimmt der Prozess-Guard das Aufräumen. Ein EOF auf der Kindprozess-Pipe führt zum Abbruch des Childs.

Der Publish-Test mit verlorener Antwort startet im Child Axum mit dem Broker-Router und StorageActor. Der Release-Smoke-Test verwendet einen lokalen Listener und eine temporäre AuthorizationPolicy. Er weist keinem externen Telemetrie-Endpunkt Daten zu. Die Prozess-Tests warten an Transaktionsgrenzen auf Signale und verwenden für Lease- und Retry-Zeitpunkte eine kontrollierte Uhr. Der Release-Smoke-Test beachtet bei HTTP 429 produktive `Retry-After`-Antworten.

## Integritätsprüfungen

Nach jedem primären Abbruch prüft der Parent SQLite mit `integrity_check` und `foreign_key_check`. Die Tests kontrollieren außerdem Version und Schema, fachliche Fan-out-Vollständigkeit, Deduplizierung, Zustandswechsel, Lease Ownership und die redundante Delivery-TTL ab Schema 10. Der aktuelle Migrationstest prüft die Upgrade-Pfade 9 → 11 und 10 → 11 vor und nach dem Commit. Er öffnet zuerst direkt mit `rusqlite::Connection`, damit der automatische Store-Start das beobachtete Schema nicht vorzeitig aktualisiert. Er prüft in Schema 11 auch die Retention-Indizes und den regulären Wiederanlauf.

Die Versuche decken SIGKILL und eine nach SQLite-Commit verlorene HTTP-Antwort ab. Ein Ausfall des Speichermediums, Stromverlust und Exactly-once-Verarbeitung liegen außerhalb des geprüften Modells.

## Historisches Testprotokoll aus Kapitel 59

Ausgeführt am 29. November 2026 auf macOS 27.2.1 mit Rust 1.99.0, gebündeltem SQLite 3.54.1 und .NET SDK 10.0.404. Alle folgenden Fälle liefen im Release-Profil. Die Zahlen in der letzten Spalte geben erfolgreiche Wiederholungen pro Fall an.

| Test und CrashPoint | Erwarteter und beobachteter permanenter Zustand | Wiederholungen |
| --- | --- | ---: |
| A · `AfterMessageInsert` | Der alte Bestand blieb vollständig erhalten. Die unterbrochene Veröffentlichung hinterließ keine neuen Zeilen. Der erneute Publish erzeugte genau eine Message, drei Deliveries und einen Deduplizierungseintrag. | 5/5 |
| A · `AfterFirstDeliveryInsert` | Die SQLite-Recovery verwarf die Message und die erste Delivery. Der alte Bestand blieb erhalten und der erneute Publish ergab den vollständigen Fan-out. | 5/5 |
| A · `BeforePublishCommit` | Message, kompletter Fan-out und Deduplizierungseintrag wurden gemeinsam verworfen. Der erneute Publish erzeugte alle erwarteten Zeilen. | 5/5 |
| B · `AfterPublishCommit` | Der HTTP-Aufruf verlor die Verbindung. Nach dem Wiederanlauf lieferte derselbe Publish HTTP 200 mit identischer Message-ID, Annahmezeit und Delivery-Anzahl. Veränderte Payload ergab `deduplication_conflict` und erzeugte keine zusätzliche Zeile. | 5/5 |
| C · `AfterReceiveCommit`, Versuch 1 | Owner A, Token, Attempt und Ablauf blieben erhalten. Bei 30.000 ms wurde der Retry geplant. Ab 31.000 ms erhielt Owner B dieselbe ID mit Versuch 2 und frischem Token. Der alte Token scheiterte für Complete, Renew und Abandon. | 5/5 |
| C · `AfterReceiveCommit`, Versuch 5 | Der fünfte Lease blieb zunächst erhalten und endete am exakten Ablaufzeitpunkt in `max_attempts`. | 5/5 |
| C · `AfterReceiveCommit`, TTL und Versuch 5 | Die TTL kappte die Lease-Dauer. Am gemeinsamen Ablaufzeitpunkt erhielt `ttl_expired` Vorrang vor `max_attempts`. | 5/5 |
| D · `AfterFirstBatchComplete` | Alle drei Deliveries blieben mit identischen Tokens, Ownern, Attempts und Ablaufzeitpunkten `leased`. | 5/5 |
| D · `AfterBatchCompleteCommit`, gültiger Batch | Alle drei Deliveries waren mit demselben Settlement-Zeitpunkt `completed` und hatten keine Lease-Felder mehr. | 5/5 |
| D · `AfterBatchCompleteCommit`, gemischter Batch | Genau die zwei gültigen Leases waren `completed`. Die Zeile des Eintrags mit falschem Token blieb unverändert `leased`. | 5/5 |
| E · `AfterFirstGroupSavepoint` | SQLite verwarf die offene Transaktion einschließlich des bereits freigegebenen ersten Savepoints. Alle Antwortkanäle waren am CrashPoint leer. | 5/5 |
| E · `AfterGroupCommit` | Zwei gültige Publishes mit je drei Deliveries waren vollständig persistent. Der konfliktbehaftete dritte Publish hinterließ keine zusätzlichen Zeilen. Alle Antwortkanäle waren am CrashPoint leer. | 5/5 |
| F · `BeforeMigrationCommit` | Die rohe SQLite-Verbindung sah Schema 9 und die ursprünglichen Daten. Der reguläre Store führte anschließend das Upgrade auf Schema 10 aus. | 5/5 |
| F · `AfterMigrationCommit` | Die rohe SQLite-Verbindung sah Schema 10 mit TTL-Spalte, Backfill, beiden Indizes und allen drei Triggern. Historische Daten und vorhandene Lease Owner blieben erhalten. | 5/5 |
| G · Release-Broker nach bestätigten HTTP-Operationen | Alle 100 Publish-Receipts je Lauf stimmten mit der Datenbank überein. Je zwei abgeschlossene und aktive Deliveries blieben erhalten. Nach dem Restart konnte der Consumer mit einem bestehenden Lease abschließen. Der widerrufene Key blieb gesperrt und die Ressourcenberechtigungen griffen. | 5/5 |

Alle 75 primären Abbrüche wurden als SIGKILL beobachtet. Bei allen 70 CrashPoint-Abbrüchen der Test-Binary fehlte anschließend die Destructor-Markierung. Alle SQLite-Integritätsprüfungen meldeten exakt `ok`, und jeder Fremdschlüsselcheck lieferte null Zeilen. Der Release-Smoke-Test beendete auch die fünf neu gestarteten Broker per SIGKILL und prüfte ihre Datenbanken erneut.

Die regulären 219 Rust-Tests und 18 .NET-Tests einschließlich der Broker-Integration waren erfolgreich. Formatprüfung, `cargo check`, Clippy mit `-D warnings` und der reguläre Release-Build waren ebenfalls erfolgreich. Die Marker `SPOOL_TEST_CRASH_POINT` und `SPOOL_CRASH_READY` fehlten in der regulären Release-Binary.
