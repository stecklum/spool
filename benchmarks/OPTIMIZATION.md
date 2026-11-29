# SPOOL Storage-Optimierung

Diese Messreihe vergleicht die vorhandene [Performance-Baseline](BASELINE.md) mit der Migration auf Schema 10, explizitem Batch-Complete und experimentellem Publish Group Commit. Die ursprünglichen [Baseline-Messdaten](results/baseline/) dienen als Referenz.

## Methodik

Die Läufe verwenden einen Apple M4 Pro mit 14 logischen CPUs und 24 GiB RAM, macOS 27.2.1 auf ARM64, lokales APFS, Rust 1.99.0, SQLite 3.54.1 und .NET SDK 10.0.404. Alle Messungen verwenden Release-Builds, persistentes WAL mit `synchronous=FULL`, das automatische SQLite-Checkpoint-Verhalten und Tokio `current_thread`. Der Broker arbeitet mit einem SQLite-Actor und 32 Channel-Plätzen. Die SDK-Prozessläufe verwenden die produktiven Limits, getrennte Producer- und Consumer-API-Keys und den lokalen Kestrel-OTLP-Endpunkt. Der Basis-Commit der Arbeitskopie ist `20cc42225f5b51186ae5e07b1187628967359071`.

- **Recovery.** Backlog und Payload wurden vor den Batching-Änderungen mit drei frischen Datenbanken je Szenario erneut gemessen. Der erste Receive der TTL-Recovery wird separat erfasst. [Einzelläufe](results/recovery-optimized/)
- **Batch-Complete.** SQLite vergleicht Einzel- und Batch-Complete bei identischer Receive-Größe. HTTP verarbeitet 640 vorbereitete Deliveries pro Lauf. Der HTTP-Client berücksichtigt explizite `rate_limited`-Antworten per `Retry-After`, und der Durchsatz enthält diese Wartezeit. Setup und Warm-up liegen außerhalb der Messung. Die Batch-Complete-Rate zählt bestätigte Deliveries pro Sekunde. Zwei Settlement-Modi wurden auch für SDK-B, SDK-C und SDK-D in je drei Prozessläufen verglichen. Beide SDK-Modi bestätigen den Warm-up-Auftrag per Einzel-Complete. [SQLite- und SDK-Einzelläufe](results/batch-complete/) · [HTTP-Einzelläufe](results/batch-complete/http/)
- **Group Commit.** Fünf paarweise Vergleiche mit Single und Grouped im selben Release-Build, jeweils 12.800 Nachrichten mit 1 KiB Payload. Single nutzt eine Transaktion pro Publish. Grouped verwendet nur bereits verfügbare Publish-Commands und höchstens 16 Commands oder 1 MiB pro Gruppe. Beide Modi verwenden Schema 10. Die Gruppenverteilung im JSON schließt das Warm-up aus. [Einzelläufe](results/group-commit/)

Tabellen zeigen den Median der jeweiligen Messgrößen. P99 wird pro Lauf nach Nearest Rank berechnet. SDK-Lifecycle-Latenzen einschließlich Drain stammen aus einer gemeinsamen Stichprobe aller bestätigten Deliveries pro Lauf. RSS ist der höchste beobachtete Wert im Sekundentakt. Die Stichproben erfassen keine garantierte Prozessspitze.

## SQLite-Abfragepläne

`EXPLAIN QUERY PLAN` für die tatsächlichen UPDATE-Statements auf gebündeltem SQLite 3.54.1 ergab für Queue und Subscription jeweils folgende Pläne. Der Regressionstest `optimized_recovery_preserves_delivery_semantics` überprüft beide Varianten.

```text
SEARCH deliveries USING INDEX deliveries_active_ttl
(namespace=? AND target_kind=? AND target_name=?
 AND subscription_name=? AND message_expires_at_unix_ms>?
 AND message_expires_at_unix_ms<?)

SEARCH deliveries USING INDEX deliveries_exhausted
(namespace=? AND target_kind=? AND target_name=?
 AND subscription_name=?)
```

## Reproduzieren

Für die ersten beiden Recovery-Benchmarks wird der Stand mit Migration 010 vor Batch-Complete verwendet. HTTP und SDK verwenden den Stand mit Batch-Complete. Die Group-Commit-Paare werden im selben aktuellen Test-Build ausgeführt. `--output` erlaubt eigene Ausgabeverzeichnisse. Der Prozess-Runner liest die SQLite-Version aus den Rust-Ergebnissen im selben Ausgabeverzeichnis.

```sh
python3 benchmarks/run.py rust --test benchmark_receive_with_large_backlog \
  --test benchmark_publish_payload_sizes --output /tmp/spool-measurements/recovery-optimized

python3 benchmarks/run.py rust --test benchmark_batch_complete \
  --output /tmp/spool-measurements/batch-complete
python3 benchmarks/run.py sdk --compare-settlement \
  --output /tmp/spool-measurements/batch-complete
python3 benchmarks/run.py rust --test benchmark_http_batch_complete \
  --output /tmp/spool-measurements/batch-complete/http

python3 benchmarks/run.py rust --runs 5 --test benchmark_actor_publish_group_commit \
  --output /tmp/spool-measurements/group-commit
```

Der SDK-Lastgenerator akzeptiert `--settlement-mode single` und `--settlement-mode batch`. Der Modus wirkt ausschließlich auf den Lastgenerator. Eine Batch-Abfrage kann trotz HTTP 200 einzelne `lease_lost`-Ergebnisse liefern. Das SDK meldet nach einer verlorenen Antwort weiterhin den unbekannten Ausgang.

## Messwerte

### Baseline und Optimierungen

| Metrik | Baseline | Optimiert |
| --- | ---: | ---: |
| Receive-P50, 10.000 Available (ms) | 0,97 | 0,42 |
| Receive-P50 nach TTL-Recovery (ms) | 2,93 | 0,43 |
| SQLite-Publish, 1 KiB (Messages/s) | 11 513,69 | 10 869,27 |
| SQLite Receive + Complete, Batch 100 (Deliveries/s) | 14 911,94 | 29 266,92 |
| Actor-Publish, 16 Producer (Messages/s) | 10 315,78 | 23 120,73 |
| SDK-B Lifecycle-P99 im Messfenster (s) | 3,05 | 1,01 |
| SDK-B Drain (s) | 2,72 | 0,86 |

### Recovery

| Available | Completed historisch | TTL abgelaufen | Baseline P50 µs | Optimiert P50 µs | Basis erster Recovery-Receive µs | Optimiert erster Recovery-Receive µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 000 | 0 | 0 | 460,17 | 414,38 | – | – |
| 10 000 | 0 | 0 | 973,54 | 422,58 | – | – |
| 1 000 | 10 000 | 0 | 448,88 | 419,50 | – | – |
| 1 000 | 0 | 10 000 | 2 925,04 | 426,71 | 19 928 | 21 006,62 |

### SQLite-Payload

| Bytes | Baseline Messages/s | Optimiert Messages/s | Δ % | Baseline P99 µs | Optimiert P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 | 12 096,83 | 11 743,07 | -2,92 | 167,88 | 128,67 |
| 1 024 | 11 513,69 | 10 869,27 | -5,60 | 146,67 | 228,46 |
| 65 536 | 3 803,50 | 4 294,83 | 12,92 | 4 946,79 | 3 616,88 |
| 262 144 | 1 286,23 | 1 521,26 | 18,27 | 8 288,29 | 4 980,83 |

### SQLite Receive + Complete

| Receive-Batch | Settlement | Receive-Tx | Complete-Tx | Deliveries/s | Receive-P99 µs | Complete-P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | single | 200 | 3 200 | 13 209,22 | 527,50 | 72,29 |
| 16 | batch | 200 | 200 | 22 720,38 | 523,96 | 298,75 |
| 100 | single | 32 | 3 200 | 14 416,95 | 2 087,21 | 71,75 |
| 100 | batch | 32 | 32 | 29 266,92 | 2 000,21 | 1 606 |

### HTTP Receive + Complete

| Profil | Settlement | Deliveries/s | Receive-Requests | Complete-Requests | Receive-429 | Settlement-429 | Complete-P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| standard | single | 19,65 | 40 | 672 | 0 | 32 | 1 004 419,29 |
| standard | batch | 299,76 | 40 | 42 | 0 | 2 | 1 005 986,75 |
| capacity | single | 5 237,35 | 40 | 640 | 0 | 0 | 183,67 |
| capacity | batch | 15 885,77 | 40 | 40 | 0 | 0 | 449,25 |

### SDK-Lifecycle und Settlement

| Workload | Settlement | Deliveries/s Messung | Complete-Requests | Completed gesamt | LeaseLost | Settlement-429 | P99 Messung s | P99 mit Drain s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK-B | single | 19,63 | 664 | 634 | 0 | 31 | 3,05 | 3,05 | 2,75 |
| SDK-B | batch | 21,10 | 332 | 637 | 0 | 15 | 1,01 | 1,01 | 0,86 |
| SDK-C | single | 19,40 | 692 | 633 | 0 | 59 | 3,06 | 3,06 | 3,55 |
| SDK-C | batch | 21,03 | 176 | 635 | 0 | 0 | 1,02 | 1,02 | 1,62 |
| SDK-D | single | 19,67 | 697 | 639 | 0 | 58 | 3,09 | 3,09 | 3,87 |
| SDK-D | batch | 21,27 | 168 | 642 | 0 | 0 | 1,03 | 1,03 | 0,97 |

### SDK-Prozessressourcen

| Workload | Settlement | CPU % Ø der Samples | RSS Peak MiB | DB nach Shutdown KiB | WAL Peak KiB | Offene Deliveries nach Drain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK-B | single | 0,46 | 17,56 | 1 072 | 4 047,61 | 0 |
| SDK-B | batch | 0,87 | 17,53 | 1 076 | 4 047,61 | 0 |
| SDK-C | single | 0,30 | 18,23 | 1 072 | 4 047,61 | 0 |
| SDK-C | batch | 0,41 | 17,91 | 1 072 | 4 047,61 | 0 |
| SDK-D | single | 0,98 | 29,91 | 41 512 | 4 107,96 | 0 |
| SDK-D | batch | 1,24 | 27,39 | 41 704 | 4 116,01 | 0 |

### Actor-Publish mit Group-Commit-Kontrolle

| Producer | Modus | Läufe | Messages/s | Publish-Tx | P50 µs | P99 µs | Größte beobachtete Gruppe |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | single | 5 | 10 332,53 | 12 800 | 91,38 | 142,58 | 1 |
| 1 | grouped | 5 | 9 849,05 | 12 800 | 93,71 | 346,54 | 1 |
| 4 | single | 5 | 10 086,29 | 12 800 | 376,38 | 939,25 | 1 |
| 4 | grouped | 5 | 15 810,33 | 4 949 | 241,71 | 996,08 | 4 |
| 16 | single | 5 | 10 113,81 | 12 800 | 1 508,92 | 2 206,12 | 1 |
| 16 | grouped | 5 | 23 120,73 | 1 526 | 631,29 | 2 012,37 | 16 |
| 32 | single | 5 | 9 958,24 | 12 800 | 3 082,29 | 3 982,04 | 1 |
| 32 | grouped | 5 | 25 782,54 | 800 | 1 119,50 | 2 858,92 | 16 |
| 64 | single | 5 | 9 969,16 | 12 800 | 6 405,62 | 7 536,58 | 1 |
| 64 | grouped | 5 | 25 160,57 | 801 | 2 303,67 | 4 444,17 | 16 |

## Einordnung

- **Recovery.** Nach der Recovery von 10.000 abgelaufenen Deliveries liegt das Receive-P50 bei 0,427 ms, nahe an den 0,414 ms der optimierten kleinen Queue. Bei 10.000 Available-Deliveries sinkt es ebenfalls, von 0,974 auf 0,423 ms. Der erste Receive, der 10.000 TTL-Transitions tatsächlich ausführt, stieg von 19,93 auf 21,01 ms. Der größere Nutzen liegt damit in den späteren Polls ohne Übergänge.
- **Publish-Trade-off.** Bei 1 KiB sinkt der Median-Durchsatz um 5,6 %. Das P99 steigt von 147 auf 228 µs. Bei größeren Payloads stieg der Median-Durchsatz in dieser Messreihe. Die Werte enthalten Dateisystem- und Checkpoint-Effekte und isolieren die Kosten des Inserts, des Triggers und des Indexes jeweils nicht.
- **SQLite-Batch-Complete.** Bei Receive-Batch 100 sinken die Complete-Transaktionen im direkten Vergleich von 3.200 auf 32. Der Durchsatz steigt von 14.417 auf 29.267 bestätigte Deliveries/s. Die höheren P99-Werte von Complete beziehen sich auf ganze Transaktionen mit bis zu 100 Einträgen. Jede Delivery wird weiterhin einzeln geprüft.
- **SDK.** Bei SDK-B fallen die medianen Settlement-Requests von 664 auf 332 und das Lifecycle-P99 einschließlich Drain von 3,05 auf 1,01 s. SDK-C und SDK-D verzeichnen mit Batch-Complete im Median keine Settlement-429-Antworten. In diesen Prozessläufen wurden nur erfolgreiche Settlements oder eindeutige Broker-Ablehnungen gezählt. Die fehlende Mehrdeutigkeit erlaubt, SDK-Settlement-Versuche direkt als ausgesendete Requests zu bilanzieren. Alle 18 SDK-Läufe enden ohne offene Deliveries und ohne LeaseLost. Der Batch verschiebt den Engpass hin zum Publish-Budget, sodass der Durchsatz weniger stark steigt als die Latenz fällt.
- **Ressourcen.** Beim Vergleich der SDK-Modi bleiben die SQLite-Dateigrößen innerhalb desselben Payload-Profils nahe beieinander. Für SDK-D wurden 29,91 MiB RSS im Einzelmodus und 27,39 MiB im Batchmodus beobachtet. Die gemessene CPU-Anzeige steigt in allen drei Batch-Profilen, bei gleichzeitig mehr bestätigten Deliveries pro Sekunde. Die Prozessstichproben liefern keine isolierte CPU-Kostenmessung je Delivery.
- **HTTP-Request-Budget.** Ein Durchlauf mit 640 vorbereiteten Deliveries benötigt im Capacity-Profil 640 einzelne Complete-Requests oder 40 Complete-Batches. Der Durchsatz steigt von 5.237 auf 15.886 Deliveries/s. Im Standardprofil fällt die Zahl der Settlement-429-Antworten im Median von 32 auf 2. Die knapp 300 Deliveries/s im kurzen Standard-Batch-Lauf enthalten den anfänglich vollen Token Bucket. Die ideale Dauergrenze liegt bei 160 Deliveries/s für vollständig gefüllte Receive- und Complete-Batches bei 20 Consumer-Requests/s.
- **Group Commit.** Bei 16 Producern steigt der Median des gepaarten Vergleichs von 10.114 auf 23.121 Publishes/s, während die äußeren Publish-Transaktionen von 12.800 auf 1.526 sinken. Ab 32 Producern werden regelmäßig 16 Commands gemeinsam verarbeitet. Bei einem Producer entstehen ausschließlich Einsergruppen. Hier fällt der Durchsatz von 10.333 auf 9.849 Publishes/s und das P99 steigt von 143 auf 347 µs. Diese Messung stützt Group Commit bei hoher Nebenläufigkeit und zeigt den Zusatzaufwand bei geringem Zulauf. Der experimentelle Modus ist über den Rust-Test-Actor verfügbar.
