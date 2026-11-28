# SPOOL Performance-Baseline aus Kapitel 56

Die Messreihe vom 28. November 2026 erfasst SQLite, StorageActor, HTTP und den Nachrichtenlebenszyklus aus Sicht des .NET-SDKs. Jede Tabellenkennzahl fasst drei unabhängige Release-Läufe als Median zusammen. Latenzperzentile wurden je Lauf nach Nearest Rank berechnet. Das ausgewiesene P99 ist der Median dieser drei P99-Werte. Die einzelnen Läufe enthalten auch Sample-Anzahl, Mittelwert, Maximum und Zähler. [JSON-Einzelläufe](results/baseline/)

## Messumgebung

| Eigenschaft | Messumgebung |
| --- | --- |
| Hardware | Apple M4 Pro, 14 logische CPUs, 24 GiB RAM |
| Betriebssystem | macOS 27.2.1, ARM64 |
| Toolchains | Rust 1.99.0, .NET SDK 10.0.404 |
| SQLite | 3.54.1, gebündelt, persistente Datei auf lokalem APFS |
| Durability | WAL, `synchronous=FULL`, automatischer SQLite-Checkpoint wie im Broker |
| Runtime | Tokio `current_thread`, dedizierter SQLite-Thread, Actor-Channel mit 32 Plätzen |
| Gemessener Produktionsstand | Commit `b2a349c696518ed5826f39b2cffd7057f85f3268`, ergänzt um die Benchmark-Infrastruktur |
| Telemetrie im Broker-Prozess | `RUST_LOG=spool=info`, lokaler Kestrel-Endpunkt quittiert OTLP/gRPC über HTTP/2 |
| Telemetrie in Rust-Tests | In-Process-Testserver ohne gestarteten Runtime-OTLP-Exporter |

## Messgrenzen

- Jede Kombination startet mit einer frischen Datenbankdatei. Setup, Warm-up, Messung, Drain, Integritätsprüfung und Reporting werden getrennt erfasst. SDK und separater HTTP-Prozess behalten abgeschlossene Warm-up-Operationen im Datenbank-Snapshot. Ihre Durchsatz- und Latenzwerte beginnen erst danach.
- SQLite, Actor und HTTP Capacity verwenden Closed Loop. Die Durchsatzdauer bei parallelen Producern reicht vom gemeinsamen Start bis zum letzten Ergebnis. Bei SQLite-Receive und beim gemischten Actor-Workload reicht sie bis zum letzten Complete. Leere Actor-Receives erhalten eine eigene Latenzverteilung.
- HTTP Standard plant Starts über 30 Sekunden unabhängig von ausstehenden Antworten. Bei verpasstem Zeitschlitz oder belegter Generator-Kapazität wird der Start gezählt und übersprungen. Latenz beginnt beim geplanten Start und endet mit der ausgewerteten Antwort. HTTP 429 wird nach Broker-Fehlercode erfasst. Nachlaufende Antworten werden separat über `drainMs` erfasst. Die Rate bezieht sich auf den angebotenen 30-Sekunden-Workload einschließlich seiner Antworten im Drain.
- HTTP Capacity setzt Rate und Burst auf jeweils 100.000, ausschließlich über den vorhandenen Rust-Test-Einstieg. Credential-Prüfung, Ressourcenberechtigungen, Semaphoren, Body-Limits und Datenbanktransaktionen sind aktiv. Die JWTs sind mit der RSA-Testfixture signiert. Signaturerstellung und initialer JWKS-Download liegen vor der Messung.
- HTTP Standard und das SDK verwenden die Broker-Limits von 100 Requests/s global und 20 Requests/s je Anwendung mit Bursts von 200 und 40. Das zusätzliche Standard-Szenario mit sechs Anwendungen und 120 Starts/s überschreitet gezielt auch das globale Limit. Der zusätzliche Open-Loop-Lauf im separaten Broker-Prozess ordnet CPU und Speicher einem eigenen PID zu.
- Der SDK-Lifecycle beginnt unmittelbar vor Publish und endet mit der gültigen Complete-Antwort. Ausschlaggebend für die Zuordnung zur Mess- oder Drain-Phase ist der Zeitpunkt der Antwort. Producer und Consumer besitzen verschiedene API-Key-Anwendungsidentitäten. Alle Producer-Tasks teilen sich dieselbe Producer-Identität. Entsprechendes gilt für die Consumer-Tasks. Der Drain ist auf 45 Sekunden begrenzt. Offene Deliveries werden zusätzlich über SQLite erfasst.
- Ressourcenwerte stammen aus `ps` und Dateigrößen-Snapshots. `ps` liefert CPU-Prozent nach Betriebssystem-Semantik und RSS in KiB. Das planmäßige Abtastintervall beträgt eine Sekunde. RSS-Spitzen zwischen Stichproben können fehlen. Der Messende-Snapshot während des SDK-Drains erfasst den Zustand, sobald der Runner den Phasenmarker erhält. Die Dateigrößen nach Shutdown folgen auf das reguläre Schließen der SQLite-Verbindung.

## Reproduzieren

Die Befehle benötigen Rust, Python 3 und ein .NET-10-SDK. Der Prozess-Runner unterstützt macOS und Linux. Die Standardläufe verwenden drei Wiederholungen und laufen nacheinander.

```sh
python3 benchmarks/run.py rust
python3 benchmarks/run.py process
python3 benchmarks/report.py
```

Für eine neue Messreihe dieselbe separate Ausgabe mit `--output` an beide Aufrufe von `run.py` und mit `--results` an `report.py` übergeben. `--dotnet` wählt bei Bedarf einen bestimmten .NET-Host. Der Prozess-Runner richtet frische Datenbanken, Loopback-Broker und je Workload passende API-Keys ein. Er stoppt Broker und lokalen OTLP-Endpunkt nach der Messung kontrolliert.

Für einen SDK-Lauf gegen einen bereits eingerichteten Broker wird eine leere Queue benötigt. `SPOOL_BENCH_PRODUCER_API_KEY` und `SPOOL_BENCH_CONSUMER_API_KEY` werden als Environment-Variablen aus der lokalen Secret-Quelle gesetzt. Die beiden Anwendungsidentitäten brauchen Publish- beziehungsweise Consume-Berechtigung für diese Queue.

```sh
dotnet run --project sdk/dotnet/Spool.Client.Benchmarks --configuration Release -- \
  --address http://127.0.0.1:3000 --namespace benchmark --queue jobs \
  --payload-bytes 1024 --producers 4 --consumers 2 --batch 16 \
  --seconds 30 --drain-seconds 45
```

## Messergebnisse

Die Tabellen sind mit `python3 benchmarks/report.py` reproduzierbar. Eine leere Statistik erscheint als „–“. Durchsatz und Latenz beziehen sich auf die jeweils bezeichnete Operation. Bei 32 Receive-Batches entspricht das P99 bereits dem Maximum eines Laufs.

### Historische Benchmarks erneut gemessen

| Workload | Läufe | Dauer ms | Messages/s | P50 µs | P95 µs | P99 µs | Max µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Low-Level INSERT (Kapitel 39) | 3 | 303,99 | 16 447,83 | 53,75 | 79,92 | 180,08 | 1 171,29 |
| Low-level INSERT | 3 | 266,37 | 18 771,05 | 48,21 | 69,46 | 103,75 | 777,46 |
| Queue-Publish | 3 | 428,54 | 11 667,58 | 79,46 | 102,17 | 138,04 | 759,42 |
| Topic-Publish (3 Subscriptions) | 3 | 554,01 | 9 025,14 | 102,54 | 129,96 | 580 | 1 136 |
| Topic-Publish (10 Subscriptions) | 3 | 1 004,58 | 4 977,23 | 179,71 | 224,50 | 982,21 | 3 678,42 |
| Queue-Publish (eindeutiger Dedup-Key) | 3 | 545,85 | 9 159,97 | 98,38 | 132,46 | 568,33 | 1 893,04 |

### SQLite-Payload

| Payload Bytes | Läufe | Messages/s | MiB/s | P50 µs | P95 µs | P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 3 | 12 096,83 | 1,48 | 77,58 | 100,50 | 167,88 |
| 1 024 | 3 | 11 513,69 | 11,24 | 80,17 | 100,04 | 146,67 |
| 65 536 | 3 | 3 803,50 | 237,72 | 147,04 | 238,92 | 4 946,79 |
| 262 144 | 3 | 1 286,23 | 321,56 | 344,42 | 5 331,33 | 8 288,29 |

### SQLite-Receive und Complete

| Batch | Läufe | Receive-Tx | Completed/s | Receive P50 µs | Receive P95 µs | Receive P99 µs | Complete P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 3 200 | 3 185,11 | 262,46 | 343,75 | 395,62 | 74,62 |
| 16 | 3 | 200 | 12 318,33 | 511,71 | 633,50 | 781,67 | 74,58 |
| 100 | 3 | 32 | 14 911,94 | 1 855 | 1 971,46 | 2 092,75 | 69,92 |

### SQLite-Backlog, Batch 16

| Available | Completed vor Lauf | Abgelaufene TTL | Läufe | Completed/s | Receive P50 µs | Receive P95 µs | Receive P99 µs | Erster Recovery-Receive µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 000 | 0 | 0 | 3 | 13 145,41 | 460,17 | 531,75 | 572,04 | – |
| 10 000 | 0 | 0 | 3 | 8 581,82 | 973,54 | 1 335,42 | 1 756,42 | – |
| 1 000 | 10 000 | 0 | 3 | 13 517,81 | 448,88 | 507,38 | 531,71 | – |
| 1 000 | 0 | 10 000 | 3 | 3 822,52 | 2 925,04 | 3 353,58 | 5 129,58 | 19 928 |

### StorageActor-Publish

| Producer | Läufe | Messages/s | P50 µs | P95 µs | P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 10 230,21 | 89,21 | 120,50 | 299,96 |
| 4 | 3 | 9 840,51 | 361,96 | 602,88 | 1 061,29 |
| 16 | 3 | 10 315,78 | 1 454,29 | 2 162,17 | 2 432,88 |
| 32 | 3 | 9 457,90 | 3 088,25 | 4 066,58 | 10 050,92 |
| 64 | 3 | 10 227,31 | 6 240,58 | 7 251,17 | 8 367 |

### StorageActor-Lifecycle

| Batch | Läufe | Completed/s | Drain ms | Receive P50 µs | Receive P95 µs | Receive P99 µs | Complete P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 1 133,92 | 3 250,38 | 588 | 1 289,54 | 8 597,46 | 8 089,83 |
| 16 | 3 | 3 123,65 | 50,14 | 749,12 | 1 159,71 | 8 570,38 | 8 232,25 |

### HTTP-Profil Capacity

| Authentifizierung | Producer | Läufe | Messages/s | P50 µs | P95 µs | P99 µs | 429 | Fehler |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bootstrap | 1 | 3 | 7 789,20 | 119,79 | 148,92 | 294,96 | 0 | 0 |
| api-key | 1 | 3 | 6 932,82 | 132,50 | 187,12 | 549,58 | 0 | 0 |
| oauth2 | 1 | 3 | 2 667,38 | 133,96 | 242,67 | 7 803,46 | 0 | 0 |
| bootstrap | 8 | 3 | 10 737,59 | 696,67 | 1 199,54 | 1 349,96 | 0 | 0 |
| api-key | 8 | 3 | 9 769,30 | 776,29 | 1 311,62 | 1 503 | 0 | 0 |
| oauth2 | 8 | 3 | 9 916,30 | 708,71 | 1 298,12 | 1 422,46 | 0 | 0 |

### HTTP-Profil Standard

| Anwendungen | Angebot/s | Läufe | Starts | Created/s | 429 | Zu spät | Kapazität Lastgenerator | Fehler | Created P99 µs | 429 P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10 | 3 | 300 | 10 | 0 | 0 | 0 | 0 | 5 438,38 | – |
| 1 | 20 | 3 | 600 | 20 | 0 | 0 | 0 | 0 | 5 015,46 | – |
| 1 | 40 | 3 | 1 200 | 21,30 | 561 | 0 | 0 | 0 | 5 705,79 | 4 025,12 |
| 1 | 100 | 3 | 3 000 | 21,30 | 2 361 | 0 | 0 | 0 | 4 373,17 | 2 963,33 |
| 6 | 10 | 3 | 300 | 10 | 0 | 0 | 0 | 0 | 5 663 | – |
| 6 | 20 | 3 | 600 | 20 | 0 | 0 | 0 | 0 | 4 812,79 | – |
| 6 | 40 | 3 | 1 200 | 40 | 0 | 0 | 0 | 0 | 4 923,54 | – |
| 6 | 100 | 3 | 3 000 | 100 | 0 | 0 | 0 | 0 | 5 195,04 | – |
| 6 | 120 | 3 | 3 599 | 106,63 | 400 | 1 | 0 | 0 | 4 966,96 | 3 097,29 |

### SDK-Lifecycle, Messfenster

| Workload | Producer | Consumer | Batch | Payload |
| --- | ---: | ---: | ---: | ---: |
| SDK-A | 1 | 1 | 1 | 1 KiB |
| SDK-B | 1 | 1 | 16 | 1 KiB |
| SDK-C | 4 | 2 | 16 | 1 KiB |
| SDK-D | 4 | 2 | 16 | 64 KiB |

| Workload | Läufe | Publish/s | Complete/s | P50 µs | P95 µs | P99 µs | Nach Messung bestätigt | Drain s | Backlog nach Drain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK-A | 3 | 21,13 | 10,53 | 8 209 587,30 | 15 388 954 | 15 401 449,70 | 319 | 32,47 | 0 |
| SDK-B | 3 | 21,07 | 19,57 | 1 031 605,10 | 2 050 549,30 | 3 049 858,50 | 46 | 2,72 | 0 |
| SDK-C | 3 | 20,90 | 19,40 | 1 037 818,40 | 3 036 834,10 | 3 042 526,80 | 49 | 3,46 | 0 |
| SDK-D | 3 | 21,13 | 19,60 | 2 051 259,30 | 3 070 817,90 | 3 077 566 | 51 | 3,82 | 0 |

### SDK-Bilanz

| Workload | Läufe | Backlog nach Messung | Messages gesamt | Completed gesamt | Publish-Fehler | Receive-Fehler | Complete-Fehler | Erneute Reservierungen | Offene Korrelationen |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK-A | 3 | 318 | 636 | 636 | 0 | 30 | 31 | 0 | 0 |
| SDK-B | 3 | 45 | 634 | 634 | 0 | 1 | 31 | 0 | 0 |
| SDK-C | 3 | 45 | 632 | 632 | 0 | 7 | 56 | 0 | 0 |
| SDK-D | 3 | 47 | 639 | 639 | 0 | 4 | 58 | 0 | 0 |

### SDK-Operationen, Messfenster

| Workload | Läufe | Publish P99 µs | Receive mit Deliveries P99 µs | Leere Receives | Leere Receives P99 µs | Complete P99 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SDK-A | 3 | 1 005 044,70 | 4 333 | 0 | – | 2 607,70 |
| SDK-B | 3 | 1 004 441 | 7 391,10 | 0 | – | 3 090,60 |
| SDK-C | 3 | 1 007 668,60 | 8 029,10 | 0 | – | 4 970,70 |
| SDK-D | 3 | 1 014 038,40 | 1 000 701,50 | 1 | 1 002 225,30 | 12 393,90 |

### HTTP-Open-Loop im separaten Prozess

| Angebot/s | Läufe | Starts | Created/s | P50 µs | P95 µs | P99 µs | 429 | Nicht gestartet | Fehler | Backlog nach Drain |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 3 | 2 999 | 99,97 | 3 409,54 | 4 863,54 | 7 428,50 | 0 | 1 | 0 | 3 005 |

### Ressourcen des separaten Broker-Prozesses

| Workload | Läufe | CPU % Ø der Samples | RSS Basis MiB | RSS Peak MiB | RSS nach Drain MiB | DB Basis KiB | DB nach Messung KiB | DB nach Shutdown KiB | WAL Peak KiB | WAL nach Shutdown KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| HTTP-Prozess, 100/s | 3 | 10,09 | 11,95 | 19,75 | 19,75 | 136 | 4 540 | 4 596 | 4 055,66 | 0 |
| SDK-A | 3 | 0,68 | 11,95 | 17,91 | 17,91 | 136 | 992 | 1 076 | 4 039,56 | 0 |
| SDK-B | 3 | 0,48 | 12 | 17,80 | 17,80 | 136 | 1 016 | 1 064 | 4 055,66 | 0 |
| SDK-C | 3 | 0,26 | 11,94 | 18,30 | 18,30 | 136 | 1 024 | 1 060 | 4 055,66 | 0 |
| SDK-D | 3 | 1,09 | 11,95 | 30,69 | 30,69 | 136 | 39 756 | 41 436 | 4 107,96 | 0 |

## Interpretation

- **SQLite-Batching und Complete.** Zwischen Batch 1 und 100 sinkt die Zahl der Receive-Transaktionen von 3.200 auf 32. Der Gesamtdurchsatz steigt von 3.185 auf 14.912 bestätigte Deliveries/s. Bei Batch 100 beanspruchen die weiterhin 3.200 einzelnen Complete-Aufrufe in den drei Läufen rund 71–72 % der gemessenen Lifecycle-Dauer. Einzel-Settlement ist damit ein konkreter Kandidat für die nächste Untersuchung.
- **Offener Bestand und Recovery.** Bei 10.000 statt 1.000 verfügbaren Deliveries steigt das Receive-P50 von 460 auf 974 µs. 10.000 zusätzliche historische Completed-Deliveries ergeben 449 µs, nahe am Ausgangswert. 10.000 abgelaufene TTL-Deliveries kosten rund 19,9 ms beim ersten Receive. Danach bleibt das Receive-P50 mit 2,93 ms erhöht. Die Versuche zeigen den Einfluss des Bestands und der Recovery auf den Gesamtpfad. Der Anteil einzelner SQL-Statements ist offen.
- **Actor-Sättigung.** Zwischen einem und 64 Producern bleibt der Median bei rund 10.200 Publishes/s. P50 steigt von 89 µs auf 6,24 ms. Die zusätzliche Parallelität erhöht in diesem Bereich vor allem die Wartezeit. Bei 32 Producern reichen die gemessenen P99-Werte von 4,99 bis 128,02 ms. Der Versuch liefert einen Sättigungsbereich ohne eindeutigen besten Parallelitätswert. Beim gemischten Workload steigert Batch 16 den Durchsatz von 1.134 auf 3.124 bestätigte Deliveries/s. Jeder Lauf bestätigt alle 10.000 unterschiedlichen Deliveries.
- **HTTP-Authentifizierung.** Capacity liefert bei acht Producern 10.738 Publishes/s mit Bootstrap, 9.769 mit API-Key und 9.916 mit OAuth2. Die P99-Mediane liegen bei 1,35, 1,50 und 1,42 ms. Einzelne Läufe mit API-Key oder OAuth2 fallen wesentlich langsamer aus. Der zusätzliche Actor-Zugriff bei API-Key und die RSA-Arbeit bei OAuth2 sind plausible Beiträge. Die Messung isoliert ihre Anteile und die Ursachen der Ausreißer jeweils nicht.
- **Standardlimits.** Eine Identität nimmt bei 100 geplanten Anfragen/s im Median 639 von 3.000 Veröffentlichungen an. 2.361 Antworten sind explizites Rate-Limit. Sechs Identitäten nehmen bei 100/s alle 3.000 an. Bei 120/s liefert der Broker im Median 400 Rate-Limit-Antworten. Die rund 106,63 angenommenen Publishes/s berücksichtigen den anfänglich vollen globalen Bucket. Die Testergebnisse begrenzen die Nutzlast unter der aktiven Policy.
- **Payload und Dateisystem.** Der synchrone Publish-Durchsatz sinkt von 11.514 Messages/s bei 1 KiB auf 3.804 bei 64 KiB und 1.286 bei 256 KiB. Der Payload-Durchsatz steigt dabei bis 322 MiB/s. Damit ist ein Größeneffekt bereits auf SQLite-Ebene beobachtbar. Der Anteil von Base64 oder JSON lässt sich aus dem Vergleich zwischen SQLite- und HTTP-Pfaden nicht isolieren. Die historische Einzelmessung vom 25. November dient als Referenz. Die heute niedrigeren Werte und die Streuung der Läufe reichen allein nicht zur Zuordnung einer Regression.
- **SDK und aktive Limits.** Batch 16 steigert bei genau einem Producer und einem Consumer den Durchsatz im Messfenster von 10,53 auf 19,57 Complete/s. Das mediane Lifecycle-P99 fällt von 15,40 s auf 3,05 s, der Drain von 32,47 s auf 2,72 s. Vier Producer und zwei Consumer mit denselben Anwendungsidentitäten steigern den Durchsatz unter den aktiven Limits kaum. Über alle zwölf SDK-Läufe sind die gezählten Receive- und Complete-Fehler `rate_limited`. SDK-interne Publish-Retries zählen in die Latenz eines erfolgreichen Publish-Aufrufs hinein. Jede Messung endet ohne offene oder erneut reservierte Deliveries, Dead Letters oder offene Korrelationen.
- **Ressourcen unter Last.** Der reine HTTP-Lauf erreicht 99,97 neue Messages/s. Der Broker-Prozess liegt bei einem medianen RSS-Peak von 19,75 MiB und rund 10,09 % CPU im Mittel der Messstichproben. Ohne Consumer wächst die Queue auf rund 3.005 verfügbare Deliveries einschließlich Warm-up. Im SDK-Vergleich von 1 KiB (SDK-C) und 64 KiB (SDK-D) steigt der RSS-Peak von 18,30 auf 30,69 MiB. Die SQLite-Hauptdatei liegt nach Shutdown bei 1.060 bzw. 41.436 KiB. Der gespeicherte Nachrichtenverlauf erklärt dieses Dateiwachstum auch nach geleertem Backlog. Die WAL-Dateien liegen während der Messung bei rund 4 MiB Spitze und werden beim regulären Schließen entfernt.

## Verifikation

Alle 211 regulären Rust-Tests und 16 .NET-Tests einschließlich des separaten Broker-Integrationstests bestanden. `cargo fmt --check`, `cargo check`, `cargo clippy --all-targets -- -D warnings` und der Release-Build des .NET-Lastgenerators waren erfolgreich. Die neun Rust-Benchmarks wurden separat je dreimal im Release-Modus ausgeführt. Die JSON-Dateien enthalten 132 Szenarioergebnisse aus drei vollständigen Wiederholungen.
