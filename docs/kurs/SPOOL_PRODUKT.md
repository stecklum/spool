# SPOOL – Produktbeschreibung und technischer Projektkontext

> **Dokumenttyp:** Verbindlicher Produkt- und Architekturkontext für den Rust-Lernkurs 2  
> **Stand der geprüften Codebasis:** Kapitel 19, eingereichter Stand vom 29.10.2026  
> **Geltung:** Zielbild, aktueller Implementierungsstand und ausdrücklich noch nicht vorhandene Fähigkeiten sind auseinanderzuhalten.

## 1. Produktidee

**SPOOL ist ein asynchroner Event-Router und Zustelldienst in Rust.** Andere Anwendungen können Ereignisse einreichen. SPOOL nimmt sie entgegen, verteilt sie unter Berücksichtigung begrenzter Verarbeitungskapazität auf Worker und lässt sie über austauschbare Transportmechanismen zustellen. Dabei sollen Fehler, Wiederholungsversuche, Timeouts und das kontrollierte Herunterfahren eines Dienstes beherrschbar bleiben.

Das Projekt wurde bewusst als **zweiter, aufeinander aufbauender Rust-Kurs** gewählt: Statt einer weiteren CLI entsteht ein zunehmend realistischer Backend-Dienst. Die technische Entwicklung dient zugleich dem Lernen von idiomatischem Rust, Ownership, asynchroner Programmierung, Concurrency und später anspruchsvolleren Typsystem- und Persistenzkonzepten.

### Kernversprechen – langfristiges Zielbild

- **Entkopplung:** Einliefernde Anwendungen müssen nicht selbst für die Zustellung sorgen.
- **Asynchronität:** Die HTTP-Annahme und die tatsächliche Zustellung sind getrennte Operationen.
- **Kontrollierte Last:** Begrenzte Channels und Worker-Kapazitäten verhindern unbegrenztes Puffern im Prozess.
- **Austauschbarkeit:** Worker kennen nur einen gemeinsamen Zustellvertrag, nicht die konkrete Transportart.
- **Fehlertoleranz:** Wiederholbare Fehler können nach einer Retry-Policy erneut versucht werden.
- **Beobachtbarkeit und Nachvollziehbarkeit:** Ergebnisse lassen sich zählen; umfassendere Telemetrie ist ein späterer Ausbau.
- **Langfristige Zuverlässigkeit:** Persistenz, Wiederanlauf und explizite Zustellsemantik sind Entwicklungsziele, **noch keine zugesagten Eigenschaften**.

SPOOL ist im aktuellen Zustand ein **Lern- und Entwicklungsprojekt, kein produktionsreifer Message-Broker und keine durable Queue**.

## 2. Konkretes Verwendungsszenario

Eine Fachanwendung möchte das Ereignis `invoice.created` veröffentlichen. Sie sendet ein JSON-Dokument an SPOOL. Der HTTP-Endpunkt validiert das Topic, vergibt eine pro Prozess eindeutige ID und versucht das Event in einen begrenzten Tokio-Channel einzureihen. Gelingt dies, antwortet SPOOL mit `202 Accepted` und einem Status `queued`.

Im Hintergrund verteilt der Dispatcher die Events im Round-Robin-Verfahren auf Worker. Ein Worker führt einen Zustellversuch über das `DeliveryTransport`-Trait aus. Derzeit existiert nur `ConsoleTransport`, der das Event ausgibt und Erfolg meldet. Der ResultsCollector zählt finale Erfolge und Fehler.

**Wichtig:** `202 Accepted` bedeutet lediglich *in den In-Memory-Eingangschannel aufgenommen*. Es bestätigt weder eine dauerhafte Speicherung noch eine erfolgreich abgeschlossene Zustellung.

## 3. Implementierte Architektur nach Kapitel 19

```mermaid
flowchart TD
    A[HTTP-Client] -->|POST /events| B[Axum-API]
    B -->|try_send; bounded 2| C[Tokio-Eingangschannel]
    C --> D[Dispatcher]
    D -->|Round-Robin| W1[Worker 1]
    D -->|Round-Robin| W2[Worker 2]
    D -->|Round-Robin| W3[Worker 3]
    W1 --> T[Arc dyn DeliveryTransport]
    W2 --> T
    W3 --> T
    T --> CT[ConsoleTransport]
    W1 --> R[Results-Channel]
    W2 --> R
    W3 --> R
    R --> RC[ResultsCollector]
```

### Wesentliche Module

| Datei | Derzeitige Verantwortung |
| --- | --- |
| `src/main.rs` | Tokio-Einstieg (`current_thread`), Aufruf von `spool::run()` |
| `src/lib.rs` | Moduldeklarationen, öffentlicher Export von `app::run` |
| `src/app.rs` | Zusammenbau der Komponenten, Tasks, Signalverarbeitung, Shutdown und Abschlussstatistik |
| `src/api.rs` | Axum-Server, Router, Request-/Response-DTOs, Validierung, API-State und Queue-Annahme |
| `src/event.rs` | Internes `Event` (ID und Topic), `DeliveryReceipt` |
| `src/dispatcher.rs` | Empfang aus dem Eingangschannel, Round-Robin-Weitergabe an Worker |
| `src/worker.rs` | Begrenzte parallele Versuche, Retry-Planung, Task-Lebenszyklus, finale Ergebnisse |
| `src/delivery.rs` | `DeliveryOutcome`, `DeliveryError`, Timeout-Grenze um einen Transportversuch |
| `src/retry.rs` | RetryPolicy mit exponentiellem Backoff |
| `src/transport.rs` | Asynchrones `DeliveryTransport`-Trait, `ConsoleTransport` |
| `src/results.rs` | Sammeln finaler Zustellergebnisse und Zählen von Erfolgen/Fehlern |

Die Tabelle beschreibt den überprüften Stand **nach Kapitel 19**. Bei jedem neuen Kapitel muss der Agent den tatsächlichen Repository-Stand erneut lesen; diese Datei ersetzt nicht die Codeinspektion.

### Implementierte Laufzeitgrenzen

| Eigenschaft | Aktueller Wert / Mechanismus |
| --- | --- |
| HTTP-Listener | `127.0.0.1:3000` |
| Eingangschannel | Bounded `mpsc` mit Kapazität **2** |
| Worker-Anzahl | **3** |
| Dispatcher-Verteilung | Round-Robin |
| Channel zwischen Dispatcher und jedem Worker | Bounded `mpsc` mit Kapazität **1** |
| Pro Worker | Maximal **1** aktiver Zustellversuch, maximal **4** verwaltete Events (aktive Versuche + geplante Retries) |
| Ergebnis-Channel | Bounded `mpsc` mit Kapazität **4** |
| Versuchstimeout | **500 ms** |
| RetryPolicy | Maximal **3 Versuche**, Backoff nach Fehlschlag: **200 ms**, **400 ms** |
| Aktuelle Fehlerart im Zustellmodell | `DeliveryError::TimedOut` |
| Tatsächlicher Zustelladapter | `ConsoleTransport` |
| ID-Generierung | `Arc<AtomicU64>`, startet beim Prozessstart bei **1** |
| Speicherung | Ausschließlich In-Memory |

Diese Werte sind **Ist-Zustand und Lehrkontext**, keine unveränderlichen Produktversprechen. Eine Änderung gehört als gezielte Lernaufgabe in ein späteres Kapitel.

## 4. Aktueller HTTP-Vertrag

### `GET /livez`

- Zweck: Prüfen, ob der HTTP-Server ansprechbar ist.
- Erfolgsantwort: `200 OK` mit Text `ok`.
- Eine echte Readiness-Prüfung des gesamten Dispatch-/Worker-Systems ist damit noch **nicht** implementiert.

### `POST /events`

```http
POST /events HTTP/1.1
Content-Type: application/json

{"topic":"invoice.created"}
```

Bei erfolgreicher Einreihung:

```http
HTTP/1.1 202 Accepted
Content-Type: application/json

{"id":1,"status":"queued"}
```

| Situation | Statuscode |
| --- | --- |
| Einreihung erfolgreich | `202 Accepted` |
| Topic ist nach `trim()` leer oder länger als 128 **Bytes** | `400 Bad Request` |
| Eingangschannel ist voll | `429 Too Many Requests` |
| Eingangschannel ist geschlossen | `503 Service Unavailable` |
| Ungültiger JSON-/Content-Type-Request | Axum-/Serde-Rejection, je nach Fehler |

Die HTTP-Schicht verwendet separate DTOs. Der Client gibt nur das Topic vor; die ID erzeugt SPOOL. Bei ungültigem Topic wird keine ID vergeben. Fehlende IDs bei vollen Channels sind möglich und derzeit unproblematisch.

## 5. Verarbeitung und Shutdown

### Erfolgreiche Verarbeitung

1. Axum deserialisiert und validiert den Request.
2. Der Handler vergibt eine atomare ID und ruft `try_send()` auf.
3. Der Dispatcher liest aus dem Eingangschannel und verteilt auf drei Worker.
4. Ein Worker führt über `Arc<dyn DeliveryTransport>` einen Zustellversuch aus.
5. `attempt_with_timeout()` begrenzt jeden Versuch auf 500 ms.
6. Bei retryfähigem Fehler plant der Worker entsprechend der Policy einen neuen Versuch ein.
7. Erst das finale Ergebnis gelangt zum ResultsCollector.

### Graceful Shutdown

`Ctrl+C` aktiviert einen `CancellationToken` für den Axum-Server. Axum beendet seine Annahme und laufenden HTTP-Anfragen; danach darf die Pipeline ihre bereits angenommenen Events abarbeiten. Die erwartete Abschlussreihenfolge ist:

**HTTP-Server → Dispatcher → Worker einschließlich Retries → ResultsCollector → Summary.**

Die Worker werden für den normalen Drain nicht abgebrochen. Entscheidend ist, dass keine zusätzlichen `mpsc::Sender`-Klone die Channel-Schließung versehentlich verhindern. Bei einem Serverfehler darf die Anwendung die Pipeline nicht aufgrund eines vorzeitigen `?` verlassen.

Dieser kontrollierte Ablauf schützt nur den **normalen Shutdown**; er ersetzt keine persistente Queue, keine Crash-Recovery und keine garantierte Zustellung bei Prozessabsturz.

## 6. Wichtige bewusste Nicht-Ziele des aktuellen Stands

Folgendes ist **noch nicht** implementiert und darf vom Kursagenten nicht stillschweigend als vorhanden beschrieben werden:

- Ausgehende HTTP-Zustellung an externe Zielsysteme; dafür ist ein zukünftiger `HttpTransport` vorgesehen.
- Persistente Event-Speicherung, Recovery oder Transaktionen.
- Authentifizierung, Autorisierung, TLS-Terminierung oder öffentlich erreichbarer Listener.
- Mehrinstanzenbetrieb, verteilte ID-Vergabe, Deduplizierung oder Idempotency Keys.
- Explizite End-to-End-Garantien wie exactly-once oder durable at-least-once.
- Statusabfrage einzelner Events via HTTP, Dead-Letter-Queue oder Admin-API.
- Vollständige Observability (Tracing, strukturierte Metriken, Dashboards).
- Produktive dynamische Konfiguration für Transport, Limits, Timeouts und Ziele.

Eine spätere Implementierung kann solche Funktionen hinzufügen; jede Einführung muss als Lernschritt nachvollziehbar sein.

## 7. Technischer Stack (geprüfter Stand)

- Rust, Edition **2024**; Paket `spool`, Version `0.1.0`.
- Tokio für Tasks, Channels, Timer, TCP-Listener und Signale.
- Tokio-Util für `CancellationToken` und `DelayQueue`.
- `futures-util` für Stream-Helfer.
- Axum **0.8** als HTTP-Eingangsframework.
- Serde mit `derive` für HTTP-DTOs.
- `async-trait` für die objektfähige asynchrone Transport-Abstraktion.
- Rust-Standardbibliothek, unter anderem `Arc` und `AtomicU64`.

Neue Dependencies müssen didaktisch begründet und vor Verwendung im Kapitel erklärt werden. Für konkrete Versionsangaben gilt künftig die tatsächlich vorhandene `Cargo.toml`.

## 8. Entwicklungshistorie und nächster Ausbau

Die bisherigen Kapitel haben schrittweise Grundlagen, Tokio-Tasks und Channels, Backpressure, Retry-/Timeout-Logik, Shutdown, Modularisierung, Ergebnis-Pipeline, Worker-Pool und asynchrone Trait Objects aufgebaut.

Die zuletzt klar nachvollziehbaren Meilensteine:

| Kapitel | Inhalt | Status |
| --- | --- | --- |
| 15 | Modularisierung der zuvor großen `main.rs` | Abgeschlossen |
| 16 | `DeliveryOutcome`, Ergebnis-Channel und Collector | Abgeschlossen |
| 17 | Dispatcher, Worker-Pool und Round-Robin | Abgeschlossen |
| 18 | Austauschbare Zustellung per `DeliveryTransport` und `async-trait` | Abgeschlossen |
| 19 | Eingehende HTTP-API per Axum, State und Graceful Drain | Fachlich abgeschlossen; lokaler Build-/Testnachweis nicht aus dem Archiv ersichtlich |

### Vorgeschlagene fachliche Ausbaupfade – keine heimlich festgelegten Kapitel

1. **Ausgehender `HttpTransport`:** HTTP-Client, Netzwerkfehler, Statuscode-Klassifikation; darauf aufbauend Tests mit lokalem HTTP-Testserver.
2. **Zuverlässigere Zustellung:** Fehlerarten, Retry-Entscheidungen, Idempotenz und saubere API-Grenzen.
3. **Persistenz:** SQLite, Datenmodell, Wiederanlauf, Transaktionen, Grenzen zwischen angenommen und dauerhaft gespeichert.
4. **Fortgeschrittenes Rust:** Streams, `Pin`, Lifetimes an asynchronen Grenzen, gegebenenfalls Typestate und anspruchsvollere Trait-Designs.
5. **Betrieb:** Konfiguration, Instrumentierung, Readiness, gegebenenfalls Monitoring und weitere Härtung.

Die Reihenfolge und Kapitelgrößen werden mit dem tatsächlichen Codefortschritt abgeglichen. Pro Kapitel soll ein klar erkennbares **neues Hauptkonzept** im Mittelpunkt stehen. Mehrere zusammengehörige Implementierungsschritte sind erwünscht, ein Sammelkapitel mit fünf unverbundenen Themen nicht.

## 9. Produkt- und Lernprinzipien

1. **Bestehende Architektur erhalten, solange kein begründetes Lernziel einen Umbau erfordert.**
2. **Präzise Semantik statt großer Versprechen:** HTTP-Annahme ≠ Zustellung ≠ Persistenz.
3. **Ownership ist Teil des Entwurfs:** Channels, `Arc`, Trait Objects und Task-Lebenszyklen werden bewusst erklärt.
4. **Fehler- und Shutdown-Pfade sind Produktverhalten, keine Randnotizen.**
5. **Keine künstliche Komplexität:** Neue Abstraktionen nur, wenn sie eine echte Verantwortung trennen oder das Hauptkonzept vermitteln.
6. **Die lernende Person schreibt den Anwendungscode selbst.** Der Codex-Agent unterrichtet, formuliert Aufgaben und führt Reviews durch; genaue Regeln siehe `KURSLEITFADEN.md` und `/AGENTS.md`.

---

**Quelle für technische Ist-Aussagen:** im Kurs bereitgestelltes SPOOL-Archiv zu Kapitel 19 (`src/*.rs`, `Cargo.toml`). Bei Widersprüchen ist der aktuelle Repository-Code maßgeblich; neue Entscheidungen müssen dokumentiert werden, ohne historische Aussagen rückwirkend zu überschreiben.
