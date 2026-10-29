# SPOOL – Kursstatus und Lernfortschritt

> **Kurs:** Rust-Kurs 2 – Asynchrone Systementwicklung  
> **Stand der Übergabe:** 29.10.2026  
> **Statusquelle für neue Kapitel:** YAML-Frontmatter in `docs/kurs/kapitel/NN-slug.md`; diese Übersicht ist die synchron gehaltene Zusammenfassung.  
> **Wichtig:** Fachlich abgeschlossen ≠ in dieser Umgebung erfolgreich gebaut oder getestet.

## 1. Gesamtstand

**Zuletzt fachlich abgeschlossen:** Kapitel **19 – HTTP-API mit Axum**.  
**Nächstes Kapitel:** **20**, Thema noch **nicht verbindlich** entschieden.  
**Aktuelle Lernphase:** Rust-Backend-Entwicklung; bisherige Tokio-Konzepte werden mit HTTP, Zustellung und künftig weiterer Zuverlässigkeit verbunden.

Die historische Kapitelabfolge bis einschließlich 19 wurde aus dem bisherigen Kursverlauf übernommen. Die vollständigen Originaltexte früherer Kapitel liegen in diesem Dokumentationspaket nicht vor. Wo der genaue Titel, Code- oder Testnachweis fehlt, wird dies **nicht erfunden**.

## 2. Kapitelübersicht

| Kapitel | Thema | Status | Review | Verifikation | Kapiteldatei / Hinweis |
| --- | --- | --- | --- | --- | --- |
| 1–14 | Rust- und Async-Grundlagen im bisherigen SPOOL-Kurs; Einzeltitel nicht vollständig überliefert | historisch durchlaufen | nicht rekonstruierbar | nicht rekonstruierbar | Keine nachträglich erfundenen Lektionen |
| 15 | Modularisierung der bisherigen `main.rs` | `abgeschlossen` | historischer Stand | nicht nachgewiesen | Originaldatei liegt hier nicht vor |
| 16 | Ergebnis-Pipeline: `DeliveryOutcome`, Channel, Collector | `abgeschlossen` | historischer Stand | nicht nachgewiesen | Originaldatei liegt hier nicht vor |
| 17 | Dispatcher, Worker-Pool und Round-Robin | `abgeschlossen` | historischer Stand | nicht nachgewiesen | Originaldatei liegt hier nicht vor |
| 18 | Async Traits, `Arc<dyn DeliveryTransport>`, `ConsoleTransport` | `abgeschlossen` | `bestanden` | nicht nachgewiesen | Originalaufgabe im bisherigen Kurs vorhanden; keine separate Kapiteldatei in diesem Paket |
| 19 | Axum-HTTP-API mit `POST /events`, State und Graceful Drain | `abgeschlossen` | `bestanden` | `nicht_verifiziert` | Abnahme des Archivstands vom 29.10.2026; Code statisch geprüft |
| 20 | Noch festzulegen: nächster zusammenhängender Rust-/SPOOL-Lernschritt | `geplant` | `nicht_begonnen` | `nicht_verifiziert` | Nach Auftrag `kapitel/20-<slug>.md` erstellen |

**Erläuterung zu Kapitel 19:** Die vier Review-Korrekturen (Drain bei Serverfehler, `503` statt `500`, Response-Status `queued`, Validierung vor ID-Vergabe) wurden im letzten eingereichten Archiv als behoben bewertet. Der Review war statisch; ein erfolgreich ausgeführter Build oder Testlauf wurde nicht behauptet.

## 3. Statusdefinitionen für neue Kapitel

| Feld | Zulässige Werte | Bedeutung |
| --- | --- | --- |
| `status` | `geplant`, `bereit`, `in_arbeit`, `zur_review`, `korrekturen_offen`, `abgeschlossen` | Bearbeitungsphase des Kapitels |
| `review` | `nicht_begonnen`, `laeuft`, `nachbesserung`, `bestanden` | Ergebnis bzw. Stand der Codeprüfung |
| `verifikation` | `nicht_verifiziert`, `teilweise`, `fehlgeschlagen`, `erfolgreich` | Tatsächlich belegte Ausführung von Checks/Tests |

Ablauf: `geplant` → `bereit` (vollständige Lektion geschrieben) → `in_arbeit` (Nutzer setzt um) → `zur_review` (Nutzer reicht Code ein) → je nach Befund `korrekturen_offen` oder `abgeschlossen`; von `korrekturen_offen` nach erneuter Einreichung zurück zu `zur_review`.

`status`, `review` und `verifikation` sind **unabhängig**. `abgeschlossen` mit `nicht_verifiziert` ist möglich, wenn die ursprünglichen Kriterien eine fachliche Abnahme erlauben und nur ein statischer Review vorliegt; das ist transparent zu vermerken. Hake Fortschritts-Checkboxen niemals ohne Beleg ab.

## 4. Nächste Schritte – redaktioneller Ablauf

- [ ] Aktuellen Repository-Code und `Cargo.toml` vor Kapitel 20 erneut prüfen.
- [ ] Hauptkonzept und klaren Scope für Kapitel 20 anhand von Lernfortschritt und Architektur bestimmen.
- [ ] Eine **vollständige** Lektion (Richtwert 3.500–5.500 Wörter) nach `KAPITEL_TEMPLATE.md` unter `docs/kurs/kapitel/` erstellen.
- [ ] Für Kapitel 20 Frontmatter mit `status: bereit`, `review: nicht_begonnen`, `verifikation: nicht_verifiziert` setzen.
- [ ] Diese Übersicht nach dem Erstellen aktualisieren und die Kapiteldatei verlinken.
- [ ] Umsetzung ausschließlich dem Nutzer überlassen; bei Einreichung vereinbarte Kriterien prüfen und Review dokumentieren.

Die obigen Checkboxen dokumentieren **Redaktionsarbeit**. Die konkrete Umsetzung jedes Kapitels wird zusätzlich in dessen eigener Fortschritts-Checkliste verfolgt.

## 5. Vorgemerkte Themen – noch keine verbindliche Kapitelreihenfolge

- Ausgehender HTTP-Transport mit realer Netzwerkzustellung und HTTP-Fehlerklassifikation.
- Integrationstests mit lokalem HTTP-Testserver (insbesondere Retry und Timeout).
- Persistente Queue, Recovery, Idempotenz und belastbarere Zustellsemantik.
- Konfiguration, strukturierte Observability und Betriebsfähigkeit.
- Anspruchsvollere Rust-Mechanismen anhand tatsächlicher Architekturprobleme.

Für jedes zukünftige Kapitel wird **ein Hauptkonzept** gewählt und ausreichend erklärt. Die Liste verpflichtet den Agenten nicht, alle Themen sofort oder in dieser Reihenfolge zu bearbeiten.

## 6. Historische Entscheidungen, die nicht verloren gehen dürfen

1. **Kapitel 18:** `simulation.*`-Sonderfälle und dazugehörige Tests wurden **absichtlich** entfernt; eine vorübergehend einzige Fehlerart `TimedOut` war gewollt. Nicht nachträglich fehlende Mocks/Fehlertypen als Fehler behandeln.
2. **Kapitel 19:** HTTP-Annahme (`202`) ≠ erfolgreiche Zustellung ≠ Persistenz; begrenzte Queue, `try_send()`-Backpressure und `429`/`503` waren Teil des ursprünglichen Vertrags.
3. **Shutdown:** HTTP-Server zuerst beenden, dann Dispatcher, Worker samt Retries und Collector drainen; Fehler des HTTP-Servers dürfen das Draining nicht umgehen.
4. **Rollenmodell:** Nur der Lernende implementiert Rust-Code. Der Codex-Agent erstellt Lehrkapitel, erklärt und reviewed; er schreibt keine Produktions-/Test-/Konfigurationsänderungen.
5. **Didaktik:** Neue Crates und Rust-Mechanismen zuerst detailliert erklären. Kurze Beispiele sind Lehrmittel, keine Komplettlösungen der Aufgabe. Pro Kapitel 2–4 größere, zusammenhängende Etappen.

## 7. Änderungsprotokoll

| Datum | Änderung | Grundlage |
| --- | --- | --- |
| 29.10.2026 | Übergabestatus nach Abschluss von Kapitel 19 angelegt; Kapitel 20 als `geplant` aufgenommen | Kursverlauf und letztes Code-Review |

---

**Weiterführende Quellen:** [`SPOOL_PRODUKT.md`](SPOOL_PRODUKT.md) · [`KURSLEITFADEN.md`](KURSLEITFADEN.md) · [`KAPITEL_TEMPLATE.md`](KAPITEL_TEMPLATE.md) · [`../../AGENTS.md`](../../AGENTS.md)
