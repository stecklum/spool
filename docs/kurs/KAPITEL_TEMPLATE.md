# SPOOL – Verbindliches Kapitel-Template

> **Für den Codex-Agenten:** Diese Datei ist eine **redaktionelle Vorlage**, keine fertige Unterrichtseinheit. Für ein neues Kapitel eine **eigene** Datei `docs/kurs/kapitel/NN-thema.md` erzeugen, sämtliche Platzhalter ersetzen und die HTML-Kommentare mit Redaktionsanweisungen entfernen. **Nur Dokumentation schreiben, niemals die Aufgaben selbst implementieren.**  
> **Referenz:** Die ausführliche Fassung von Kapitel 19 („Deine erste HTTP-API mit Axum“), nicht die erste kürzere Fassung.  
> **Umfang des ausgefüllten Kapitels:** ungefähr **3.500–5.500 deutsche Wörter**, typischerweise **10–13 Hauptabschnitte**, reichlich echte Erklärungen und kleine Codebeispiele. Die Überschriften dürfen fachlich angepasst werden; der didaktische Ablauf ist verbindlich.

<!-- REDAKTIONELL: Beim Kopieren diese Einleitung und alle ähnlichen HTML-Kommentare aus der fertigen Kapiteldatei entfernen. Keine unbestätigten Fakten aus der Vorlage übernehmen. -->

---
kapitel: 0
titel: "TITEL_DES_KAPITELS"
status: bereit
review: nicht_begonnen
verifikation: nicht_verifiziert
erstellt_am: "YYYY-MM-DD"
aktualisiert_am: "YYYY-MM-DD"
voraussetzung: 0
hauptkonzept: "NEUES_HAUPTKONZEPT"
betroffene_dateien:
  - "src/DATEI.rs"
codebasis: "Git-Commit oder kurz beschriebener geprüfter Stand"
---

# SPOOL – Rust-Kurs 2
## Kapitel XX: [Lehrreicher Titel mit klarem Ziel]

**Schwerpunkt:** [Hauptkonzept] · [wichtiger Rust-Mechanismus] · [direkter SPOOL-Bezug]

**Voraussetzungen:** [Welche konkreten Konzepte wurden in vorherigen Kapiteln tatsächlich gelernt?]

**Lernziel:** [Was kann der Nutzer nach der Lektion verstehen, selbst entwerfen und implementieren? Kein reines Feature- oder Ticketziel.]

[Zwei bis vier einleitende Absätze. Erkläre, wofür die neue Fähigkeit gebraucht wird, was wir bewusst noch nicht verändern und wie sie das größere SPOOL-Ziel unterstützt. Der Lernende besitzt C#/.NET-Erfahrung, aber das neue Rust-Thema kann vollständig neu sein.]

<!-- Das folgende 13-Abschnitte-Muster entspricht dem didaktischen Verlauf von Kapitel 19: Problem → Grundlagen → Bestandteile → Integration → Aufgaben → Überprüfung → Reflexion. Pro Abschnitt ausreichend Fließtext; keine Aufzählungen als Ersatz für Unterricht. Die Wortspannen sind Leitplanken, keine mechanische Pflicht. -->

---

## 1. Wo SPOOL heute steht und was wir als Nächstes entwickeln

<!-- ca. 250–350 Wörter -->

Beschreibe **konkret anhand der aktuellen Dateien**:

- Welche Funktionalität ist seit dem letzten Kapitel vorhanden?
- Was verhindert oder erschwert aktuell den nächsten Schritt?
- Was wird am Ende der Lektion möglich sein?
- Welche vorhandenen Module und Invarianten bleiben unverändert?

Zeige einen **kleinen Ausschnitt aus dem realen Code**, soweit er als Ausgangspunkt relevant ist. Erkläre ihn nicht erneut von Grund auf, wenn er bereits Unterrichtsgegenstand war. Nenne echten Dateinamen und Funktionstyp.

### Bisheriger Datenfluss

```mermaid
flowchart TD
    A[Bestehender Einstieg] --> B[Bestehende SPOOL-Komponente]
    B --> C[Bisheriges Ergebnis]
```

### Zielzustand dieses Kapitels

```mermaid
flowchart TD
    A[Bestehender Einstieg] --> N[Neuer Baustein]
    N --> B[Bestehende SPOOL-Komponente]
    B --> C[Neues oder erweitertes Ergebnis]
```

**Die Änderung in einem Satz:** [Grenze zwischen bisher und künftig].

<!-- Diagramme nicht blind übernehmen. Im fertigen Kapitel konkrete Namen, wirklich geplante Datenpfade und Verantwortlichkeiten einsetzen. Falls Mermaid nicht sinnvoll ist, eine gute Text- oder Tabellenübersicht verwenden. -->

## 2. Das neue Konzept von Grund auf verstehen

<!-- ca. 350–500 Wörter -->

Erkläre zuerst die Idee **ohne** neue Rust-Syntax vorauszusetzen:

1. Was ist [Konzept]?
2. Welches Problem löst es allgemein?
3. Warum reicht unser bisheriges Vorgehen in SPOOL dafür nicht aus?
4. Was passiert intern oder zur Laufzeit? Was ist nur API-Oberfläche?
5. Wann wäre das Konzept **nicht** die richtige Wahl?

Nutze ein leicht nachvollziehbares mentales Modell und, falls hilfreich, einen **gezielten** C#/.NET-Vergleich:

| Bekannt aus C#/.NET | Neu oder anders in Rust |
| --- | --- |
| [Vergleich nur, wenn fachlich passend] | [Rust-Typ, Trait, Ownership- oder Laufzeitaspekt] |

**Wichtig:** Der Vergleich erleichtert den Einstieg, ersetzt aber nicht die Rust-Erklärung. Bei komplexen Konzepten ausdrücklich zwischen *ähnlicher Absicht* und *unterschiedlicher Semantik* unterscheiden.

## 3. Der erste Baustein: Ein kleines, isoliertes Rust-Beispiel

<!-- ca. 300–450 Wörter -->

Führe [den wichtigsten Typ, Trait oder Funktionsmechanismus] **zunächst unabhängig von SPOOL** ein.

Ein Beispiel soll klein, syntaktisch nachvollziehbar und auf **eine** Erkenntnis fokussiert sein. Der folgende Block ist nur ein redaktioneller Platzhalter:

```rust
// Hier ein echtes, kleines Beispiel einfügen, das genau das neue Konzept zeigt.
// Keine vollständige SPOOL-Aufgabenlösung vorwegnehmen.
```

Anschließend **Zeile für Zeile** erläutern:

- Wo entsteht Ownership, wo nur eine Referenz?
- Welche Generics, Trait Bounds, Lifetimes oder impliziten Konvertierungen wirken?
- Warum ist die gewählte Syntax genau so erforderlich?
- Welchen konkreten Wert bzw. welches Verhalten kann man beobachten?

Zeige mindestens **ein absichtlich fehlerhaftes oder irreführendes Gegenbeispiel** und erkläre **warum** es nicht funktioniert bzw. warum es einen Denkfehler nahelegt. Das Gegenbeispiel ausdrücklich als nicht lauffähig markieren.

## 4. Der zweite Baustein: API, Typen und Aufrufkontext

<!-- ca. 300–450 Wörter -->

Erkläre den zweiten wesentlichen Baustein, der in der späteren SPOOL-Aufgabe benötigt wird. Für ein neues Framework beispielsweise: Wie registriert/konfiguriert man Komponenten? Wie werden Handler, Clients, Builder oder Traits verwendet?

Zeige den minimalen Aufrufkontext, **ohne die spätere SPOOL-Funktion vollständig zu liefern**.

```rust
// Kurzes Konzeptbeispiel aus der API des tatsächlich verwendeten Crates.
```

Besprich:

- konkrete Parameter und Rückgabetypen;
- ob eine Funktion **aufgerufen** oder als Wert/Callback übergeben wird;
- wer den Wert besitzt und wie lange er gültig sein muss;
- welche Fehler bereits der Compiler ausschließt;
- wie das Ganze zu vorhandenem SPOOL-Code passt.

Eine Gegenüberstellung „so funktioniert es / so nicht“ ist willkommen, wenn sie ein neues Rust-Konzept anschaulich macht.

## 5. Wie die Komponenten zur Laufzeit zusammenarbeiten

<!-- ca. 250–400 Wörter -->

Gehe über die reine Syntax hinaus. Erkläre die Ausführung anhand eines einzelnen realistischen Beispiels:

1. Wer startet die Operation?
2. Welche Komponente übernimmt danach?
3. Wo wird auf I/O gewartet oder ein Task eingeplant?
4. Wie entstehen Rückgabewerte oder Fehler?
5. Wann ist ein fachlicher Vorgang abgeschlossen und wann gerade **nicht**?

Unterscheide insbesondere bei Async-Themen **Future erstellen**, **Future pollen**, **`.await`**, **Task spawnen**, **Parallelität** und **Blockierung**, soweit für das neue Konzept relevant. Nicht jedes Kapitel benötigt alle Begriffe; nur echte Unsicherheiten erklären.

## 6. Daten, Typen und Fehlergrenzen sauber modellieren

<!-- ca. 450–650 Wörter -->

Diese Sektion entspricht bei Kapitel 19 der Einführung in **Serde und Extractors**. Wähle für das aktuelle Hauptkonzept den entsprechenden fachlichen Schwerpunkt (z. B. Fehlerübersetzung, Lebensdauer, Trait Objects, Persistenztyp, Transportantworten).

- Welche **neuen Typen** sind erforderlich und warum?
- Welche **verantwortliche Schicht** erzeugt sie?
- Was gehört nicht in den internen Domain-Typ?
- Wann wählt man `Result`, `Option`, einen eigenen Fehler-Enum oder einen vorhandenen Bibliothekstyp?
- Welche fehlerhaften Eingaben, Laufzeitfehler und semantischen Grenzen existieren?

Ein kleines Beispiel mit **Eingabe → Verarbeitung → Ergebnis** entwickeln. Bei Bedarf mehrere kleine Blöcke statt eines großen.

| Fall | Bedeutung | Erwartetes Verhalten |
| --- | --- | --- |
| [Normalfall] | [Was ist wahr?] | [Beobachtbares Ergebnis] |
| [Fehlerfall] | [Was ist fehlgeschlagen?] | [Konkretes Verhalten] |
| [Grenzfall] | [Warum ist der Fall interessant?] | [Beobachtbares Ergebnis] |

Erkläre, ob ein Ergebnis **erfolgreiche Annahme**, **erfolgreiche Verarbeitung** oder **dauerhafte Speicherung** bedeutet. Diese Kategorien dürfen in SPOOL nicht miteinander verwechselt werden.

## 7. Ownership, gemeinsam genutzter Zustand und Nebenläufigkeit

<!-- ca. 350–550 Wörter -->

Dieser Abschnitt entspricht bei Kapitel 19 dem Übergang zu `State<T>`, `Arc<AtomicU64>` und gemeinsam genutzten Channel-Sendern. Passe das Thema an die tatsächlich neuen Mechanismen an.

Stelle gezielt die Fragen:

- Welcher Task, welche Komponente oder Struktur **besitzt** den Wert?
- Wird ein Wert **bewegt**, **geliehen**, **geteilt** oder **geklont**?
- Was bedeutet `Clone` hier genau – Duplikat des Inhalts oder weiteres Handle?
- Wann benötigt die API `Send`, `Sync` oder `'static`, und **weshalb**?
- Was passiert beim `Drop`? Welche Channel-/Lock-/Ressourcenlebenszyklen hängen daran?

Nutze ein konkretes **Ownership-/Datenfluss-Schema**. Erkläre auch, welcher Entwurf zwar kompilieren könnte, aber später zu Deadlocks, unendlichem Warten oder schlechter Skalierbarkeit führt.

**Kein Automatismus:** `Arc<Mutex<...>>` ist keine Standardantwort. Entscheide anhand der benötigten Semantik, ob überhaupt geteilter veränderlicher Zustand erforderlich ist.

## 8. Einbindung in die vorhandene SPOOL-Architektur

<!-- ca. 300–450 Wörter -->

Erst jetzt wird der Entwurf auf die aktuelle Codebasis übertragen. Zeichne oder beschreibe die neuen Verantwortlichkeiten.

| Modul / Typ | Bleibt zuständig für | Wird verändert? Warum? |
| --- | --- | --- |
| `src/[realer_name].rs` | [Bisherige Verantwortung] | [konkrete Änderung oder ausdrücklich unverändert] |
| `src/[realer_name].rs` | [Bisherige Verantwortung] | [konkrete Änderung oder ausdrücklich unverändert] |

Erläutere mindestens einen bewusst gewählten **Trade-off** und mindestens ein **ausgeschlossenes Ziel**. Vermeide zusätzliche Refactorings, die nicht nötig sind, um das Lernziel zu erreichen.

**Vertrag:** [Ein bis zwei Sätze dazu, welche bestehende Eigenschaft oder Invariante unbedingt erhalten bleibt.]

---

## 9. Deine Implementierungsaufgabe

<!-- ca. 800–1.100 Wörter. Erst hier die eigentliche Aufgabe formulieren. Zwei bis vier zusammengehörige, ausreichend große Etappen. Jede Etappe enthält Dateien, Ziel, Einzelschritte, Zwischenprüfung und Nicht-Ziele. Nutzer schreibt den Code selbst. -->

### Etappe 1 – [Neues Grundgerüst / erster Baustein]

**Betroffene Dateien:** `src/[DATEI].rs`, eventuell `Cargo.toml` (Änderung wird dem Nutzer beschrieben, nicht vom Agenten durchgeführt).

**Warum diese Etappe?** [Zusammenhang mit dem vorher Erklärten.]

**Deine Aufgabe:**

1. [Konkrete, fachlich zusammenhängende Implementierungsanforderung].
2. [Passender Typ/Trait/Signatur und erforderliche Semantik].
3. [Randfall, der nicht vergessen werden soll].

**Vorgegebener Vertrag (optional):**

```rust
// Nur eine Signatur oder ein winziges isoliertes Muster;
// der Nutzer entwickelt den Implementierungsrumpf selbst.
```

**Zwischenprüfung:** [Welcher konkrete Zustand soll nach Etappe 1 vorliegen? Kann `cargo check` schon sinnvoll sein?]

**Noch nicht implementieren:** [Klar abgegrenzte Folgefunktion].

### Etappe 2 – [Verbindung zum bestehenden Verarbeitungspfad]

**Betroffene Dateien:** `src/[DATEI].rs`, `src/[DATEI].rs`.

**Deine Aufgabe:**

1. [Verantwortlichkeiten verbinden, ohne vorhandene Invarianten zu zerstören].
2. [Ownership, Lebensdauer und Nebenläufigkeit berücksichtigen].
3. [Fehler-/Shutdown-Pfad definieren].

**Zwischenprüfung:** [Konkrete Verhaltensprüfung anhand echter SPOOL-Pfade].

### Etappe 3 – [End-to-End-Integration und Randfälle]

**Betroffene Dateien:** `src/[DATEI].rs` [weitere nur bei echtem Bedarf].

**Deine Aufgabe:**

1. [Feature end-to-end funktionsfähig machen].
2. [Wichtige Randbedingungen prüfen].
3. [Bestehende Architektur und Akzeptanzsemantik bewahren].

**Zwischenprüfung:** [Eindeutiges Verhalten, das im Terminal oder durch einen Test sichtbar ist].

<!-- Nur wenn fachlich nötig eine Etappe 4 ergänzen. Nicht 12 triviale Einzeiler-Aufgaben erfinden. -->

### Nicht Teil dieses Kapitels

- [Klarer Nicht-Scope-Punkt, der sonst als implizite Pflicht missverstanden werden könnte].
- [Auf später verschobenes Thema einschließlich grobem Grund].
- [Keine nachträglichen Anforderungen].

---

## 10. Implementierung und Verhalten gezielt überprüfen

<!-- ca. 250–350 Wörter; den Unterschied zwischen vom Lernenden auszuführenden Tests und vom Agenten tatsächlich ausgeführten Prüfungen wahren. -->

### Lokale Qualitätschecks

Wenn in diesem Kapitel relevant und im Projekt verfügbar:

```bash
cargo fmt --check
cargo check
cargo test
cargo clippy --all-targets -- -D warnings
```

> Der Nutzer führt Quellcodeänderungen und Formatierung aus. Der Agent darf diese Befehle nur **prüfend** nutzen; er führt weder `cargo fmt` ohne `--check` noch `cargo fix` aus. Bei vorhandenem Lockfile vorzugsweise `--locked`.

### Manuelle Szenarien

**Test 1 – [Normalfall]**

```bash
# Hier einen tatsächlich ausführbaren Befehl mit realistischen Parametern einsetzen.
```

**Erwartet:** [Exakter Status, relevante Ausgabe oder Seiteneffekt – keine erfundenen Messwerte].

**Test 2 – [Fehlerfall]**

```bash
# Realistischer Fehleraufruf oder konkrete reproduzierbare Schrittabfolge.
```

**Erwartet:** [Konkrete Fehlersemantik].

**Test 3 – [Randfall, Concurrency oder Shutdown, falls relevant]**

**Erwartet:** [Welche bestehende Invariante erhalten bleiben muss].

**Automatisierte Tests:** [Wenige sinnvolle Tests als *Aufgabe* oder ausdrücklich begründen, warum zunächst manuelle Tests ausreichen. Keine künstliche Mock-Suite nur zur Erhöhung der Testzahl.]

## 11. Typische Fehler und wie du sie erkennst

<!-- ca. 250–350 Wörter. Keine zufällige Liste generischer Ratschläge. Fehler müssen zum neuen Rust-Konzept und zu SPOOL passen. -->

| Symptom oder Fehler | Ursache / verletztes Konzept | Suchrichtung / kleiner Hinweis |
| --- | --- | --- |
| [z. B. Compilerfehler] | [Ownership/Bound/Typ] | [Was untersuchen?] |
| [z. B. falsches Laufzeitverhalten] | [Abstraktion/Fehler-/Retrypfad] | [Konkrete Beobachtung] |
| [z. B. Shutdown hängt] | [Channel-/Task-Lebensdauer] | [Woran erkennt man die Ursache?] |

Erkläre bei mindestens zwei Fehlerbildern den **Mechanismus** dahinter. Ziel ist Debugging-Verständnis, nicht nur eine Liste von Copy/Paste-Fixes.

## 12. Akzeptanzkriterien, Lernfortschritt und Review

<!-- ca. 200–300 Wörter; Kriterien präzise und später ohne Interpretation prüfbar formulieren. Nach der Veröffentlichung der Aufgabe nicht stillschweigend ändern. -->

### Verbindliche Akzeptanzkriterien

- [ ] **A1:** [Überprüfbares fachliches Verhalten].
- [ ] **A2:** [Überprüfbare Rust-/Architektureigenschaft].
- [ ] **A3:** [Fehlerfall / Grenzverhalten].
- [ ] **A4:** [Erhaltung einer bestehenden Invariante].
- [ ] **A5:** [Weiteres notwendiges Kriterium].

<!-- IDs A1–A5 bzw. weitere IDs beim späteren Review exakt beibehalten. Diese Kriterien sind der Originalvertrag des Kapitels. Der Agent darf sie nicht nachträglich ergänzen, ohne eine ausdrücklich dokumentierte Vereinbarung mit dem Nutzer. -->

### Bearbeitungs-Checkliste

- [ ] Theorie verstanden; neue Syntax und Laufzeitsemantik erklärt bzw. Rückfragen geklärt.
- [ ] Etappe 1 implementiert.
- [ ] Etappe 2 implementiert.
- [ ] Etappe 3 implementiert.
- [ ] Lokale Prüfungen durchgeführt und Ergebnisse mitgeteilt.
- [ ] Implementierung zum Code-Review eingereicht.
- [ ] Blockierende Review-Befunde behoben (oder keine vorhanden).
- [ ] Kapitel fachlich abgenommen.

**Checkbox-Regel:** Die Liste ist am Anfang **ungehakt**. Nur nach Nutzerangabe oder überprüfbarer Evidenz abhaken. Bei drei statt vier Etappen keine zusätzliche fiktive Etappe; bei vier Etappen die Liste ergänzen. Die Akzeptanzkriterien sind zugleich Prüfliste, aber **deren ursprünglicher Wortlaut bleibt erhalten**.

### Review-Protokoll

> **Noch kein Review.** Wird vom Agenten nach Einreichung ergänzt; er verändert dabei keinen Anwendungscode.

| Datum | Code-Stand / Einreichung | Prüfung | Befunde | Entscheidung |
| --- | --- | --- | --- | --- |
| — | — | noch nicht durchgeführt | — | offen |

**Review-Status:** `nicht_begonnen`  
**Verifikation:** `nicht_verifiziert`

<!-- Bei Reviews getrennt notieren: tatsächlich ausgeführte Checks mit Resultat, statische Beobachtungen, ursprüngliche Kriterien A1–An, tatsächliche Defekte, optionale Verbesserungen, absichtlich verschobene Themen. Nicht aufgrund einer Empfehlung zu zusätzlichen Tests die Akzeptanzkriterien rückwirkend ändern. Frontmatter und KURS_STATUS.md synchronisieren. -->

## 13. Erkenntnisse, Reflexionsfragen und Ausblick

<!-- ca. 200–300 Wörter. Hier nicht nur „Als Nächstes…“. Die wichtigste neue Rust-Erkenntnis verständlich zusammenfassen. -->

**Was du nach diesem Kapitel verstanden haben solltest:** [Zwei bis drei kurze Absätze zu mentalem Modell, Rust-Semantik, Anwendung im bestehenden System.]

**Reflexionsfragen (ohne die Antworten vorwegzunehmen):**

1. [Warum wird der neue Mechanismus statt der bisherigen Lösung verwendet?]
2. [Welche Ownership-/Concurrency-/Fehlerbedingung ist besonders kritisch?]
3. [Was würde sich bei einer anderen Architekturentscheidung verändern?]

**Ausblick:** [Nächster möglicher Entwicklungsschritt, aber keine fest zugesagte Roadmap ohne Nutzerentscheidung.]

### Änderungsprotokoll

| Datum | Änderung | Grund / Vereinbarung |
| --- | --- | --- |
| YYYY-MM-DD | Kapitel erstmals veröffentlicht | Lernziel und ursprüngliche Akzeptanzkriterien festgelegt |

<!-- Nur dokumentierte, vom Nutzer beauftragte Inhaltsänderungen eintragen. Historische Kriterien nicht löschen oder so umschreiben, dass später der ursprüngliche Vertrag verloren geht. -->

---

## Redaktions-Check vor Veröffentlichung (nur für den Agenten; aus fertigem Kapitel entfernen)

<!--
[ ] Tatsächlicher Ist-Code und Versionen geprüft; reale Datei-/Typnamen benutzt.
[ ] Mindestens ein neues Hauptkonzept gründlich und ohne vorausgesetzte Rust-Routine erklärt.
[ ] Zielarchitektur, Datenfluss und Grenzen konkret am vorhandenen SPOOL erläutert.
[ ] 3.500–5.500 Wörter als Orientierung; kein künstlicher Fülltext; ungefähr 10–13 Hauptabschnitte.
[ ] Kleine, verständliche Codebeispiele – nicht die fertige SPOOL-Implementierung.
[ ] Im Text mehr Erklärung als Aufgabenlisten oder API-Zitate.
[ ] 2–4 zusammenhängende Etappen, mit echten Dateien, Zwischenprüfungen, Nicht-Zielen.
[ ] Manuelle Prüfschritte reproduzierbar, erwartete Ergebnisse eindeutig.
[ ] Klare, später überprüfbare ursprüngliche Akzeptanzkriterien mit stabilen A-IDs.
[ ] Fortschritt und Review-Protokoll vorhanden, alles initial ungeprüft und ungehakt.
[ ] YAML-Frontmatter gültig, status=bereit, review=nicht_begonnen, verifikation=nicht_verifiziert.
[ ] `docs/kurs/KURS_STATUS.md` aktualisiert und mit Dateipfad verlinkt.
[ ] Alle Platzhalter, editorischen HTML-Kommentare und Pseudocode-Blöcke entfernt.
[ ] Keine Änderungen an `src/`, `tests/`, Manifest, Infrastruktur oder Konfiguration.
-->
