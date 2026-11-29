# SPOOL konfigurieren

Die Variablen gelten beim Prozessstart. Relative Pfade beziehen sich auf das Arbeitsverzeichnis des Brokers. In Compose sind das Datenverzeichnis und der Konfigurationsmount getrennt. Konfigurationsdateien werden unter `/etc/spool` schreibgeschützt eingebunden. Änderungen werden nach einem geordneten Neustart wirksam. [Installation und Bootstrap](../README.md)

## Prozess und Listener

| Variable | Standard | Gültigkeitsbereich und Fehlerverhalten |
| --- | --- | --- |
| `SPOOL_MODE` | legacy | Prozessmodus legacy oder broker. Ein anderer Wert, ein leerer Wert oder ein nicht als UTF-8 lesbarer Wert verhindert den Start. |
| `SPOOL_BIND_ADDR` | `127.0.0.1:3000` | Numerische IPv4- oder IPv6-Socketadresse mit Port, etwa `[::1]:3000`. Ungültige Syntax, eine nicht erlaubte Listener-Adresse oder eine fehlgeschlagene Bindung verhindert den Start. |
| `SPOOL_ALLOW_REMOTE_BIND` | Ungesetzt | Nur Broker. Genau 1 erlaubt eine Nicht-Loopback-Adresse, etwa `0.0.0.0:3000` im Docker-Netz. Ungesetzt sind IPv4- und IPv6-Loopback zulässig. Jeder andere gesetzte Wert, einschließlich 0 oder eines leeren Werts, ist ein Konfigurationsfehler. Legacy bindet ausschließlich auf Loopback. |
| `SPOOL_BROKER_DB` | `spool.db` | Nur Broker. SQLite-Dateipfad. Eine leere Angabe, eine nicht verwendbare Datenbank, eine fehlgeschlagene Migration oder ein neueres, vom Binary nicht unterstütztes Schema verhindert den Start. Das gesamte Verzeichnis einschließlich der SQLite-Nebendateien muss persistent und für den Broker beschreibbar sein. |

## Bootstrap, Autorisierung und ausgehende Verbindungen

| Variable | Standard | Gültigkeitsbereich und Fehlerverhalten |
| --- | --- | --- |
| `SPOOL_API_TOKEN` | Ungesetzt | Broker und Legacy. Genau 64 hexadezimale ASCII-Zeichen, ohne Zeilenumbruch. Legacy benötigt diese Variable. Im Broker muss genau eine der beiden Tokenquellen gesetzt sein. Ein leerer gesetzter Wert zählt als Quelle und ist ungültig. |
| `SPOOL_API_TOKEN_FILE` | Ungesetzt | Nur Broker. Pfad zu einer für die Prozess-UID lesbaren UTF-8-Datei mit höchstens 1.024 Bytes. SPOOL entfernt höchstens einen abschließenden LF- oder CRLF-Zeilenumbruch. Danach müssen genau 64 hexadezimale ASCII-Zeichen verbleiben. Eine leere, unlesbare, zu große oder ungültige Datei verhindert den Start. |
| `SPOOL_AUTHORIZATION_CONFIG` | Ungesetzt | Nur Broker. TOML-Datei mit Ressourcenberechtigungen pro Namespace und Anwendung. Ohne Datei gilt eine leere Anwendungspolicy. Ungültige oder nicht lesbare Datei und unbekannte konfigurierte Namespaces verhindern den Start. |
| `SPOOL_OAUTH2_CONFIG` | Ungesetzt | Nur Broker. TOML-Datei mit Issuer, Audience, HTTPS-JWKS-Adresse und Zuordnungen zu Anwendungsidentitäten. Ungültige oder nicht lesbare Datei, unbekannte Namespaces und ein fehlgeschlagener initialer JWKS-Abruf verhindern den Start. |
| `SPOOL_MONITORING_CONFIG` | Ungesetzt | Nur Broker. TOML-Datei mit höchstens 32 eindeutigen Queue- oder Subscription-Zielen. Ungültige oder nicht lesbare Datei und unbekannte Ziele verhindern den Start. Bei fehlender Angabe bleibt die Zielstatistik deaktiviert. |
| `SPOOL_WEBHOOK_NAMESPACE` | Ungesetzt | Nur Broker. Namespace für den eingebauten Webhook-Consumer. Ein ungültiger oder unbekannter Namespace verhindert den Start. |
| `SPOOL_WEBHOOK_TARGET` | Ungesetzt | Nur Broker. Queue oder Subscription im Format `queue:<name>` oder `subscription:<topic>/<name>`. Eine ungültige oder unbekannte Zielangabe verhindert den Start. |
| `SPOOL_WEBHOOK_URL` | Ungesetzt | Nur Broker. HTTP(S)-URL mit Host, ohne Credentials oder Fragment. Eine ungültige URL verhindert den Start. Zustellfehler am gültig konfigurierten Ziel werden zur Laufzeit behandelt. |

Die drei Webhook-Variablen werden gemeinsam gesetzt oder gemeinsam weggelassen. Ein neuer Datenbestand braucht die referenzierten Namespaces und Ziele, bevor die Dateien und Webhook-Variablen aktiviert werden. Fehler und Debug-Ausgaben halten den Bootstrap-Token geheim. Für Anwendungszugriffe wird ein eigener API-Key oder ein OAuth2-Access-Token verwendet. [Zweistufige Installation](../README.md) · [Zielstatistik und Monitoring-Datei](OPERATIONS.md)

Compose verwendet `/run/secrets/spool_bootstrap` als Token-Datei. Auf einem Host mit rootful Docker kann die Quelldatei mit Eigentümer `10001:10001` und Modus 0400 angelegt werden. Bei UID-Mapping gelten die entsprechenden Host-IDs. Prüfe den Dateizugriff als Runtime-UID im Container. [Verzeichnisse und Dateirechte](../README.md)

## Telemetrie

| Variable | Standard | Gültigkeitsbereich und Fehlerverhalten |
| --- | --- | --- |
| `SPOOL_TELEMETRY` | otlp | Broker und Legacy. otlp exportiert Traces, Metriken und Logs über gRPC. off lässt die lokalen strukturierten Logs aktiv. Andere gesetzte Werte verhindern den Start. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | Gemeinsamer gRPC-Endpunkt im OTLP-Modus. Die Exporter erlauben signalspezifische OTLP-Endpunkte. Fehler beim Erzeugen der Exporter können den Start verhindern. Ein vorübergehend unerreichbarer Collector wird beim Export diagnostiziert und ist unabhängig von der Broker-Readiness. Im Container verweist localhost auf den Brokercontainer. |
| `RUST_LOG` | `spool=info,opentelemetry_sdk=warn,opentelemetry_otlp=warn` | Broker und Legacy. Filter für die lokalen und weitergeleiteten Tracing-Ereignisse. Bei einem fehlenden oder vom Filterparser abgelehnten Wert verwendet SPOOL den eingebauten Filter. |

Alle drei Exporter verwenden ein programmiertes Timeout von zwei Sekunden pro Exportaufruf. Beim Prozessende werden die drei Provider nacheinander beendet. Das Budget beträgt drei Sekunden pro Provider und bis zu neun Sekunden zusammen, zusätzlich zum Broker-Shutdown. Export- und Providerfehler werden lokal diagnostiziert. Der Exit-Status folgt dem Ergebnis des Brokers. [Health und Telemetrie](OPERATIONS.md) · [OTLP-Umgebungsvariablen](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)

## Legacy-Modus

| Variable | Standard | Gültigkeitsbereich und Fehlerverhalten |
| --- | --- | --- |
| `SPOOL_JOURNAL_PATH` | `events.jsonl` | Legacy. Nicht leerer Pfad mit der Endung jsonl. Ungültiger oder nicht verwendbarer Pfad verhindert den Start. |
| `SPOOL_DELIVERY_URL` | Ungesetzt | Legacy. Standardziel für HTTP(S)-Zustellung mit Host und ohne Credentials. Ein ungültiger Wert verhindert den Start. Ohne URL wird an die Konsole ausgegeben. |
| `SPOOL_REPAIR_TAIL` | Ungesetzt | Legacy. Genau 1 erlaubt die Reparatur eines abgeschnittenen Journalendes. Andere gesetzte Werte sind ein Konfigurationsfehler. |
| `SPOOL_ROUTES_FILE` | Ungesetzt | Legacy. Optionaler Dateipfad zur TOML-Routing-Tabelle. Unlesbare Dateien und ungültige Routing-Regeln verhindern den Start. |
