# Retention-Abfrage in Schema 11

Die Kandidatenabfrage liest eine Seite eines Namespaces streng aufsteigend ab der übergebenen Message-ID. `messages_by_namespace_id` deckt diese Suche und Reihenfolge ab. Für den Deduplizierungsschutz genügt eine Suche nach `message_id` in `deduplication_by_message`. Message-IDs sind in der gesamten Datenbank eindeutig. Der zusammengesetzte Fremdschlüssel erzwingt die Zugehörigkeit zu Namespace und Ziel. Der eindeutige Index `messages_publish_identity` bleibt für diesen Fremdschlüssel erhalten.

## Vergleich der Abfragepläne

Am 29. November 2026 wurden mit SQLite CLI 3.54.1 ein temporärer Bestand mit 8.200 Messages in zwei Namespaces und 4.098 Deduplizierungseinträgen sowie eine Kandidatenseite für `demo` ab Cursor 7800 geprüft. Schema 10 wurde mit der vorhandenen Backup-Routine gesichert und in ein separates Verzeichnis kopiert. Die Kopie meldete Schema 10, `integrity_check` lieferte `ok` und `foreign_key_check` lieferte keine Zeilen. Migration 011 wurde anschließend auf der Ausgangsdatenbank ausgeführt.

Der Plan für die alte Abfrage unter Schema 10 zeigt einen temporären Sortierschritt.

```text
SEARCH m USING INDEX messages_publish_identity (namespace=?)
CORRELATED SCALAR SUBQUERY 1
SEARCH p USING INDEX sqlite_autoindex_publish_deduplication_1 (namespace=? AND target_kind=? AND target_name=?)
USE TEMP B-TREE FOR ORDER BY
```

Der Plan für die neue Abfrage unter Schema 11 zeigt die Suche über beide neuen Indizes.

```text
SEARCH m USING INDEX messages_by_namespace_id (namespace=? AND id>?)
CORRELATED SCALAR SUBQUERY 1
SEARCH p USING COVERING INDEX deduplication_by_message (message_id=?)
```

Beide Abfragen lieferten dieselben 100 IDs in derselben Reihenfolge und stimmten bei allen Schutzentscheidungen überein. 75 Messages waren geschützt. Die Probe deckt Deduplizierung über Message-Metadaten, über den separaten Eintrag und über beide Quellen ab. Für die neue Abfrage entfiel der zusätzliche Sortierschritt.

## Reproduzieren

```sh
cargo test --locked retention_ -- --nocapture
cargo test --locked migration_011_preserves_schema_ten_data_and_reopens
cargo test --release --locked crash_parent_preserves_schema_migration_atomicity \
  -- --ignored --nocapture --test-threads=1
```

Der Rust-Test legt eine eigene Schema-10-Datenbank an und vergleicht die Abfragen vor und nach dem regulären Store-Upgrade. Er prüft einzelne Eigenschaften des Queryplans. SQLite kann die Darstellung des Plans zwischen Versionen ändern. Der Test verwendet darum keinen vollständigen Text-Snapshot.

Der Dry-Run prüft 100 Messages und meldet 25 löschbare Deliveries, während der Datenbestand erhalten bleibt. Der anschließende Schreibtest löscht genau diese 25 Messages mit ihren Deliveries. Weitere Tests prüfen vollständige Fan-outs, den Abbruch an der Grenze von 1.000 Deliveries, den Cursor für die Folgeseite und den Schutz übergroßer Fan-outs.
