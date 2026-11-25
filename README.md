# SPOOL

## SQLite-Baseline aus Kapitel 39

```sh
cargo test --release benchmark_single_message_commits -- --ignored --nocapture
```

Der Benchmark misst den synchronen Message Store mit einer SQLite-Verbindung, WAL und `synchronous=FULL`. Nach 100 Aufwärm-Inserts folgen 5.000 sequenzielle Inserts mit je 1 KiB Payload und einem Commit pro Nachricht. SQLite verwendet den automatischen Checkpoint-Standardwert.

Erster Lauf am 25. November 2026 auf einem MacBook Pro (Mac16,7, Apple M4 Pro, 24 GB RAM) mit macOS 27.2.1, lokalem APFS, Rust 1.99.0 und SQLite 3.54.1 (`rusqlite` 0.43.0, `bundled`). Die temporäre SQLite-Datei lag auf dem lokalen APFS-Datenvolume. Für einen Lauf auf einem anderen Datenträger kann `TMPDIR` auf ein dort vorhandenes Verzeichnis gesetzt werden.

| Messwert | Ergebnis |
| --- | ---: |
| Gesamtdauer | 239,164 ms |
| Durchsatz | 20.906,13 Nachrichten/s |
| P50 | 40,167 µs |
| P95 | 98,750 µs |
| P99 | 150,709 µs |
| Maximum | 883,041 µs |
