#!/usr/bin/env bash
set -euo pipefail

# Projektverzeichnis unabhängig vom Aufrufverzeichnis bestimmen
PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

# Archivname aus dem ersten Parameter oder Standardname
ARCHIVE="${1:-project.zip}"
ARCHIVE="${ARCHIVE##*/}"

# .zip-Endung automatisch ergänzen
[[ "$ARCHIVE" == *.zip ]] || ARCHIVE="${ARCHIVE}.zip"

# Archive immer im archives-Ordner des Projekts erstellen
ARCHIVE_DIR="$PROJECT_DIR/archives"
ARCHIVE="$ARCHIVE_DIR/$ARCHIVE"

# Dateien und Ordner relativ zum Projektverzeichnis
INCLUDE=(
    "src"
    "tests"
    "examples"
    "Cargo.toml"
    "Cargo.lock"
    "README.md"
)

# Prüfen, ob alle Pfade existieren
for path in "${INCLUDE[@]}"; do
    if [[ ! -e "$path" ]]; then
        echo "Fehler: '$path' existiert nicht." >&2
        exit 1
    fi
done

mkdir -p "$ARCHIVE_DIR"

# Vorhandenes Archiv entfernen
rm -f "$ARCHIVE"

# Dateien und Ordner archivieren
zip -r "$ARCHIVE" "${INCLUDE[@]}"

echo "Archiv erfolgreich erstellt: $ARCHIVE"
