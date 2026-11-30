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
    ".dockerignore"
    ".github"
    ".gitignore"
    "benchmarks"
    "docs"
    "ops"
    "src"
    "sdk"
    "tests"
    "examples"
    "scripts"
    "Cargo.toml"
    "Cargo.lock"
    "Dockerfile"
    "global.json"
    "rust-toolchain.toml"
    "otel-collector.yml"
    "routes.toml"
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

WORK_DIR="$(mktemp -d "$ARCHIVE_DIR/.archive.XXXXXX")"
trap 'rm -f -- "$WORK_DIR/paths" "$WORK_DIR/checked" "$WORK_DIR/content.zip"; rmdir -- "$WORK_DIR"' EXIT

# Lokale Änderungen und neue, sichtbare Dateien aufnehmen.
git ls-files --cached --others --exclude-standard --deduplicate -z -- "${INCLUDE[@]}" > "$WORK_DIR/paths"

# Ignore-Regeln gelten beim Export auch für Dateien, die bereits im Index stehen.
IGNORE_STATUS=0
git check-ignore --no-index --verbose --non-matching -z --stdin \
    < "$WORK_DIR/paths" > "$WORK_DIR/checked" || IGNORE_STATUS=$?
if (( IGNORE_STATUS > 1 )); then
    exit "$IGNORE_STATUS"
fi

FILES=()
while IFS= read -r -d '' _source && IFS= read -r -d '' _line \
    && IFS= read -r -d '' pattern && IFS= read -r -d '' path; do
    if [[ -n "$pattern" && "$pattern" != '!'* ]] || [[ ! -f "$path" || -L "$path" ]]; then
        continue
    fi
    parent="$path"
    while [[ "$parent" == */* ]]; do
        parent="${parent%/*}"
        if [[ -L "$parent" ]]; then
            continue 2
        fi
    done
    FILES+=("$path")
done < "$WORK_DIR/checked"

if (( ${#FILES[@]} == 0 )) || [[ -d "$ARCHIVE" ]]; then
    echo 'Fehler: Keine archivierbaren Dateien oder ungültiges ZIP-Ziel.' >&2
    exit 1
fi

# Als separate Datei schreiben, bis das neue ZIP vollständig ist.
zip -q -y "$WORK_DIR/content.zip" -- "${FILES[@]}"
mv -f -- "$WORK_DIR/content.zip" "$ARCHIVE"
echo "Archiv erfolgreich erstellt: $ARCHIVE"
