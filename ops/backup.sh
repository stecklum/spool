#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -ne 2 || ! -f "$1" ]]; then
    printf 'Usage: %s DATABASE BACKUP_DIRECTORY\n' "$0" >&2
    exit 2
fi
source_dir="$(cd -- "$(dirname -- "$1")" && pwd -P)"
source_database="$source_dir/$(basename -- "$1")"
mkdir -p -- "$2"
destination="$(cd -- "$2" && pwd -P)"
work="$(mktemp -d "$destination/.spool-backup.XXXXXXXX")"
trap 'rm -f -- "$work/backup.db" "$work/backup.db-wal" "$work/backup.db-shm" "$work/backup.db-journal"; rmdir -- "$work"' EXIT

(
    cd -- "$work"
    sqlite3 -batch -bail -init /dev/null -readonly "$source_database" ".timeout 5000" ".backup backup.db"
    [[ -s backup.db ]]
    # The private online-backup image is complete and can be inspected without creating WAL sidecars.
    integrity="$(sqlite3 -batch -bail -init /dev/null -readonly "file:backup.db?immutable=1" 'PRAGMA integrity_check;')"
    foreign_keys="$(sqlite3 -batch -bail -init /dev/null -readonly "file:backup.db?immutable=1" 'PRAGMA foreign_key_check;')"
    if [[ "$integrity" != ok || -n "$foreign_keys" ]]; then
        echo 'Backup integrity or foreign-key check failed.' >&2
        exit 1
    fi
)
suffix="${work##*.}"
file="$destination/spool-backup-$(date -u +%Y%m%dT%H%M%SZ)-$suffix.db"
ln -- "$work/backup.db" "$file"
printf '%s\n' "$file"
