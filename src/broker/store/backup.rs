use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};

use super::migrations::MIGRATIONS;

const LIMIT: Duration = Duration::from_secs(300);
const SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];

// Never forward SQLite diagnostics containing database values or schema text.
fn sql(error: rusqlite::Error) -> io::Error {
    match error.sqlite_error_code() {
        Some(code) => io::Error::other(format!("SQLite error: {code:?}")),
        None => io::Error::other("invalid SQLite database"),
    }
}

fn check_time(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "backup deadline exceeded",
        ));
    }
    Ok(())
}

fn standalone(path: &Path) -> io::Result<()> {
    for suffix in SIDECARS {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        match fs::symlink_metadata(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
            Ok(_) => return Err(io::Error::other("unexpected SQLite sidecar")),
        }
    }
    Ok(())
}

fn reader(path: &Path, deadline: Instant) -> io::Result<Connection> {
    if !fs::metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular database file",
        ));
    }
    let mut db =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql)?;
    db.busy_timeout(Duration::from_secs(1)).map_err(sql)?;
    db.progress_handler(10_000, Some(move || Instant::now() >= deadline))
        .map_err(sql)?;
    db.execute_batch("PRAGMA trusted_schema=OFF; BEGIN")
        .map_err(sql)?;
    Ok(db)
}

fn copy(source: &Path, temp: &Path, deadline: Instant) -> io::Result<()> {
    let db = reader(source, deadline)?;
    // Establish a WAL read snapshot before stepping, so writes cannot
    // continually restart the copy. Release it before the full scan.
    db.pragma_query_one::<i64>(None, "user_version")
        .map_err(sql)?;
    let mut dest =
        Connection::open_with_flags(temp, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(sql)?;
    dest.busy_timeout(Duration::from_secs(1)).map_err(sql)?;
    let backup = Backup::new(&db, &mut dest).map_err(sql)?;
    loop {
        check_time(deadline)?;
        match backup.step(128).map_err(sql)? {
            StepResult::Done => break,
            StepResult::More => (),
            StepResult::Busy | StepResult::Locked => thread::sleep(Duration::from_millis(25)),
            _ => return Err(io::Error::other("unexpected backup status")),
        }
    }
    drop(backup);
    drop(db);
    // Only change the private copy. A WAL-format header can require
    // writable sidecars even when all pages are in the main file.
    let mode: String = dest
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .map_err(sql)?;
    if mode != "delete" {
        return Err(io::Error::other("could not finalize standalone backup"));
    }
    dest.close().map_err(|(_, e)| sql(e))
}

/// Publish a verified snapshot without replacing an existing file.
/// Returns the SQLite user version of the snapshot.
pub fn create(source: &Path, output: &Path) -> io::Result<u32> {
    let deadline = Instant::now() + LIMIT;
    if output.try_exists()?
        || SIDECARS.iter().any(|s| {
            output
                .as_os_str()
                .as_encoded_bytes()
                .ends_with(s.as_bytes())
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output exists or is a reserved SQLite path",
        ));
    }
    standalone(output)?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = File::open(parent)?;
    // Contain SQLite journals as well as the main file on every error path.
    let stage = tempfile::Builder::new()
        .prefix(".spool-backup-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)?;
    let path = stage.path().join("snapshot");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    copy(source, &path, deadline)?;
    let version = verify_until(&path, deadline)?;
    file.sync_all()?;
    standalone(output)?;
    check_time(deadline)?;
    // link(2) is atomic and fails if another process won the destination.
    fs::hard_link(&path, output)?;
    drop(stage);
    dir.sync_all().map_err(|e| {
        io::Error::other(format!(
            "backup published but directory sync failed, durability uncertain: {e}"
        ))
    })?;
    Ok(version)
}

/// Check a standalone rollback-format snapshot read-only and return its schema version.
pub fn verify(path: &Path) -> io::Result<u32> {
    verify_until(path, Instant::now() + LIMIT)
}

fn verify_until(path: &Path, deadline: Instant) -> io::Result<u32> {
    check_time(deadline)?;
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a standalone backup file",
        ));
    }
    standalone(path)?;
    // Opening even a read-only WAL connection can create -wal and -shm.
    let mut header = [0; 20];
    File::open(path)?.read_exact(&mut header)?;
    if header[18..] != [1, 1] {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a standalone rollback-format backup",
        ));
    }
    let db = reader(path, deadline)?;
    let version: u32 = db.pragma_query_one(None, "user_version").map_err(sql)?;
    let scripts = MIGRATIONS
        .get(..version as usize)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| io::Error::other(format!("unsupported SPOOL schema {version}")))?;
    // user_version alone is not a SPOOL identifier. Build the expected
    // catalog in memory, never applying scripts to either input file.
    let reference = Connection::open_in_memory().map_err(sql)?;
    for script in scripts {
        reference.execute_batch(script).map_err(sql)?;
    }
    if !compatible_catalog(&db, &reference).map_err(sql)? {
        return Err(io::Error::other("unexpected SPOOL schema objects"));
    }
    let integrity: String = db.pragma_query_one(None, "integrity_check").map_err(sql)?;
    if integrity != "ok"
        || db
            .prepare("PRAGMA foreign_key_check")
            .map_err(sql)?
            .exists([])
            .map_err(sql)?
    {
        return Err(io::Error::other(
            "backup integrity or foreign key check failed",
        ));
    }
    check_time(deadline)?;
    Ok(version)
}

// Match required objects by type and name before considering extensions.
// SQLite stores CHECK clauses, trigger bodies and partial-index predicates
// only in the DDL. Preserve that text, including whitespace inside literals.
fn compatible_catalog(db: &Connection, reference: &Connection) -> rusqlite::Result<bool> {
    const OBJECTS: &str = "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
                           WHERE name NOT GLOB 'sqlite_*'";
    let mut required = reference
        .prepare(OBJECTS)?
        .query_map([], |row| {
            Ok((
                (row.get::<_, String>(0)?, row.get::<_, String>(1)?),
                (row.get::<_, String>(2)?, row.get::<_, String>(3)?),
            ))
        })?
        .collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()?;

    // Read only main's metadata, without interpolating operator-defined names.
    let mut ordinary = db.prepare(
        "SELECT 1 FROM pragma_index_list(?1, 'main')
         WHERE name = ?2 AND origin = 'c' AND [unique] = 0 AND partial = 0
           AND NOT EXISTS (
             SELECT 1 FROM pragma_index_xinfo(?2, 'main') WHERE key = 1 AND cid < 0
           )",
    )?;
    let mut objects = db.prepare(OBJECTS)?;
    let mut rows = objects.query([])?;
    while let Some(row) = rows.next()? {
        let key = (row.get::<_, String>(0)?, row.get::<_, String>(1)?);
        let table: String = row.get(2)?;
        if let Some((owner, ddl)) = required.remove(&key) {
            let actual: String = row.get(3)?;
            if table != owner || actual.trim() != ddl.trim() {
                return Ok(false);
            }
        } else if key.0 != "index" || !ordinary.exists([&table, &key.1])? {
            return Ok(false);
        }
    }
    Ok(required.is_empty())
}
