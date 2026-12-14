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

#[path = "../../broker/store/schema.rs"]
mod schema;

const LIMIT: Duration = Duration::from_secs(300);
const SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];

pub(super) fn run(args: &[&str]) -> io::Result<()> {
    let deadline = Instant::now() + LIMIT;
    let version = match args {
        ["create", "--source", source, "--output", output] => {
            create(Path::new(source), Path::new(output), deadline)?
        }
        ["verify", path] => verify(Path::new(path), deadline)?,
        ["verify", path, "--expect-schema", expected] => {
            let expected = expected
                .parse::<u32>()
                .map_err(|_| super::invalid("invalid schema number"))?;
            let actual = verify(Path::new(path), deadline)?;
            if actual != expected {
                return Err(io::Error::other(format!(
                    "expected schema {expected}, found {actual}"
                )));
            }
            actual
        }
        _ => return Err(super::invalid(super::USAGE)),
    };
    println!("backup verified schema={version}");
    Ok(())
}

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
        return Err(super::invalid("expected a regular database file"));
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

fn create(source: &Path, output: &Path, deadline: Instant) -> io::Result<u32> {
    if output.try_exists()?
        || SIDECARS.iter().any(|s| {
            output
                .as_os_str()
                .as_encoded_bytes()
                .ends_with(s.as_bytes())
        })
    {
        return Err(super::invalid("output exists or is a reserved SQLite path"));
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
    let version = verify(&path, deadline)?;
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

fn verify(path: &Path, deadline: Instant) -> io::Result<u32> {
    check_time(deadline)?;
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(super::invalid("expected a standalone backup file"));
    }
    standalone(path)?;
    // Opening even a read-only WAL connection can create -wal and -shm.
    let mut header = [0; 20];
    File::open(path)?.read_exact(&mut header)?;
    if header[18..] != [1, 1] {
        return Err(super::invalid(
            "expected a standalone rollback-format backup",
        ));
    }
    let db = reader(path, deadline)?;
    let version: u32 = db.pragma_query_one(None, "user_version").map_err(sql)?;
    let scripts = schema::MIGRATIONS
        .get(..version as usize)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| io::Error::other(format!("unsupported SPOOL schema {version}")))?;
    // user_version alone is not a SPOOL identifier. Build the expected
    // catalog in memory, never applying scripts to either input file.
    let reference = Connection::open_in_memory().map_err(sql)?;
    for script in scripts {
        reference.execute_batch(script).map_err(sql)?;
    }
    if catalog(&db).map_err(sql)? != catalog(&reference).map_err(sql)? {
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

fn catalog(db: &Connection) -> rusqlite::Result<Vec<(String, String)>> {
    db.prepare("SELECT type, sql FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY type, name LIMIT 1024")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect()
}
