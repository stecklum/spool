#![cfg(unix)]

use rusqlite::Connection;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Output},
    thread,
};

#[path = "../src/broker/store/schema.rs"]
mod schema;

fn database(dir: &Path) -> Connection {
    let db = Connection::open(dir.join("live")).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    for script in schema::MIGRATIONS {
        db.execute_batch(script).unwrap();
    }
    db.pragma_update(None, "user_version", schema::MIGRATIONS.len() as i64)
        .unwrap();
    db
}

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spoolctl"))
        .current_dir(dir)
        .env("PATH", "")
        .arg("backup")
        .args(args)
        .output()
        .unwrap()
}

fn create(dir: &Path) -> Output {
    cli(dir, &["create", "--source", "live", "--output", "copy"])
}

#[test]
fn snapshot_under_wal_writes_is_private_and_standalone() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let db = database(dir);
    db.execute_batch("INSERT INTO namespaces(name) VALUES ('before')")
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_spoolctl"))
        .current_dir(dir)
        .env("PATH", "")
        .args(["backup", "create", "--source", "live", "--output", "copy"])
        .spawn()
        .unwrap();
    let mut count = 0;
    loop {
        db.execute_batch(&format!(
            "BEGIN; INSERT INTO namespaces(name) VALUES ('a{count}'), ('b{count}'); COMMIT;"
        ))
        .unwrap();
        count += 1;
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(dir.join("live-wal").exists());
    let path = dir.join("copy");
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    let before = fs::read(&path).unwrap();
    let verify = cli(dir, &["verify", "copy"]);
    assert!(verify.status.success(), "{verify:?}");
    assert!(
        String::from_utf8(verify.stdout)
            .unwrap()
            .contains(&format!("schema={}", schema::MIGRATIONS.len()))
    );
    assert!(
        !cli(dir, &["verify", "copy", "--expect-schema", "999"])
            .status
            .success()
    );
    assert_eq!(before, fs::read(&path).unwrap());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 4);
    let snapshot =
        Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let rows: i64 = snapshot
        .query_row("SELECT count(*) FROM namespaces", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows % 2, 1);
    assert!(
        snapshot
            .prepare("SELECT 1 FROM namespaces WHERE name='before'")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn failures_leave_no_ready_file_or_staging_directory() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    assert!(!create(dir).status.success());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
    let live = dir.join("live");
    fs::write(&live, b"corrupt-private-payload").unwrap();
    assert!(!cli(dir, &["verify", "live"]).status.success());
    assert!(!create(dir).status.success());
    fs::remove_file(&live).unwrap();
    let foreign = Connection::open(&live).unwrap();
    foreign
        .execute_batch("CREATE TABLE unrelated(x); PRAGMA user_version=1;")
        .unwrap();
    drop(foreign);
    assert!(!cli(dir, &["verify", "live"]).status.success());
    assert!(!create(dir).status.success());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 1);
    fs::remove_file(&live).unwrap();
    let db = database(dir);
    db.execute_batch("PRAGMA foreign_keys=OFF; INSERT INTO subscriptions(namespace,topic_name,name) VALUES ('demo','missing','private')").unwrap();
    let result = create(dir);
    assert!(!result.status.success());
    let error = String::from_utf8(result.stderr).unwrap();
    assert!(error.contains("foreign key"), "{error}");
    assert!(!error.contains("private"));
    assert_eq!(fs::read_dir(dir).unwrap().count(), 3);
}

#[test]
fn refuses_existing_files_aliases_and_stale_sidecars() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let _db = database(dir);
    let path = dir.join("copy");
    fs::write(&path, b"keep").unwrap();
    assert!(!create(dir).status.success());
    assert_eq!(fs::read(&path).unwrap(), b"keep");
    fs::remove_file(&path).unwrap();
    symlink("live", &path).unwrap();
    assert!(!create(dir).status.success());
    fs::remove_file(&path).unwrap();
    fs::write(dir.join("copy-wal"), b"keep").unwrap();
    assert!(!create(dir).status.success());
    assert!(!path.exists());
    assert_eq!(fs::read(dir.join("copy-wal")).unwrap(), b"keep");
}

#[test]
fn operator_indexes_survive_but_schema_changes_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let db = database(dir);
    db.execute_batch("CREATE INDEX operator_lookup ON messages(subject)")
        .unwrap();
    let result = create(dir);
    assert!(result.status.success(), "{result:?}");
    assert!(cli(dir, &["verify", "copy"]).status.success());
    let path = dir.join("copy");
    let original = fs::read(&path).unwrap();
    let copy = Connection::open(&path).unwrap();
    assert!(
        copy.prepare("SELECT 1 FROM messages INDEXED BY operator_lookup")
            .is_ok()
    );
    drop(copy);
    for change in [
        "DROP INDEX messages_by_namespace_id",
        "DROP INDEX messages_by_namespace_id; CREATE INDEX messages_by_namespace_id ON messages(subject)",
        "DROP TRIGGER finish_delivery_attempt",
        "CREATE TRIGGER extra AFTER INSERT ON messages BEGIN SELECT 1; END",
        "CREATE UNIQUE INDEX extra ON messages(subject)",
        "CREATE INDEX extra ON messages(lower(subject))",
        "CREATE INDEX extra ON messages(subject) WHERE id > 1",
        "ALTER TABLE messages ADD COLUMN extra TEXT",
        "PRAGMA user_version=23",
    ] {
        let copy = Connection::open(&path).unwrap();
        copy.execute_batch(change).unwrap();
        drop(copy);
        let result = cli(dir, &["verify", "copy"]);
        assert!(!result.status.success(), "{change}");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("unexpected SPOOL schema"),
            "{change}: {result:?}"
        );
        fs::write(&path, &original).unwrap();
    }
}

#[test]
fn verify_rejects_a_wal_header_without_creating_sidecars() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    drop(database(dir));
    let before = fs::read(dir.join("live")).unwrap();
    assert_eq!(&before[18..20], &[2, 2]);
    assert!(!cli(dir, &["verify", "live"]).status.success());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 1);
    assert_eq!(fs::read(dir.join("live")).unwrap(), before);
}
