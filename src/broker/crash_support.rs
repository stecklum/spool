use std::{
    cell::RefCell,
    env,
    io::{self, BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::{OnceLock, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use rusqlite::Connection;

const WATCHDOG: Duration = Duration::from_secs(15);
pub(super) const REPETITIONS: usize = 5;

macro_rules! crash_points {
    ($($point:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(super) enum CrashPoint { $($point),+ }

        impl CrashPoint {
            fn name(self) -> &'static str {
                match self { $(Self::$point => $name),+ }
            }

            fn parse(name: &str) -> Self {
                match name { $($name => Self::$point),+, _ => panic!("unknown crash point {name}") }
            }
        }
    };
}

crash_points! {
    AfterMessageInsert => "after_message_insert",
    AfterFirstDeliveryInsert => "after_first_delivery_insert",
    BeforePublishCommit => "before_publish_commit",
    AfterPublishCommit => "after_publish_commit",
    AfterReceiveCommit => "after_receive_commit",
    AfterFirstBatchComplete => "after_first_batch_complete",
    AfterBatchCompleteCommit => "after_batch_complete_commit",
    AfterFirstGroupSavepoint => "after_first_group_savepoint",
    AfterGroupCommit => "after_group_commit",
    BeforeMigrationCommit => "before_migration_commit",
    AfterMigrationCommit => "after_migration_commit",
}

static ACTIVE: OnceLock<CrashPoint> = OnceLock::new();
thread_local! {
    static BEFORE_READY: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::default();
}

pub(super) fn before_ready(check: impl FnOnce() + 'static) {
    BEFORE_READY.with(|slot| assert!(slot.replace(Some(Box::new(check))).is_none()));
}

pub(super) fn checkpoint(point: CrashPoint) {
    if ACTIVE.get() != Some(&point) {
        return;
    }
    BEFORE_READY.with(|slot| {
        if let Some(check) = slot.take() {
            check();
        }
    });
    signal("READY", point.name());
    // No byte or EOF may permit the transaction to continue.
    let _ = io::stdin().read(&mut [0]);
    std::process::abort();
}

pub(super) fn signal(kind: &str, data: &str) {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "\nSPOOL_CRASH_{kind} {data}").unwrap();
    stdout.flush().unwrap();
}

pub(super) fn isolated_command(executable: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(executable);
    for (key, _) in env::vars_os() {
        let key_name = key.to_string_lossy();
        if key_name.starts_with("SPOOL_") || key_name.starts_with("OTEL_") {
            command.env_remove(key);
        }
    }
    command
}

pub(super) struct CrashProcess {
    child: Child,
    // Keep the checkpoint blocked while Child::wait reaps the process.
    _stdin: ChildStdin,
    lines: mpsc::Receiver<io::Result<String>>,
    reader: Option<JoinHandle<()>>,
    cleanup_marker: Option<PathBuf>,
}

impl CrashProcess {
    pub(super) fn checkpoint_child(path: &Path, point: CrashPoint) -> Self {
        Self::checkpoint_child_with(path, point, |_| {})
    }

    pub(super) fn checkpoint_child_with(
        path: &Path,
        point: CrashPoint,
        configure: impl FnOnce(&mut Command),
    ) -> Self {
        let mut command = isolated_command(env::current_exe().unwrap());
        command
            .args([
                "--ignored",
                "--exact",
                "broker::crash_support::crash_test_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SPOOL_TEST_DATABASE", path)
            .env("SPOOL_TEST_CRASH_POINT", point.name());
        configure(&mut command);
        let mut child = Self::spawn(&mut command);
        child.cleanup_marker = Some(path.with_extension("cleanup"));
        child
    }

    pub(super) fn spawn(command: &mut Command) -> Self {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|error| panic!("cannot spawn crash-test process: {error}"));
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (send, lines) = mpsc::channel();
        let mut process = Self {
            child,
            _stdin: stdin,
            lines,
            reader: None,
            cleanup_marker: None,
        };
        process.reader = Some(thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let failed = line.is_err();
                if send.send(line).is_err() || failed {
                    break;
                }
            }
        }));
        process
    }

    pub(super) fn wait_for(
        &mut self,
        description: &str,
        parse: impl Fn(&str) -> Option<String>,
    ) -> String {
        let deadline = Instant::now() + WATCHDOG;
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| panic!("watchdog expired waiting for {description}"));
            match self.lines.recv_timeout(remaining) {
                Ok(Ok(line)) => {
                    if let Some(value) = parse(&line) {
                        return value;
                    }
                }
                Ok(Err(error)) => {
                    panic!("reading child stdout while waiting for {description}: {error}")
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("watchdog expired waiting for {description}")
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    panic!(
                        "child closed stdout before {description}: {:?}",
                        self.child.try_wait().unwrap()
                    )
                }
            }
        }
    }

    pub(super) fn wait_ready(&mut self, point: CrashPoint) {
        let reached = self.wait_for(point.name(), |line| {
            line.strip_prefix("SPOOL_CRASH_READY ").map(str::to_owned)
        });
        assert_eq!(reached, point.name());
    }

    pub(super) fn kill(mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "child exited before the kill"
        );
        self.child.kill().expect("kill spawned test process");
        let status = self.child.wait().expect("reap spawned test process");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(9), "expected SIGKILL, got {status}");
        }
        #[cfg(not(unix))]
        assert!(
            !status.success(),
            "expected abrupt termination, got {status}"
        );
        if let Some(marker) = &self.cleanup_marker {
            assert!(
                !marker.exists(),
                "child ran Rust cleanup before terminating"
            );
        }
    }
}

impl Drop for CrashProcess {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

pub(super) fn assert_database_integrity(connection: &Connection, expected_version: i64) {
    let mut check = connection.prepare("PRAGMA integrity_check").unwrap();
    let results = check
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(results, ["ok"]);
    assert!(
        connection
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .query([])
            .unwrap()
            .next()
            .unwrap()
            .is_none()
    );
    let version = connection
        .pragma_query_one::<i64>(None, "user_version")
        .unwrap();
    assert_eq!(version, expected_version);
    let violations = |sql| {
        connection
            .query_row(sql, [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(
        violations(
            "SELECT count(*) FROM deliveries
        WHERE state <> 'leased' AND lease_owner_application IS NOT NULL"
        ),
        0
    );
    assert_eq!(
        violations(
            "SELECT count(*) FROM publish_deduplication p
        JOIN messages m ON m.id=p.message_id
        WHERE p.deduplication_key IS NOT m.deduplication_key"
        ),
        0
    );
    if version >= 10 {
        assert_eq!(
            violations(
                "SELECT count(*) FROM deliveries d JOIN messages m ON m.id=d.message_id
            WHERE d.message_expires_at_unix_ms IS NOT m.expires_at_unix_ms"
            ),
            0
        );
    }
}

#[test]
#[ignore = "spawned by crash-test parent"]
fn crash_test_child() {
    let point = CrashPoint::parse(
        &env::var("SPOOL_TEST_CRASH_POINT").expect("crash child requires a point"),
    );
    let path = env::var_os("SPOOL_TEST_DATABASE").expect("crash child requires a database");
    ACTIVE.set(point).unwrap();
    struct CleanupMarker(PathBuf);
    impl Drop for CleanupMarker {
        fn drop(&mut self) {
            let _ = std::fs::write(&self.0, b"Rust drop ran");
        }
    }
    let path = Path::new(&path);
    let _cleanup = CleanupMarker(path.with_extension("cleanup"));
    if point == CrashPoint::AfterPublishCommit {
        super::api::run_publish_crash(path);
    } else {
        super::store::crash_tests::run_child(path, point);
    }
    panic!("operation returned before {point:?}");
}
