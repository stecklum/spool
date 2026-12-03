#![cfg(unix)]

use std::{
    fs,
    net::{TcpListener, TcpStream},
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use rusqlite::{Connection, OpenFlags};

struct Broker(Child);

impl Broker {
    fn start(directory: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spool"));
        for (name, _) in std::env::vars_os() {
            let key = name.to_string_lossy();
            if key.starts_with("SPOOL_") || key.starts_with("OTEL_") {
                command.env_remove(name);
            }
        }
        Self(
            command
                .current_dir(directory)
                .env("SPOOL_AUTH_CONFIG", "auth.toml")
                .env("SPOOL_BIND_ADDR", "127.0.0.1:0")
                .env("SPOOL_TELEMETRY", "off")
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    fn wait_until(&mut self, timeout: Duration, mut check: impl FnMut() -> bool) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            assert!(
                self.0.try_wait().unwrap().is_none(),
                "broker exited during startup"
            );
            if check() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("broker condition was not met before the deadline");
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn federated_deployment_records_local_metrics_and_restarts_after_a_crash() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let path = temp.path();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = path.join("admin.sock");
    let secret = path.join("client-secret");
    fs::write(&secret, "test-secret").unwrap();
    let management = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = management.local_addr().unwrap();
    let uid = fs::metadata(path).unwrap().uid();
    fs::write(
        path.join("auth.toml"),
        format!(
            r#"
version = 1
[data.api_keys]
enabled = true
max_ttl = "1h"
[control]
socket = "{}"
allowed_uids = [{uid}]
[management]
bind_addr = "{address}"
origin = "https://console.example"
[management.oidc]
issuer = "https://issuer.example/"
client_id = "console"
client_secret_file = "{}"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "test-mfa"
[management.oauth2]
issuer = "https://issuer.example/"
jwks_url = "https://issuer.example/jwks"
audience = "management"
max_token_ttl = "5m"
"#,
            socket.display(),
            secret.display()
        ),
    )
    .unwrap();
    drop(management);

    let mut broker = Broker::start(path);
    broker.wait_until(Duration::from_secs(12), || {
        Connection::open_with_flags(
            path.join("spool.db.telemetry.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .and_then(|db| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM samples WHERE scope = 'broker')",
                [],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap_or(false)
    });
    broker.0.kill().unwrap();
    broker.0.wait().unwrap();
    assert!(
        fs::symlink_metadata(&socket)
            .unwrap()
            .file_type()
            .is_socket()
    );
    drop(broker);

    let mut restarted = Broker::start(path);
    restarted.wait_until(Duration::from_secs(5), || {
        TcpStream::connect(address).is_ok()
    });
    assert!(std::os::unix::net::UnixStream::connect(&socket).is_ok());
}
