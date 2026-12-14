#[cfg(unix)]
#[path = "spoolctl/backup.rs"]
mod backup;

#[cfg(unix)]
#[path = "../retry_update.rs"]
mod retry_update;

#[cfg(unix)]
#[path = "../control_protocol.rs"]
mod protocol;

#[cfg(unix)]
use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[cfg(unix)]
use tokio::net::UnixStream;

#[cfg(unix)]
use protocol::{Command, Response};

#[cfg(unix)]
const USAGE: &str = "\
Usage: spoolctl backup create --source PATH --output PATH
       spoolctl backup verify PATH [--expect-schema N]
       spoolctl [--socket PATH] COMMAND

Control commands:
  setup-code
  admin reset-password
  namespace create NAME
  queue create --namespace NAMESPACE NAME
  queue {status|pause|resume} --namespace NAMESPACE NAME
  topic create --namespace NAMESPACE NAME
  subscription create --namespace NAMESPACE --topic TOPIC NAME [--filter PATTERN]...
  subscription {status|pause|resume} --namespace NAMESPACE --topic TOPIC NAME
  policy apply --file FILE [--expected-revision REVISION]
  policy status
  message history --namespace NAMESPACE --id ID [--before DELIVERY_ID]
  delivery history --namespace NAMESPACE --id ID
  retry-policy show --namespace NAMESPACE TARGET
  retry-policy set --namespace NAMESPACE TARGET --initial-delay DURATION --multiplier NUMBER --max-delay DURATION --max-attempts N --expected-revision REVISION
  retry-policy reset --namespace NAMESPACE TARGET --expected-revision REVISION
  TARGET is --queue NAME or --topic TOPIC --subscription NAME
  retention status --namespace NAMESPACE
  retention enable --namespace NAMESPACE --days DAYS
  retention disable --namespace NAMESPACE
  api-key issue --namespace NAMESPACE --application NAME --ttl DURATION --secret-out FILE
  api-key list --namespace NAMESPACE [--after ID]
  api-key revoke --namespace NAMESPACE --id ID

DURATION accepts whole seconds, minutes, hours or days (for example 2160h).";

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("spoolctl requires Unix-domain sockets.");
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("spoolctl: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
fn run() -> io::Result<()> {
    let args = env::args_os()
        .skip(1)
        .map(|argument| {
            argument
                .into_string()
                .map_err(|_| invalid("arguments must be valid UTF-8"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    if matches!(args.as_slice(), ["--help"] | ["-h"]) {
        println!("{USAGE}");
        return Ok(());
    }

    if let ["backup", rest @ ..] = args.as_slice() {
        return backup::run(rest);
    }

    run_control(&args)
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn run_control(args: &[&str]) -> io::Result<()> {
    let (socket, args) = match args {
        ["--socket", socket, args @ ..] => (PathBuf::from(socket), args),
        args => {
            let database =
                PathBuf::from(env::var_os("SPOOL_BROKER_DB").unwrap_or_else(|| "spool.db".into()));
            (protocol::default_socket(&database), args)
        }
    };
    let (command, mut output) = parse(args)?;
    let socket = socket.as_path();
    let response = request(socket, &command).await?;
    match response {
        Response::Done => {}
        Response::LocalAdminCode { code } => println!("{code}"),
        Response::History { page } => println!("{page}"),
        Response::RetryPolicy { policy } | Response::Retention { policy } => println!("{policy}"),
        Response::PolicyRevision { revision } => println!("{revision}"),
        Response::KeyIssued { id, credential } => {
            let Command::IssueKey { namespace, .. } = command else {
                return Err(invalid("unexpected key response"));
            };
            let output = output
                .as_mut()
                .expect("key issuance requires an output file");
            if let Err(error) = output.write(&credential) {
                let revoked = request(
                    socket,
                    &Command::RevokeKey {
                        namespace,
                        id: id.clone(),
                    },
                )
                .await;
                if !matches!(revoked, Ok(Response::Done)) {
                    return Err(io::Error::other(format!(
                        "could not save the key ({error}); revoke key ID {id}"
                    )));
                }
                return Err(error);
            }
            println!("{id}");
        }
        list @ (Response::Keys { .. } | Response::DeliveryState { .. }) => {
            println!(
                "{}",
                serde_json::to_string(&list).map_err(io::Error::other)?
            );
        }
        Response::Error { message } => return Err(io::Error::other(message)),
    }
    Ok(())
}

#[cfg(unix)]
fn delivery_state_command(
    action: &str,
    namespace: &str,
    name: &str,
    topic: Option<&str>,
) -> Command {
    Command::DeliveryState {
        namespace: namespace.to_owned(),
        name: name.to_owned(),
        topic: topic.map(str::to_owned),
        paused: (action != "status").then_some(action == "pause"),
    }
}

#[cfg(unix)]
async fn request(socket: &Path, command: &Command) -> io::Result<Response> {
    let mut stream = UnixStream::connect(socket).await?;
    protocol::write(&mut stream, command, protocol::MAX_REQUEST_BYTES).await?;
    protocol::read(&mut stream, protocol::MAX_RESPONSE_BYTES).await
}

#[cfg(unix)]
fn parse(args: &[&str]) -> io::Result<(Command, Option<SecretOutput>)> {
    let positive_id = |value: &str| {
        value
            .parse::<i64>()
            .ok()
            .filter(|id| *id > 0)
            .ok_or_else(|| invalid("Expected a positive ID."))
    };
    let (command, output) = match *args {
        ["delivery", "history", "--namespace", namespace, "--id", id] => (
            Command::DeliveryHistory {
                namespace: namespace.into(),
                id: positive_id(id)?,
            },
            None,
        ),
        [
            "message",
            "history",
            "--namespace",
            namespace,
            "--id",
            id,
            ref tail @ ..,
        ] => {
            let before = match *tail {
                [] => None,
                ["--before", cursor] => Some(positive_id(cursor)?),
                _ => return Err(invalid(USAGE)),
            };
            (
                Command::MessageHistory {
                    namespace: namespace.into(),
                    id: positive_id(id)?,
                    before,
                },
                None,
            )
        }
        ["retry-policy", op, "--namespace", namespace, ref rest @ ..] => {
            (retry_command(namespace, op, rest)?, None)
        }
        ["retention", "status", "--namespace", namespace] => (
            Command::RetentionStatus {
                namespace: namespace.into(),
            },
            None,
        ),
        ["retention", "disable", "--namespace", namespace] => (
            Command::RetentionDisable {
                namespace: namespace.into(),
            },
            None,
        ),
        [
            "retention",
            "enable",
            "--namespace",
            namespace,
            "--days",
            days,
        ] => (
            Command::RetentionEnable {
                namespace: namespace.into(),
                days: days
                    .parse()
                    .ok()
                    .filter(|n: &u32| *n >= 7)
                    .ok_or_else(|| invalid("retention requires at least seven whole days"))?,
            },
            None,
        ),
        ["setup-code"] => (Command::LocalAdminCode { reset: false }, None),
        ["admin", "reset-password"] => (Command::LocalAdminCode { reset: true }, None),
        ["namespace", "create", namespace] => (
            Command::CreateNamespace {
                namespace: namespace.to_owned(),
            },
            None,
        ),
        ["queue", "create", "--namespace", namespace, queue] => (
            Command::CreateQueue {
                namespace: namespace.to_owned(),
                queue: queue.to_owned(),
            },
            None,
        ),
        ["topic", "create", "--namespace", namespace, topic] => (
            Command::CreateTopic {
                namespace: namespace.to_owned(),
                topic: topic.to_owned(),
            },
            None,
        ),
        [
            "subscription",
            "create",
            "--namespace",
            namespace,
            "--topic",
            topic,
            subscription,
            ref filter_args @ ..,
        ] => (
            Command::CreateSubscription {
                namespace: namespace.to_owned(),
                topic: topic.to_owned(),
                subscription: subscription.to_owned(),
                filters: filters(filter_args)?,
            },
            None,
        ),
        [
            "queue",
            action @ ("status" | "pause" | "resume"),
            "--namespace",
            namespace,
            name,
        ] => (delivery_state_command(action, namespace, name, None), None),
        [
            "subscription",
            action @ ("status" | "pause" | "resume"),
            "--namespace",
            namespace,
            "--topic",
            topic,
            name,
        ] => (
            delivery_state_command(action, namespace, name, Some(topic)),
            None,
        ),
        ["policy", "apply", "--file", path] => (
            Command::ApplyPolicy {
                document: read_document(path)?,
                expected_revision: None,
            },
            None,
        ),
        [
            "policy",
            "apply",
            "--file",
            path,
            "--expected-revision",
            revision,
        ] => (
            Command::ApplyPolicy {
                document: read_document(path)?,
                expected_revision: Some(
                    revision
                        .parse::<i64>()
                        .ok()
                        .filter(|value| *value >= 0)
                        .ok_or_else(|| invalid("invalid expected policy revision"))?,
                ),
            },
            None,
        ),
        ["policy", "status"] => (Command::PolicyStatus, None),
        [
            "api-key",
            "issue",
            "--namespace",
            namespace,
            "--application",
            application,
            "--ttl",
            ttl,
            "--secret-out",
            path,
        ] => (
            Command::IssueKey {
                namespace: namespace.to_owned(),
                application: application.to_owned(),
                ttl_seconds: duration_seconds(ttl)?,
            },
            Some(SecretOutput::create(path)?),
        ),
        ["api-key", "list", "--namespace", namespace] => (
            Command::ListKeys {
                namespace: namespace.to_owned(),
                after: None,
            },
            None,
        ),
        ["api-key", "list", "--namespace", namespace, "--after", id] => (
            Command::ListKeys {
                namespace: namespace.to_owned(),
                after: Some(id.to_owned()),
            },
            None,
        ),
        ["api-key", "revoke", "--namespace", namespace, "--id", id] => (
            Command::RevokeKey {
                namespace: namespace.to_owned(),
                id: id.to_owned(),
            },
            None,
        ),
        _ => return Err(invalid(USAGE)),
    };
    Ok((command, output))
}

#[cfg(unix)]
fn filters(args: &[&str]) -> io::Result<Vec<String>> {
    args.chunks(2)
        .map(|pair| match pair {
            ["--filter", pattern] => Ok((*pattern).to_owned()),
            _ => Err(invalid("expected --filter PATTERN")),
        })
        .collect()
}

#[cfg(unix)]
fn read_document(path: &str) -> io::Result<String> {
    let mut input = File::open(path)?.take(protocol::MAX_DOCUMENT_BYTES as u64 + 1);
    let mut document = String::new();
    input.read_to_string(&mut document)?;
    if document.len() > protocol::MAX_DOCUMENT_BYTES {
        return Err(invalid("the operator policy exceeds 128 KiB"));
    }
    Ok(document)
}

#[cfg(unix)]
fn retry_command(namespace: &str, op: &str, args: &[&str]) -> io::Result<Command> {
    use protocol::RetryAction;
    let (name, topic, options) = match *args {
        ["--queue", name, ref rest @ ..] => (name, None, rest),
        ["--topic", topic, "--subscription", name, ref rest @ ..] => {
            (name, Some(topic.to_owned()), rest)
        }
        _ => return Err(invalid(USAGE)),
    };
    let revision = |raw: &str| {
        raw.parse::<i64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("Expected a positive revision."))
    };
    let delay = |raw: &str| -> io::Result<i64> {
        let ms = if let Some(value) = raw.strip_suffix("ms") {
            value.parse().ok()
        } else {
            duration_seconds(raw)?.checked_mul(1000)
        };
        ms.filter(|ms| (1000..=86_400_000).contains(ms))
            .map(|n| n as i64)
            .ok_or_else(|| invalid("Choose a delay between 1 second and 24 hours."))
    };
    let action = match (op, options) {
        ("show", []) => RetryAction::Show,
        ("reset", ["--expected-revision", rev]) => RetryAction::Reset {
            expected_revision: revision(rev)?,
        },
        (
            "set",
            [
                "--initial-delay",
                initial,
                "--multiplier",
                factor,
                "--max-delay",
                maximum,
                "--max-attempts",
                attempts,
                "--expected-revision",
                rev,
            ],
        ) => RetryAction::Set(retry_update::PolicyUpdate {
            initial_delay_ms: delay(initial)?,
            multiplier: factor
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .ok_or_else(|| invalid("Invalid retry multiplier."))?,
            max_delay_ms: delay(maximum)?,
            max_attempts: attempts
                .parse()
                .map_err(|_| invalid("Invalid attempt limit."))?,
            expected_revision: revision(rev)?,
        }),
        _ => return Err(invalid(USAGE)),
    };
    Ok(Command::RetryPolicy {
        namespace: namespace.to_owned(),
        name: name.to_owned(),
        topic,
        action,
    })
}

#[cfg(unix)]
fn duration_seconds(value: &str) -> io::Result<u64> {
    let (unit, digits) = value
        .as_bytes()
        .split_last()
        .ok_or_else(|| invalid("a duration is required"))?;
    let multiplier = match unit {
        b's' => 1,
        b'm' => 60,
        b'h' => 3600,
        b'd' => 86_400,
        _ => return Err(invalid("duration must end with s, m, h or d")),
    };
    std::str::from_utf8(digits)
        .ok()
        .and_then(|digits| digits.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .and_then(|value| value.checked_mul(multiplier))
        .ok_or_else(|| invalid("invalid duration"))
}

#[cfg(unix)]
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(unix)]
struct SecretOutput {
    file: File,
    path: PathBuf,
    saved: bool,
}

#[cfg(unix)]
impl SecretOutput {
    fn create(path: &str) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        Ok(Self {
            file,
            path: path.into(),
            saved: false,
        })
    }

    fn write(&mut self, secret: &str) -> io::Result<()> {
        self.file.write_all(secret.as_bytes())?;
        self.file.sync_all()?;
        self.saved = true;
        Ok(())
    }
}

#[cfg(unix)]
impl Drop for SecretOutput {
    fn drop(&mut self) {
        if !self.saved
            && let Ok(open_file) = self.file.metadata()
            && let Ok(path) = fs::symlink_metadata(&self.path)
            && path.dev() == open_file.dev()
            && path.ino() == open_file.ino()
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn history_validates_cursor_and_preserves_large_ids() {
        let args = [
            "message",
            "history",
            "--namespace",
            "demo",
            "--id",
            "9007199254740993",
            "--before",
            "12",
        ];
        assert!(matches!(
            parse(&args).unwrap(),
            (
                Command::MessageHistory {
                    id: 9_007_199_254_740_993,
                    before: Some(12),
                    ..
                },
                None
            )
        ));
        let mut invalid = args;
        invalid[7] = "0";
        assert!(parse(&invalid).is_err());
        invalid = args;
        invalid[0] = "delivery";
        assert!(parse(&invalid).is_err());
        assert!(matches!(
            parse(&invalid[..6]).unwrap(),
            (
                Command::DeliveryHistory {
                    id: 9_007_199_254_740_993,
                    ..
                },
                None
            )
        ));
    }

    #[test]
    fn creates_secret_file_once_with_private_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workload.key");
        let target = path.to_str().unwrap();
        let mut file = SecretOutput::create(target).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(SecretOutput::create(target).is_err());
        file.write("test-value").unwrap();
        drop(file);
        assert_eq!(fs::read_to_string(path).unwrap(), "test-value");
    }

    #[test]
    fn removes_abandoned_empty_secret_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workload.key");
        drop(SecretOutput::create(path.to_str().unwrap()).unwrap());
        assert!(!path.exists());
    }
}
