use std::process::ExitCode;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let result = if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new("--container-defaults"))
    {
        spool::run_container_process().await
    } else {
        spool::run_process().await
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("SPOOL startup or runtime failed: {error}");
            ExitCode::FAILURE
        }
    }
}
