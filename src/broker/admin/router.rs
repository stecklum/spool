use super::{AdminError, Console};
use axum::Router;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderValue, header};
use axum::response::IntoResponse;
use axum::response::{Redirect, Response};
use axum::routing::get;
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::Semaphore;

impl Console {
    pub(in crate::broker) fn router(self) -> Router {
        let private_host = (self.recovery || self.shared.local.is_some())
            .then(|| {
                let origin = self.origin();
                origin.host_str().map(|host| match origin.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_owned(),
                })
            })
            .flatten();
        let api = super::login::routes(&self)
            .merge(super::resources::routes())
            .merge(super::deliveries::routes())
            .merge(super::retry::routes())
            .merge(super::messages::routes())
            .merge(super::redrive::routes())
            .merge(super::keys::routes())
            .merge(super::retention::routes())
            .merge(super::settings::routes())
            .merge(super::roles::routes())
            .merge(super::audit::routes())
            .merge(super::signals::routes());
        let requests = self.shared.requests.clone();
        Router::new()
            .route("/admin", get(|| async { Redirect::temporary("/admin/") }))
            .route("/admin/", get(index))
            .route("/admin/assets/{name}", get(asset))
            .nest("/admin/api/v1", api)
            .layer(DefaultBodyLimit::max(512 * 1024))
            .layer(axum::middleware::from_fn(move |request, next| {
                let private_host = private_host.clone();
                let requests = requests.clone();
                async move {
                    response_headers(request, next, private_host.as_deref(), &requests).await
                }
            }))
            .with_state(self)
    }
}

async fn response_headers(
    request: axum::extract::Request,
    next: axum::middleware::Next,
    private_host: Option<&str>,
    requests: &Semaphore,
) -> Response {
    let path = request.uri().path();
    let asset = path.starts_with("/admin/assets/") && !path.ends_with(".txt");
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    let mut response = if private_host.is_some() && host != private_host {
        AdminError::Forbidden.into_response()
    } else if let Ok(_permit) = requests.try_acquire() {
        tokio::time::timeout(Duration::from_secs(12), next.run(request))
            .await
            .unwrap_or_else(|_| AdminError::Unavailable.into_response())
    } else {
        AdminError::Busy.into_response()
    };
    let cacheable = asset && response.status().is_success();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(if cacheable {
            "public, max-age=31536000, immutable"
        } else {
            "no-store"
        }),
    );
    headers.insert(header::CONTENT_SECURITY_POLICY,HeaderValue::from_static(
        "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; font-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn index(State(state): State<Console>) -> Result<Response, AdminError> {
    serve_asset(
        state.shared.settings.assets.clone(),
        "index.html".into(),
        "text/html; charset=utf-8",
    )
    .await
}

async fn asset(
    State(state): State<Console>,
    Path(name): Path<String>,
) -> Result<Response, AdminError> {
    if name.len() > 160
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        || name.starts_with('.')
    {
        return Err(AdminError::Missing);
    }
    let kind = match name.rsplit_once('.').map(|(_, ext)| ext) {
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("woff2") => "font/woff2",
        Some("png") => "image/png",
        Some("txt") => "text/plain; charset=utf-8",
        _ => return Err(AdminError::Missing),
    };
    serve_asset(state.shared.settings.assets.join("assets"), name, kind).await
}

async fn serve_asset(
    directory: PathBuf,
    name: String,
    kind: &'static str,
) -> Result<Response, AdminError> {
    let bytes = tokio::task::spawn_blocking(move || read_asset(&directory, &name))
        .await
        .map_err(|_| AdminError::Unavailable)??;
    Ok(([(header::CONTENT_TYPE, kind)], bytes).into_response())
}

fn read_asset(directory: &std::path::Path, name: &str) -> Result<Vec<u8>, AdminError> {
    const LIMIT: u64 = 4 * 1024 * 1024;
    // The request selects a bundle entry. Only the installed bundle supplies paths.
    for entry in std::fs::read_dir(directory).map_err(|_| AdminError::Unavailable)? {
        let entry = entry.map_err(|_| AdminError::Unavailable)?;
        if entry.file_name() != std::ffi::OsStr::new(name) {
            continue;
        }
        if !entry
            .file_type()
            .map_err(|_| AdminError::Unavailable)?
            .is_file()
        {
            return Err(AdminError::Missing);
        }
        let file = std::fs::File::open(entry.path()).map_err(|_| AdminError::Unavailable)?;
        let mut bytes = Vec::new();
        file.take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| AdminError::Unavailable)?;
        if bytes.len() as u64 > LIMIT {
            return Err(AdminError::Unavailable);
        }
        return Ok(bytes);
    }
    Err(AdminError::Missing)
}

#[test]
fn console_serves_only_regular_bundle_entries() {
    let bundle = tempfile::tempdir().unwrap();
    let dir = bundle.path();
    std::fs::write(dir.join("app.js"), b"console").unwrap();
    std::fs::create_dir(dir.join("subdir.js")).unwrap();
    assert_eq!(read_asset(dir, "app.js").unwrap(), b"console");
    for name in ["missing.js", "subdir.js", "./app.js"] {
        assert!(matches!(read_asset(dir, name), Err(AdminError::Missing)));
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("app.js", dir.join("link.js")).unwrap();
        assert!(matches!(
            read_asset(dir, "link.js"),
            Err(AdminError::Missing)
        ));
    }
}
