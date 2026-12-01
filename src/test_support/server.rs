use axum::Router;
use reqwest::Url;
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

pub(crate) struct TestServer {
    pub(crate) endpoint: reqwest::Url,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: JoinHandle<()>,
}

impl TestServer {
    pub(crate) async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind test server");

        Self::from_listener(listener, router)
    }

    pub(crate) fn from_listener(listener: TcpListener, router: Router) -> Self {
        let address = listener.local_addr().expect("failed to read local address");

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("test HTTP server failed");
        });

        let endpoint =
            Url::parse(&format!("http://{address}/deliver")).expect("invalid test endpoint");

        Self {
            endpoint,
            shutdown_tx: Some(shutdown_tx),
            handle,
        }
    }

    pub(crate) async fn shutdown(mut self) {
        if let Some(sender) = self.shutdown_tx.take() {
            let _ = sender.send(());
        }

        self.handle.await.expect("test server panicked");
    }
}
