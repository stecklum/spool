use std::{io, net::TcpListener, sync::Arc};

use axum::extract::ws::WebSocket;
use ntex_io::IoBoxed;
use ntex_service::{Pipeline, cfg::SharedCfg};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    time::Instant,
};

use super::{
    AmqpConfig, AmqpMetrics, CONNECTIONS, HANDSHAKE_TIMEOUT, HANDSHAKES, websocket::Bridge,
};

// Reserve before the HTTP 101 or TLS handshake. Both endpoints draw from the
// same limits, including time spent waiting for the HTTP upgrade to complete.
#[derive(Clone)]
pub(super) struct Limits {
    connections: Arc<Semaphore>,
    handshakes: Arc<Semaphore>,
    pub metrics: AmqpMetrics,
}

pub(super) struct Reservation {
    pub connection: OwnedSemaphorePermit,
    pub handshake: OwnedSemaphorePermit,
    pub deadline: Instant,
}

impl Limits {
    pub fn new(metrics: AmqpMetrics) -> Self {
        Self {
            connections: Arc::new(Semaphore::new(CONNECTIONS)),
            handshakes: Arc::new(Semaphore::new(HANDSHAKES)),
            metrics,
        }
    }

    pub fn reserve(&self) -> Option<Reservation> {
        let take = |slots: &Arc<Semaphore>, reason| {
            slots
                .clone()
                .try_acquire_owned()
                .inspect_err(|_| self.metrics.refused(reason))
                .ok()
        };
        Some(Reservation {
            connection: take(&self.connections, "connections")?,
            handshake: take(&self.handshakes, "handshakes")?,
            deadline: Instant::now() + HANDSHAKE_TIMEOUT,
        })
    }
}

pub(super) struct Native {
    listener: TcpListener,
    tls: Arc<ServerConfig>,
}

impl Native {
    pub fn bind(config: &AmqpConfig) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let certs =
            CertificateDer::pem_file_iter(&config.tls_cert_file)?.collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(&config.tls_key_file)?;
        let tls = ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
        let listener = TcpListener::bind(config.bind_addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            tls: Arc::new(tls),
        })
    }

    pub fn start(self) -> io::Result<NativeListener> {
        let listener = tokio::net::TcpListener::from_std(self.listener)?;
        tracing::info!(address = %listener.local_addr()?, "AMQP listener started");
        Ok(NativeListener {
            listener,
            tls: self.tls,
        })
    }
}

pub(super) struct NativeListener {
    listener: tokio::net::TcpListener,
    tls: Arc<ServerConfig>,
}

pub(super) enum Incoming {
    Native(tokio::net::TcpStream, Arc<ServerConfig>),
    WebSocket(oneshot::Receiver<WebSocket>),
}

impl Incoming {
    pub async fn accept(native: Option<&NativeListener>) -> io::Result<Self> {
        let Some(native) = native else {
            return std::future::pending().await;
        };
        let (socket, _) = native.listener.accept().await?;
        Ok(Self::Native(socket, native.tls.clone()))
    }

    pub async fn open(self, config: SharedCfg) -> Result<(IoBoxed, Option<Bridge>), &'static str> {
        match self {
            Self::Native(socket, tls) => {
                let io = socket
                    .into_std()
                    .and_then(|socket| ntex_net::from_tcp_stream(socket, config))
                    .map_err(|_| "socket")?;
                let tls = Pipeline::new((), ntex_tls::rustls::TlsAcceptor::new(tls));
                let io = tls.call(io).await.map_err(|_| "tls")?;
                Ok((IoBoxed::from(io), None))
            }
            Self::WebSocket(upgrade) => {
                let socket = upgrade.await.map_err(|_| "upgrade")?;
                let (io, bridge) = Bridge::new(socket, config).map_err(|_| "socket")?;
                Ok((io, Some(bridge)))
            }
        }
    }
}
