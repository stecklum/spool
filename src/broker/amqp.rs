use std::{
    cell::{RefCell, RefMut},
    io,
    net::TcpListener,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use ntex_amqp::{
    AmqpServiceConfig, ConnectionRef,
    codec::protocol::SaslCode,
    server::{Handshake, HandshakeAck, HandshakeError, Server},
};
use ntex_io::IoBoxed;
use ntex_service::{Pipeline, cfg::SharedCfg, fn_service_st};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use tokio::{
    sync::{Semaphore, oneshot},
    task::JoinSet,
    time::{sleep, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{
    access::{Access, AmqpConfig, Snapshot},
    api::target::DataAccess,
    security::{Principal, authorization::ApplicationIdentity, rate_limit::TokenBucket},
    store::actor::MessageStoreHandle,
};

mod links;
pub(super) mod messages;

const CONNECTIONS: usize = 32;
const HANDSHAKES: usize = 8;
const LINKS: usize = 8;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FRAME_SIZE: u32 = 64 * 1024;
const MAX_MESSAGE_SIZE: u64 = 272 * 1024;
const MAX_CREDENTIAL_BYTES: usize = 16 * 1024;

pub(super) struct Listener {
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    authentication: DataAccess,
}

impl Listener {
    pub(super) fn bind(
        config: &AmqpConfig,
        authentication: DataAccess,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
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
            authentication,
        })
    }

    pub(super) async fn serve(
        self,
        access: Access,
        store: MessageStoreHandle,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        // Keep ntex's thread-local I/O and AMQP state on a dedicated runtime.
        tokio::task::spawn_blocking(move || {
            ntex_rt::System::new("spool-amqp", ntex_net::DefaultRuntime)
                .block_on(self.run(access, store, shutdown))
        })
        .await?
    }

    async fn run(
        self,
        access: Access,
        store: MessageStoreHandle,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        let listener = tokio::net::TcpListener::from_std(self.listener)?;
        let tls = Rc::new(Pipeline::new(
            (),
            ntex_tls::rustls::TlsAcceptor::new(self.tls),
        ));
        let config = SharedCfg::new("spool-amqp")
            .add(
                AmqpServiceConfig::default()
                    .set_channel_max(3)
                    .set_handle_max(7)
                    .set_max_frame_size(MAX_FRAME_SIZE)
                    .set_idle_timeout(30)
                    .set_container_id("spool")
                    .set_handshake_timeout(10u16.into()),
            )
            .build();
        let budget = Rc::new(RefCell::new(TokenBucket::new(25, 25, Instant::now())));
        let mut connections = JoinSet::new();
        let handshake_slots = Arc::new(Semaphore::new(HANDSHAKES));
        tracing::info!(address = %listener.local_addr()?, "Experimental AMQP listener started");
        let result = loop {
            let accepted = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break Ok(()),
                result = connections.join_next(), if !connections.is_empty() => {
                    if let Some(Err(error)) = result {
                        break Err(io::Error::other(error));
                    }
                    continue;
                }
                result = listener.accept() => result,
            };
            let (socket, _) = match accepted {
                Ok(pair) => pair,
                Err(error) => break Err(error),
            };
            if connections.len() >= CONNECTIONS {
                continue;
            }
            let Ok(handshake_slot) = handshake_slots.clone().try_acquire_owned() else {
                continue;
            };
            let tls = tls.clone();
            let config = config.clone();
            let access = access.clone();
            let authentication = self.authentication.clone();
            let store = store.clone();
            let shutdown = shutdown.clone();
            let budget = budget.clone();
            connections.spawn_local(async move {
                let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
                let Ok(io) = socket
                    .into_std()
                    .and_then(|socket| ntex_net::from_tcp_stream(socket, config))
                else {
                    return;
                };
                let io = tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = timeout_at(deadline, tls.call(io)) => match result {
                        Ok(Ok(io)) => IoBoxed::from(io),
                        _ => return,
                    },
                };
                let (admitted, ready) = oneshot::channel();
                let tasks = Rc::new(RefCell::new(JoinSet::new()));
                let connection = Rc::new(RefCell::new(None));
                let handshake = HandshakeContext {
                    access: access.clone(),
                    authentication,
                    store,
                    budget,
                    admitted: RefCell::new(Some((admitted, handshake_slot))),
                    tasks: tasks.clone(),
                    connection: connection.clone(),
                };
                let service = Server::builder(fn_service_st(authenticate))
                    .control(fn_service_st(links::control))
                    .build(fn_service_st(links::publish));
                let service = Pipeline::new(handshake, service);
                let io_ref = io.get_ref().clone();
                let mut policy = access.subscribe();
                let lifetime = async {
                    if let Ok(Ok((snapshot, expires_at))) = timeout_at(deadline, ready).await {
                        let expires_in = expires_at
                            .duration_since(SystemTime::now())
                            .unwrap_or_default();
                        tokio::select! {
                            _ = sleep(expires_in) => {}
                            _ = policy.wait_for(|current| !Arc::ptr_eq(current, &snapshot)) => {}
                        }
                    }
                };
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {}
                    _ = lifetime => {}
                    // Errors from the protocol library can contain frame contents.
                    _ = service.call(((), io)) => {}
                }
                if let Some(connection) = connection.borrow_mut().take() {
                    connection.force_close();
                } else {
                    io_ref.terminate();
                }
                let mut link_tasks = std::mem::take(&mut *tasks.borrow_mut());
                while link_tasks.join_next().await.is_some() {}
            });
        };
        // If accepting fails, first let the supervisor cancel the other components.
        if result.is_err() {
            shutdown.cancel();
        }
        while let Some(join) = connections.join_next().await {
            join.map_err(io::Error::other)?;
        }
        result
    }
}

type Admission = (Arc<Snapshot>, SystemTime);
type HandshakeSlot = (
    oneshot::Sender<Admission>,
    tokio::sync::OwnedSemaphorePermit,
);
type LinkTasks = Rc<RefCell<JoinSet<()>>>;
type Budget = Rc<RefCell<TokenBucket>>;

struct HandshakeContext {
    access: Access,
    authentication: DataAccess,
    store: MessageStoreHandle,
    budget: Budget,
    admitted: RefCell<Option<HandshakeSlot>>,
    tasks: LinkTasks,
    connection: Rc<RefCell<Option<ConnectionRef>>>,
}

async fn authenticate(
    ctx: &HandshakeContext,
    handshake: Handshake,
) -> Result<HandshakeAck<Connection>, HandshakeError> {
    let Handshake::Sasl(handshake) = handshake else {
        return Err(HandshakeError::Sasl(SaslCode::Auth));
    };
    let init = handshake.mechanism("PLAIN").init().await?;
    let snapshot = ctx.access.snapshot();
    let identity = match init.initial_response().and_then(plain_password) {
        Some(password)
            if init.mechanism() == "PLAIN"
                && snapshot.revision != 0
                && take_token(&ctx.budget)
                && snapshot.limits.global().is_ok() =>
        {
            ctx.authentication
                .authenticate(&ctx.store, &snapshot, password)
                .await
                .ok()
        }
        _ => None,
    };
    let Some((identity, application)) = identity.and_then(|identity| {
        let app = identity.principal.application_identity()?;
        snapshot.limits.application(&app).ok()?;
        Some((identity, app))
    }) else {
        init.outcome(SaslCode::Auth).await?;
        return Err(HandshakeError::Sasl(SaslCode::Auth));
    };
    let open = init.outcome(SaslCode::Ok).await?.open().await?;
    let Some((admitted, _slot)) = ctx.admitted.borrow_mut().take() else {
        return Err(HandshakeError::Sasl(SaslCode::Sys));
    };
    if identity.expires_at <= SystemTime::now() || !Arc::ptr_eq(&snapshot, &ctx.access.snapshot()) {
        return Err(HandshakeError::Sasl(SaslCode::Auth));
    }
    let guard = ctx.authentication.guard(snapshot.clone(), &identity);
    *ctx.connection.borrow_mut() = Some(open.sink().get_ref());
    let _ = admitted.send((snapshot.clone(), identity.expires_at));
    Ok(open.ack(Connection {
        access: LinkAccess {
            store: ctx.store.with_access_guard(Some(guard)),
            snapshot,
            principal: identity.principal,
            application,
            budget: ctx.budget.clone(),
            instance: ctx
                .access
                .amqp_instance()
                .expect("AMQP listener has an instance ID"),
        },
        slots: Arc::new(Semaphore::new(LINKS)),
        tasks: ctx.tasks.clone(),
    }))
}

fn plain_password(response: &[u8]) -> Option<&str> {
    let mut fields = response.split(|byte| *byte == 0);
    if !matches!(fields.next()?, b"" | b"spool") || fields.next()? != b"spool" {
        return None;
    }
    let password = fields.next()?;
    if password.is_empty() || password.len() > MAX_CREDENTIAL_BYTES || fields.next().is_some() {
        return None;
    }
    std::str::from_utf8(password).ok()
}

#[cfg(test)]
#[test]
fn sasl_plain_scopes_authentication_to_the_spool_identity() {
    for (response, expected) in [
        (&b"\0spool\0credential"[..], Some("credential")),
        (&b"spool\0spool\0credential"[..], Some("credential")),
        (&b"other\0spool\0credential"[..], None),
        (&b"\0other\0credential"[..], None),
        (&b"\0spool\0"[..], None),
        (&b"\0spool\0a\0b"[..], None),
        (&b"\0spool\0\xff"[..], None),
    ] {
        assert_eq!(plain_password(response), expected);
    }
}

fn take_token(budget: &Budget) -> bool {
    budget.borrow_mut().try_take(Instant::now())
}

struct Connection {
    access: LinkAccess,
    slots: Arc<Semaphore>,
    tasks: LinkTasks,
}

impl Connection {
    fn tasks(&self) -> RefMut<'_, JoinSet<()>> {
        let mut tasks = self.tasks.borrow_mut();
        while tasks.try_join_next().is_some() {}
        tasks
    }
}

#[derive(Clone)]
struct LinkAccess {
    instance: uuid::Uuid,
    store: MessageStoreHandle,
    snapshot: Arc<Snapshot>,
    principal: Principal,
    application: ApplicationIdentity,
    budget: Budget,
}

impl LinkAccess {
    fn charge(&self) -> bool {
        self.reserve_requests(1)
    }

    fn reserve_requests(&self, count: u32) -> bool {
        if !self
            .budget
            .borrow_mut()
            .try_take_count(Instant::now(), count)
        {
            return false;
        }
        if !self
            .snapshot
            .limits
            .reserve_requests(&self.application, count)
        {
            self.budget.borrow_mut().refund(count);
            return false;
        }
        true
    }

    fn refund_request(&self) {
        self.budget.borrow_mut().refund(1);
        self.snapshot.limits.refund_requests(&self.application, 1);
    }
}
