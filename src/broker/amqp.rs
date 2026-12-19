use std::{
    cell::{Cell, RefCell, RefMut},
    io,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use axum::extract::ws::close_code;
use ntex_amqp::{
    AmqpServiceConfig, ConnectionRef,
    codec::protocol::SaslCode,
    server::{Handshake, HandshakeAck, HandshakeError, Server},
};
use ntex_service::{Pipeline, cfg::SharedCfg, fn_service_st};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Meter, ObservableGauge, UpDownCounter},
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::{sleep, timeout_at},
};
use tokio_util::sync::CancellationToken;

use super::{
    access::authentication::{AuthenticationError, DataAccess, DataIdentity},
    access::{Access, AccessConfig, AmqpConfig, Snapshot},
    security::{Principal, authorization::ApplicationIdentity, rate_limit::TokenBucket},
    store::actor::MessageStoreHandle,
};

mod links;
mod messages;
mod transport;
mod websocket;

use transport::{Incoming, Limits, Native, Reservation};

const CONNECTIONS: usize = 32;
const HANDSHAKES: usize = 8;
const LINKS: usize = 8;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FRAME_SIZE: u32 = 64 * 1024;
const MAX_MESSAGE_SIZE: u64 = 272 * 1024;
const MAX_CREDENTIAL_BYTES: usize = 16 * 1024;

pub(super) struct Listener {
    native: Option<Native>,
    upgrades: mpsc::Receiver<(Incoming, Reservation)>,
    limits: Limits,
    authentication: DataAccess,
}

impl Listener {
    pub(super) fn bind(
        config: &AccessConfig,
        authentication: DataAccess,
    ) -> Result<(Self, axum::Router), Box<dyn std::error::Error + Send + Sync>> {
        let native = config.amqp.as_ref().map(Native::bind).transpose()?;
        let limits = Limits::new(AmqpMetrics::new(&super::metrics::meter()));
        let (sender, upgrades) = mpsc::channel(HANDSHAKES);
        let routes = match &config.amqp_websockets {
            Some(ws) => websocket::routes(&ws.trusted_proxies, limits.clone(), sender),
            None => axum::Router::new(),
        };
        Ok((
            Self {
                native,
                upgrades,
                limits,
                authentication,
            },
            routes,
        ))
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
        mut self,
        access: Access,
        store: MessageStoreHandle,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        let native = self.native.map(Native::start).transpose()?;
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
        let result = loop {
            let (incoming, slots) = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break Ok(()),
                result = connections.join_next(), if !connections.is_empty() => {
                    if let Some(Err(error)) = result {
                        break Err(io::Error::other(error));
                    }
                    continue;
                }
                Some(request) = self.upgrades.recv() => request,
                result = Incoming::accept(native.as_ref()) => match result {
                    Ok(incoming) => {
                        let Some(slots) = self.limits.reserve() else { continue };
                        (incoming, slots)
                    }
                    Err(error) => {
                        super::diagnostics::warn("amqp", "accept");
                        break Err(error);
                    }
                },
            };
            let config = config.clone();
            let access = access.clone();
            let authentication = self.authentication.clone();
            let store = store.clone();
            let shutdown = shutdown.clone();
            let budget = budget.clone();
            let metrics = self.limits.metrics.clone();
            connections.spawn_local(async move {
                let Reservation { connection: _slot, handshake: handshake_slot, deadline } = slots;
                let (io, mut bridge) = tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = timeout_at(deadline, incoming.open(config)) => match result {
                        Ok(Ok(pair)) => pair,
                        Ok(Err(reason)) => {
                            metrics.handshake("failed", reason);
                            return;
                        }
                        Err(_) => {
                            metrics.handshake("failed", "timeout");
                            return;
                        }
                    },
                };
                let (admitted, ready) = oneshot::channel();
                let tasks = Rc::new(RefCell::new(JoinSet::new()));
                let connection = Rc::new(RefCell::new(None));
                let outcome_recorded = Rc::new(Cell::new(false));
                let handshake = HandshakeContext {
                    outcome_recorded: outcome_recorded.clone(),
                    access: access.clone(),
                    authentication,
                    store,
                    budget,
                    admitted: RefCell::new(Some((admitted, handshake_slot))),
                    tasks: tasks.clone(),
                    connection: connection.clone(),
                    metrics: metrics.clone(),
                };
                let service = Server::builder(fn_service_st(authenticate))
                    .control(fn_service_st(links::control))
                    .build(fn_service_st(links::publish));
                let service = Pipeline::new(handshake, service);
                let io_ref = io.get_ref().clone();
                let mut policy = access.subscribe();
                let lifetime = async {
                    match timeout_at(deadline, ready).await {
                        Ok(Ok((snapshot, expires_at))) => {
                            let expires_in = expires_at
                                .duration_since(SystemTime::now())
                                .unwrap_or_default();
                            let reason = tokio::select! {
                                _ = sleep(expires_in) => "credential_expired",
                                _ = policy.wait_for(|current| !Arc::ptr_eq(current, &snapshot)) => "policy_changed",
                            };
                            tracing::debug!(reason, "AMQP session closed");
                        }
                        Ok(Err(_)) => {}
                        Err(_) => metrics.finish_handshake(&outcome_recorded, "failed", "timeout"),
                    }
                };
                let code = {
                    let websocket = bridge.is_some();
                    let pump = websocket::pump(bridge.as_mut());
                    tokio::pin!(pump);
                    let end = tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => Some(close_code::AWAY),
                        _ = lifetime => Some(close_code::AWAY),
                        code = &mut pump => {
                            metrics.finish_handshake(&outcome_recorded, "failed", "websocket");
                            Some(code)
                        }
                        // Errors from the protocol library can contain frame contents.
                        _ = service.call(((), io)) => {
                            metrics.finish_handshake(&outcome_recorded, "failed", "protocol");
                            None
                        }
                    };
                    if let Some(connection) = connection.borrow_mut().take() {
                        connection.force_close();
                        metrics.connection_delta(-1);
                    } else {
                        io_ref.terminate();
                    }
                    // Release an unfinished handshake's permit before waiting
                    // for a WebSocket peer to acknowledge the close.
                    drop(service);
                    match end {
                        Some(code) => code,
                        // Forward the final SASL outcome or AMQP Close if ntex finished first.
                        None if websocket => tokio::time::timeout(Duration::from_millis(250), pump)
                            .await
                            .unwrap_or(close_code::NORMAL),
                        None => close_code::NORMAL,
                    }
                };
                if let Some(bridge) = bridge {
                    bridge.close(code).await;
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

#[derive(Clone)]
struct AmqpMetrics {
    active: UpDownCounter<i64>,
    _current: ObservableGauge<u64>,
    connections: Arc<AtomicU64>,
    publishes: Counter<u64>,
    handshakes: Counter<u64>,
    refused: Counter<u64>,
}

impl AmqpMetrics {
    fn new(meter: &Meter) -> Self {
        let active = meter
            .i64_up_down_counter("spool.broker.amqp.connections.active")
            .build();
        active.add(0, &[]);
        let connections = Arc::new(AtomicU64::new(0));
        let observed = connections.clone();
        let current = meter
            .u64_observable_gauge("spool.broker.amqp.connections.current")
            .with_callback(move |observer| observer.observe(observed.load(Ordering::Relaxed), &[]))
            .build();
        Self {
            active,
            _current: current,
            connections,
            publishes: meter
                .u64_counter("spool.broker.amqp.publish.outcomes")
                .build(),
            handshakes: meter.u64_counter("spool.broker.amqp.handshakes").build(),
            refused: meter
                .u64_counter("spool.broker.amqp.connections.refused")
                .build(),
        }
    }

    fn connection_delta(&self, delta: i64) {
        if delta > 0 {
            self.connections.fetch_add(1, Ordering::Relaxed);
        } else {
            self.connections.fetch_sub(1, Ordering::Relaxed);
        }
        self.active.add(delta, &[]);
    }

    fn published(&self, outcome: &'static str) {
        self.publishes.add(1, &[KeyValue::new("outcome", outcome)]);
    }

    fn finish_handshake(&self, recorded: &Cell<bool>, outcome: &'static str, reason: &'static str) {
        if !recorded.replace(true) {
            self.handshake(outcome, reason);
        }
    }

    fn handshake(&self, outcome: &'static str, reason: &'static str) {
        self.handshakes.add(
            1,
            &[
                KeyValue::new("outcome", outcome),
                KeyValue::new("reason", reason),
            ],
        );
        if outcome == "failed"
            && !matches!(
                reason,
                "rate_limit" | "policy_changed" | "admission_changed"
            )
        {
            super::diagnostics::warn("amqp", reason);
        }
    }

    fn refused(&self, reason: &'static str) {
        self.refused.add(1, &[KeyValue::new("reason", reason)]);
        super::diagnostics::warn("amqp", reason);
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
    outcome_recorded: Rc<Cell<bool>>,
    access: Access,
    authentication: DataAccess,
    store: MessageStoreHandle,
    budget: Budget,
    admitted: RefCell<Option<HandshakeSlot>>,
    tasks: LinkTasks,
    connection: Rc<RefCell<Option<ConnectionRef>>>,
    metrics: AmqpMetrics,
}

async fn authenticate(
    ctx: &HandshakeContext,
    handshake: Handshake,
) -> Result<HandshakeAck<Connection>, HandshakeError> {
    let Handshake::Sasl(handshake) = handshake else {
        ctx.metrics
            .finish_handshake(&ctx.outcome_recorded, "rejected", "sasl_required");
        return Err(HandshakeError::Sasl(SaslCode::Auth));
    };
    let init = handshake.mechanism("PLAIN").init().await.inspect_err(|_| {
        ctx.metrics
            .finish_handshake(&ctx.outcome_recorded, "failed", "sasl_protocol");
    })?;
    let snapshot = ctx.access.snapshot();
    let password = init
        .initial_response()
        .and_then(plain_password)
        .filter(|_| init.mechanism() == "PLAIN");
    let (identity, application) = match authorize(ctx, &snapshot, password).await {
        Ok(admission) => admission,
        Err((code, reason)) => {
            let outcome = if code == SaslCode::Auth {
                "rejected"
            } else {
                "failed"
            };
            ctx.metrics
                .finish_handshake(&ctx.outcome_recorded, outcome, reason);
            init.outcome(code).await?;
            return Err(HandshakeError::Sasl(code));
        }
    };
    let open = async { init.outcome(SaslCode::Ok).await?.open().await }
        .await
        .inspect_err(|_| {
            ctx.metrics
                .finish_handshake(&ctx.outcome_recorded, "failed", "amqp_open");
        })?;
    let Some((admitted, _slot)) = ctx.admitted.borrow_mut().take() else {
        ctx.metrics
            .finish_handshake(&ctx.outcome_recorded, "failed", "internal");
        return Err(HandshakeError::Sasl(SaslCode::Sys));
    };
    if identity.expires_at <= SystemTime::now() || !Arc::ptr_eq(&snapshot, &ctx.access.snapshot()) {
        ctx.metrics
            .finish_handshake(&ctx.outcome_recorded, "failed", "admission_changed");
        return Err(HandshakeError::Sasl(SaslCode::Auth));
    }
    let guard = ctx.authentication.guard(snapshot.clone(), &identity);
    *ctx.connection.borrow_mut() = Some(open.sink().get_ref());
    ctx.metrics.connection_delta(1);
    ctx.metrics
        .finish_handshake(&ctx.outcome_recorded, "accepted", "none");
    let _ = admitted.send((snapshot.clone(), identity.expires_at));
    Ok(open.ack(Connection {
        access: LinkAccess {
            metrics: ctx.metrics.clone(),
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

async fn authorize(
    ctx: &HandshakeContext,
    snapshot: &Arc<Snapshot>,
    password: Option<&str>,
) -> Result<(DataIdentity, ApplicationIdentity), (SaslCode, &'static str)> {
    let invalid = (SaslCode::Auth, "credential");
    let password = password.ok_or(invalid)?;
    if snapshot.revision == 0 {
        return Err((SaslCode::SysTemp, "policy_unavailable"));
    }
    let limited = (SaslCode::SysTemp, "rate_limit");
    if !take_token(&ctx.budget) || snapshot.limits.global().is_err() {
        return Err(limited);
    }
    let identity = ctx
        .authentication
        .authenticate(&ctx.store, snapshot, password)
        .await
        .map_err(|error| match error {
            AuthenticationError::Unauthorized
            | AuthenticationError::InvalidAccessToken
            | AuthenticationError::Forbidden => invalid,
            AuthenticationError::IdentityProviderUnavailable => {
                (SaslCode::SysTemp, "identity_provider")
            }
            AuthenticationError::Storage(_) => (SaslCode::SysTemp, "storage"),
        })?;
    if identity.expires_at <= SystemTime::now() {
        return Err(invalid);
    }
    if !Arc::ptr_eq(snapshot, &ctx.access.snapshot()) {
        return Err((SaslCode::SysTemp, "policy_changed"));
    }
    let application = identity.principal.application_identity().ok_or(invalid)?;
    snapshot
        .limits
        .application(&application)
        .map_err(|_| limited)?;
    Ok((identity, application))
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

#[cfg(test)]
#[test]
fn amqp_gauge_reports_connections_without_new_activity() {
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporterBuilder, SdkMeterProvider, Temporality,
        data::{AggregatedMetrics, MetricData},
    };

    let exporter = InMemoryMetricExporterBuilder::new()
        .with_temporality(Temporality::Delta)
        .build();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = AmqpMetrics::new(&provider.meter("spool.broker"));
    let sample = || {
        exporter.reset();
        provider.force_flush().unwrap();
        let exported = exporter.get_finished_metrics().unwrap();
        let metric = exported
            .iter()
            .flat_map(|r| r.scope_metrics())
            .flat_map(|s| s.metrics())
            .find(|m| m.name() == "spool.broker.amqp.connections.current")
            .unwrap();
        let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() else {
            panic!("expected AMQP connection gauge");
        };
        gauge.data_points().next().unwrap().value()
    };
    assert_eq!(sample(), 0);
    metrics.connection_delta(1);
    assert_eq!(sample(), 1);
    assert_eq!(sample(), 1);
    metrics.connection_delta(-1);
    assert_eq!(sample(), 0);
    provider.shutdown().unwrap();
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
    metrics: AmqpMetrics,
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
