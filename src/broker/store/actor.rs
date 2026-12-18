use std::{
    future::{Future, pending, ready},
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, SystemTime},
};

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until, timeout_at};
use uuid::Uuid;

use crate::broker::access::Snapshot;
use crate::broker::delivery::{
    CompleteResult, DeadLetter, DeliveryTarget, Lease, LeaseSettlement, LeasedDelivery,
};
use crate::broker::message::{EntityName, NewMessage, PublishTarget};
#[cfg(test)]
use crate::broker::message::{MessageId, StoredMessage};
use crate::broker::publish::PublishOutcome;
use crate::broker::resource::{EntityKey, Page, SubscriptionDefinition};
use crate::broker::security::authorization::{ApplicationIdentity, ConsumerAccess};
use crate::broker::security::{ApiKeyId, ApiKeyIdentity, ApiKeyInfo, IssuedApiKey, SecretDigest};

use super::history::Transport;
use super::{
    ReceiveBatchResult, SqliteMessageStore, StoreError, administration::Audit,
    consume::validate_receive_limit, delivery_pause::DeliveryState, system_time_to_unix_ms,
};

#[cfg(test)]
mod group_commit;
#[cfg(test)]
pub(super) use group_commit::run_crash_group;
#[cfg(test)]
mod tests;
mod waiters;
use waiters::Waiters;

const STORE_CHANNEL_CAPACITY: usize = 32;
const MAX_RECEIVE_WAIT: Duration = Duration::from_secs(30);

struct PublishCommand {
    namespace: EntityName,
    message: Box<NewMessage>,
    response: oneshot::Sender<Result<PublishOutcome, StoreError>>,
}

pub(super) enum Availability {
    Unchanged,
    Notify,
    Target(EntityName, DeliveryTarget),
}

impl Availability {
    pub(super) fn changed(changed: bool) -> Self {
        if changed {
            Self::Notify
        } else {
            Self::Unchanged
        }
    }
}

type StoreOperation =
    Box<dyn FnOnce(&mut SqliteMessageStore, &Waiters, Option<&AccessGuard>) + Send>;

#[derive(Clone)]
pub(in crate::broker) struct AccessGuard {
    revisions: watch::Receiver<Arc<Snapshot>>,
    admitted: Arc<Snapshot>,
    api_key_id: Option<ApiKeyId>,
    expires_at: Option<SystemTime>,
}

impl AccessGuard {
    pub(in crate::broker) fn new(
        revisions: watch::Receiver<Arc<Snapshot>>,
        admitted: Arc<Snapshot>,
        api_key_id: Option<ApiKeyId>,
        expires_at: Option<SystemTime>,
    ) -> Self {
        Self {
            revisions,
            admitted,
            api_key_id,
            expires_at,
        }
    }

    fn check(&self, current: &Arc<Snapshot>) -> Result<(), StoreError> {
        if self
            .expires_at
            .is_some_and(|expiry| SystemTime::now() >= expiry)
        {
            return Err(StoreError::CredentialInvalid);
        }
        if !Arc::ptr_eq(current, &self.admitted) {
            return Err(StoreError::AccessChanged);
        }
        Ok(())
    }

    fn check_store(&self, store: &SqliteMessageStore) -> Result<(), StoreError> {
        // Policy publication and key revocation also run on this worker.
        self.check(&self.revisions.borrow())?;
        if let Some(id) = self.api_key_id
            && !store.api_key_is_active(id)?
        {
            return Err(StoreError::CredentialInvalid);
        }
        Ok(())
    }

    fn deadline(&self, receive_deadline: Instant) -> Instant {
        let Some(expiry) = self.expires_at else {
            return receive_deadline;
        };
        let now = Instant::now();
        let remaining = expiry.duration_since(SystemTime::now()).unwrap_or_default();
        now + remaining.min(receive_deadline.saturating_duration_since(now))
    }
}

#[derive(Clone)]
struct ReceiveBatchRequest {
    transport: Transport,
    access: ConsumerAccess,
    namespace: EntityName,
    target: DeliveryTarget,
    limit: usize,
    guard: Option<AccessGuard>,
}

impl ReceiveBatchRequest {
    fn check(&self) -> Result<(), StoreError> {
        if let Some(guard) = &self.guard {
            guard.check(&guard.revisions.borrow())?;
        }
        Ok(())
    }

    fn deadline(&self, deadline: Instant) -> Instant {
        self.guard
            .as_ref()
            .map_or(deadline, |guard| guard.deadline(deadline))
    }

    async fn policy_changed(&self) {
        let Some(guard) = &self.guard else {
            return pending().await;
        };
        let mut revisions = guard.revisions.clone();
        let _ = revisions
            .wait_for(|current| !Arc::ptr_eq(current, &guard.admitted))
            .await;
    }

    fn command(
        self,
        response: oneshot::Sender<Result<ReceiveBatchResult, StoreError>>,
    ) -> MessageStoreCommand {
        MessageStoreCommand::ReceiveBatch {
            request: Box::new(self),
            response,
        }
    }

    fn reserve(&self, store: &mut SqliteMessageStore) -> Result<ReceiveBatchResult, StoreError> {
        if let Some(guard) = &self.guard {
            guard.check_store(store)?;
        }
        store.receive_batch_checked(
            (&self.access, self.transport),
            &self.namespace,
            &self.target,
            self.limit,
            SystemTime::now,
            Ok,
        )
    }
}

enum MessageStoreCommand {
    Operation {
        operation: &'static str,
        run: StoreOperation,
    },
    Prune {
        namespace: EntityName,
        options: super::retention::PruneOptions,
        response: oneshot::Sender<Result<super::retention::PruneResult, StoreError>>,
    },
    RetentionTick {
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    HealthCheck {
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    #[cfg(test)]
    Insert {
        namespace: EntityName,
        message: Box<NewMessage>,
        response: oneshot::Sender<Result<StoredMessage, StoreError>>,
    },
    Publish(PublishCommand),
    #[cfg(all(unix, feature = "amqp"))]
    PublishWithReceipt {
        identity: ApplicationIdentity,
        message: Box<NewMessage>,
        receipt_id: Uuid,
        response: oneshot::Sender<Result<PublishOutcome, StoreError>>,
    },
    ReadPublishReceipt {
        identity: ApplicationIdentity,
        receipt_id: Uuid,
        response: oneshot::Sender<Result<Option<(PublishTarget, PublishOutcome)>, StoreError>>,
    },
    ReceiveBatch {
        request: Box<ReceiveBatchRequest>,
        response: oneshot::Sender<Result<ReceiveBatchResult, StoreError>>,
    },
    Complete {
        access: ConsumerAccess,
        settlement: LeaseSettlement,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    CompleteBatch {
        access: ConsumerAccess,
        namespace: EntityName,
        settlements: Vec<LeaseSettlement>,
        response: oneshot::Sender<Result<Vec<CompleteResult>, StoreError>>,
    },
    Renew {
        access: ConsumerAccess,
        settlement: LeaseSettlement,
        response: oneshot::Sender<Result<Lease, StoreError>>,
    },
    Abandon {
        access: ConsumerAccess,
        settlement: LeaseSettlement,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    #[cfg(all(unix, feature = "amqp"))]
    Release {
        access: ConsumerAccess,
        settlement: LeaseSettlement,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    ListDeadLetters {
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        response: oneshot::Sender<Result<Vec<DeadLetter>, StoreError>>,
    },
    #[cfg(test)]
    Get {
        namespace: EntityName,
        id: MessageId,
        response: oneshot::Sender<Result<Option<StoredMessage>, StoreError>>,
    },
    CreateNamespace {
        namespace: EntityName,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    GetNamespace {
        namespace: EntityName,
        response: oneshot::Sender<Result<EntityName, StoreError>>,
    },
    ListNamespaces {
        after: Option<EntityName>,
        limit: usize,
        response: oneshot::Sender<Result<Page<EntityName>, StoreError>>,
    },
    ListQueues {
        namespace: EntityName,
        after: Option<EntityName>,
        limit: usize,
        response: oneshot::Sender<Result<Page<EntityName>, StoreError>>,
    },
    ListTopics {
        namespace: EntityName,
        after: Option<EntityName>,
        limit: usize,
        response: oneshot::Sender<Result<Page<EntityName>, StoreError>>,
    },
    CreateEntity {
        key: EntityKey,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    #[cfg(test)]
    EntityExists {
        key: EntityKey,
        response: oneshot::Sender<Result<bool, StoreError>>,
    },
    RequireDeliveryTarget {
        namespace: EntityName,
        target: DeliveryTarget,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    CreateSubscription {
        definition: SubscriptionDefinition,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    ListSubscriptions {
        namespace: EntityName,
        topic: EntityName,
        response: oneshot::Sender<Result<Vec<SubscriptionDefinition>, StoreError>>,
    },
    CreateApiKey {
        namespace: EntityName,
        application: EntityName,
        response: oneshot::Sender<Result<IssuedApiKey, StoreError>>,
    },
    ListApiKeys {
        namespace: EntityName,
        after: Option<ApiKeyId>,
        limit: usize,
        response: oneshot::Sender<Result<Page<ApiKeyInfo, ApiKeyId>, StoreError>>,
    },
    RevokeApiKey {
        namespace: EntityName,
        id: ApiKeyId,
        response: oneshot::Sender<Result<(), StoreError>>,
    },
    AuthenticateApiKey {
        id: ApiKeyId,
        digest: SecretDigest,
        response: oneshot::Sender<Result<Option<ApiKeyIdentity>, StoreError>>,
    },
}

impl MessageStoreCommand {
    fn operation(&self) -> &'static str {
        match self {
            Self::Operation { operation, .. } => operation,
            Self::Prune { .. } => "prune",
            Self::RetentionTick { .. } => "retention_tick",
            Self::HealthCheck { .. } => "health_check",
            #[cfg(test)]
            Self::Insert { .. } => "insert",
            Self::Publish(_) => "publish",
            #[cfg(all(unix, feature = "amqp"))]
            Self::PublishWithReceipt { .. } => "publish_amqp_with_receipt",
            Self::ReadPublishReceipt { .. } => "read_amqp_publish_receipt",
            Self::ReceiveBatch { .. } => "receive_batch",
            Self::Complete { .. } => "complete",
            Self::CompleteBatch { .. } => "complete_batch",
            Self::Renew { .. } => "renew",
            Self::Abandon { .. } => "abandon",
            #[cfg(all(unix, feature = "amqp"))]
            Self::Release { .. } => "release",
            Self::ListDeadLetters { .. } => "list_dead_letters",
            #[cfg(test)]
            Self::Get { .. } => "get",
            Self::CreateNamespace { .. } => "create_namespace",
            Self::GetNamespace { .. } => "get_namespace",
            Self::ListNamespaces { .. } => "list_namespaces",
            Self::ListQueues { .. } => "list_queues",
            Self::ListTopics { .. } => "list_topics",
            Self::CreateEntity { .. } => "create_entity",
            #[cfg(test)]
            Self::EntityExists { .. } => "entity_exists",
            Self::RequireDeliveryTarget { .. } => "require_delivery_target",
            Self::CreateSubscription { .. } => "create_subscription",
            Self::ListSubscriptions { .. } => "list_subscriptions",
            Self::CreateApiKey { .. } => "create_api_key",
            Self::ListApiKeys { .. } => "list_api_keys",
            Self::RevokeApiKey { .. } => "revoke_api_key",
            Self::AuthenticateApiKey { .. } => "authenticate_api_key",
        }
    }
}

struct QueuedCommand {
    command: MessageStoreCommand,
    queued_at: std::time::Instant,
    parent_span: tracing::Span,
    access_guard: Option<AccessGuard>,
}

impl QueuedCommand {
    fn new(command: MessageStoreCommand) -> Self {
        Self {
            command,
            queued_at: std::time::Instant::now(),
            parent_span: tracing::Span::current(),
            access_guard: None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct MessageStoreHandle {
    pub(in crate::broker) retention_enabled: Arc<std::sync::atomic::AtomicU64>,
    sender: mpsc::Sender<QueuedCommand>,
    availability: Arc<Waiters>,
    access_guard: Option<AccessGuard>,
}

impl MessageStoreHandle {
    pub(in crate::broker) fn with_access_guard(&self, access_guard: Option<AccessGuard>) -> Self {
        Self {
            access_guard,
            ..self.clone()
        }
    }

    pub(in crate::broker) async fn require_topic_for_admin(
        &self,
        namespace: EntityName,
        topic: EntityName,
    ) -> Result<(), StoreError> {
        self.execute_on_worker("require_topic", move |store| {
            super::resources::require_topic(&store.connection, &namespace, &topic)
        })
        .await
    }

    pub(in crate::broker) async fn delivery_state(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
    ) -> Result<DeliveryState, StoreError> {
        self.execute_on_worker("delivery_state", move |store| {
            store.delivery_state(&namespace, &target)
        })
        .await
    }

    pub(in crate::broker) async fn set_delivery_state(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
        paused: bool,
        actor: String,
    ) -> Result<DeliveryState, StoreError> {
        let resource = match &target {
            DeliveryTarget::Queue(name) => format!("queue:{}", name.as_str()),
            DeliveryTarget::Subscription {
                topic,
                subscription,
            } => {
                format!("subscription:{}/{}", topic.as_str(), subscription.as_str())
            }
        };
        let audit = Audit {
            actor,
            action: if paused {
                "delivery.pause"
            } else {
                "delivery.resume"
            },
            target: format!("{}/{}", namespace.as_str(), resource),
        };
        self.execute_with_availability("set_delivery_state", move |store| {
            store
                .set_delivery_state(&namespace, &target, paused, &audit)
                .map(|(state, changed)| {
                    let wake = if changed {
                        Availability::Target(namespace, target)
                    } else {
                        Availability::Unchanged
                    };
                    (state, wake)
                })
        })
        .await
    }

    pub(super) async fn execute_on_worker<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce(&mut SqliteMessageStore) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        self.execute_with_availability(operation, move |store| {
            work(store).map(|result| (result, Availability::Unchanged))
        })
        .await
    }

    pub(super) async fn execute_with_availability<T: Send + 'static>(
        &self,
        operation: &'static str,
        work: impl FnOnce(&mut SqliteMessageStore) -> Result<(T, Availability), StoreError>
        + Send
        + 'static,
    ) -> Result<T, StoreError> {
        self.request(|response| MessageStoreCommand::Operation {
            operation,
            run: Box::new(move |store, availability, guard| {
                let result = guard
                    .map_or(Ok(()), |guard| guard.check_store(store))
                    .and_then(|()| work(store))
                    .map(|(value, wake)| {
                        match wake {
                            Availability::Notify => availability.notify_waiters(),
                            Availability::Target(namespace, target) => {
                                availability.notify_target(&namespace, target)
                            }
                            Availability::Unchanged => {}
                        }
                        value
                    });
                if let Err(error) = &result {
                    store.metrics.storage_failure(operation, error);
                }
                let _ = response.send(result);
            }),
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn stopped_for_test() -> Self {
        let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);
        drop(receiver);
        Self {
            sender,
            retention_enabled: Arc::default(),
            availability: Arc::new(Waiters::default()),
            access_guard: None,
        }
    }

    #[cfg(test)]
    pub(crate) async fn receive(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        Ok(self
            .receive_batch(ConsumerAccess::Trusted, namespace, target, 1)
            .await?
            .pop())
    }

    #[cfg(test)]
    pub(crate) async fn receive_batch(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        let request = ReceiveBatchRequest {
            transport: Transport::Http,
            access,
            namespace,
            target,
            limit,
            guard: None,
        };
        self.wait_for_deliveries(request, Duration::ZERO, || ready(()))
            .await
    }

    pub(crate) async fn receive_webhook(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        max_wait: Duration,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        self.wait_for_deliveries(
            ReceiveBatchRequest {
                transport: Transport::Webhook,
                access,
                namespace,
                target,
                limit,
                guard: None,
            },
            max_wait,
            || ready(()),
        )
        .await
    }

    pub(crate) async fn receive_wait(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        max_wait: Duration,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        self.receive_wait_with(access, namespace, target, limit, max_wait, || ready(()))
            .await
    }

    async fn receive_wait_with<F: Future<Output = ()>>(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        max_wait: Duration,
        after_empty: impl FnMut() -> F,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        self.wait_for_deliveries(
            ReceiveBatchRequest {
                transport: Transport::Http,
                access,
                namespace,
                target,
                limit,
                guard: None,
            },
            max_wait,
            after_empty,
        )
        .await
    }

    pub(in crate::broker) async fn receive_wait_guarded(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
        max_wait: Duration,
        guard: AccessGuard,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        self.wait_for_deliveries(
            ReceiveBatchRequest {
                transport: Transport::Http,
                access,
                namespace,
                target,
                limit,
                guard: Some(guard),
            },
            max_wait,
            || ready(()),
        )
        .await
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) async fn receive_checked<T: Send + 'static>(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        target: DeliveryTarget,
        transport: Transport,
        // A synchronous, side-effect-free check only. No I/O on the writer.
        prepare: impl Fn(LeasedDelivery) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<ReceiveBatchResult<T>, StoreError> {
        self.execute_on_worker("receive_batch", move |store| {
            store.receive_batch_checked(
                (&access, transport),
                &namespace,
                &target,
                1,
                SystemTime::now,
                prepare,
            )
        })
        .await
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) fn listen(
        &self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> waiters::Listener<'_> {
        self.availability.listen(namespace, target)
    }

    async fn wait_for_deliveries<F: Future<Output = ()>>(
        &self,
        request: ReceiveBatchRequest,
        max_wait: Duration,
        mut after_empty: impl FnMut() -> F,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        validate_receive_limit(request.limit)?;
        if max_wait > MAX_RECEIVE_WAIT {
            return Err(StoreError::InvalidReceiveWait);
        }
        if max_wait.is_zero() {
            loop {
                let batch = self
                    .request(|response| request.clone().command(response))
                    .await?;
                if !batch.continue_recovery {
                    return Ok(batch.deliveries);
                }
            }
        }

        let deadline = Instant::now() + max_wait;
        let listener = self
            .availability
            .listen(&request.namespace, &request.target);
        loop {
            request.check()?;
            let reservation_deadline = request.deadline(deadline);
            // Observe publishes that commit between the storage check and the wait.
            let notified = listener.notified();
            let permit = tokio::select! {
                biased;
                _ = request.policy_changed() => return Err(StoreError::AccessChanged),
                result = timeout_at(reservation_deadline, self.sender.reserve()) => match result {
                    Ok(Ok(permit)) if Instant::now() < reservation_deadline => permit,
                    Ok(Err(_)) => return Err(Self::worker_stopped("receive")),
                    _ => {
                        request.check()?;
                        if Instant::now() >= deadline {
                            return Ok(Vec::new());
                        }
                        continue;
                    }
                },
            };
            // Once sent, an attempt can finish its SQLite transaction past the deadline.
            let batch =
                Self::request_on(permit, None, |response| request.clone().command(response))
                    .await?;
            if !batch.deliveries.is_empty() {
                return Ok(batch.deliveries);
            }

            after_empty().await;
            let now = Instant::now();
            if now >= deadline {
                request.check()?;
                return Ok(Vec::new());
            }
            if batch.continue_recovery {
                continue;
            }
            let wake_at = match batch.next_wakeup_at_unix_ms {
                Some(wakeup_ms) => {
                    let now_ms = system_time_to_unix_ms(SystemTime::now())?;
                    let remaining_ms = u64::try_from(wakeup_ms.saturating_sub(now_ms)).unwrap_or(0);
                    now + Duration::from_millis(remaining_ms).min(deadline - now)
                }
                None => deadline,
            };
            tokio::select! {
                biased;
                _ = request.policy_changed() => return Err(StoreError::AccessChanged),
                _ = sleep_until(request.deadline(wake_at)) => {}
                _ = notified => {}
                _ = self.sender.closed() => return Err(StoreError::WorkerStopped),
            }
        }
    }

    pub(crate) async fn complete(
        &self,
        access: ConsumerAccess,
        settlement: LeaseSettlement,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::Complete {
            access,
            settlement,
            response,
        })
        .await
    }

    pub(crate) async fn complete_batch(
        &self,
        access: ConsumerAccess,
        namespace: EntityName,
        settlements: Vec<LeaseSettlement>,
    ) -> Result<Vec<CompleteResult>, StoreError> {
        self.request(|response| MessageStoreCommand::CompleteBatch {
            access,
            namespace,
            settlements,
            response,
        })
        .await
    }

    pub(crate) async fn renew(
        &self,
        access: ConsumerAccess,
        settlement: LeaseSettlement,
    ) -> Result<Lease, StoreError> {
        self.request(|response| MessageStoreCommand::Renew {
            access,
            settlement,
            response,
        })
        .await
    }

    pub(crate) async fn dead_letter(
        &self,
        access: ConsumerAccess,
        settlement: LeaseSettlement,
    ) -> Result<(), StoreError> {
        self.execute_with_availability("dead_letter", move |store| {
            let promoted = store.dead_letter(&access, &settlement)?;
            let wake = promoted.map_or(Availability::Unchanged, |queue| {
                Availability::Target(settlement.namespace, DeliveryTarget::Queue(queue))
            });
            Ok(((), wake))
        })
        .await
    }

    pub(crate) async fn abandon(
        &self,
        access: ConsumerAccess,
        settlement: LeaseSettlement,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::Abandon {
            access,
            settlement,
            response,
        })
        .await
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(crate) async fn release(
        &self,
        access: ConsumerAccess,
        settlement: LeaseSettlement,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::Release {
            access,
            settlement,
            response,
        })
        .await
    }

    pub(crate) async fn list_dead_letters(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        self.request(|response| MessageStoreCommand::ListDeadLetters {
            namespace,
            target,
            limit,
            response,
        })
        .await
    }

    pub(crate) async fn publish(
        &self,
        namespace: EntityName,
        message: NewMessage,
    ) -> Result<PublishOutcome, StoreError> {
        self.request(|response| {
            MessageStoreCommand::Publish(PublishCommand {
                namespace,
                message: Box::new(message),
                response,
            })
        })
        .await
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) async fn publish_with_receipt(
        &self,
        identity: ApplicationIdentity,
        message: NewMessage,
        receipt_id: Uuid,
    ) -> Result<PublishOutcome, StoreError> {
        self.request(|response| MessageStoreCommand::PublishWithReceipt {
            identity,
            message: Box::new(message),
            receipt_id,
            response,
        })
        .await
    }

    pub(in crate::broker) async fn read_publish_receipt(
        &self,
        identity: ApplicationIdentity,
        receipt_id: Uuid,
    ) -> Result<Option<(PublishTarget, PublishOutcome)>, StoreError> {
        self.request(|response| MessageStoreCommand::ReadPublishReceipt {
            identity,
            receipt_id,
            response,
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn insert_message(
        &self,
        namespace: EntityName,
        message: NewMessage,
    ) -> Result<StoredMessage, StoreError> {
        self.request(|response| MessageStoreCommand::Insert {
            namespace,
            message: Box::new(message),
            response,
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn get_message(
        &self,
        namespace: EntityName,
        id: MessageId,
    ) -> Result<Option<StoredMessage>, StoreError> {
        self.request(|response| MessageStoreCommand::Get {
            namespace,
            id,
            response,
        })
        .await
    }

    pub(crate) async fn create_namespace(&self, namespace: EntityName) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::CreateNamespace {
            namespace,
            response,
        })
        .await
    }

    pub(crate) async fn get_namespace(
        &self,
        namespace: EntityName,
    ) -> Result<EntityName, StoreError> {
        self.request(|response| MessageStoreCommand::GetNamespace {
            namespace,
            response,
        })
        .await
    }

    pub(crate) async fn list_namespaces(
        &self,
        after: Option<EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        self.request(|response| MessageStoreCommand::ListNamespaces {
            after,
            limit,
            response,
        })
        .await
    }

    pub(crate) async fn list_queues(
        &self,
        namespace: EntityName,
        after: Option<EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        self.request(|response| MessageStoreCommand::ListQueues {
            namespace,
            after,
            limit,
            response,
        })
        .await
    }

    pub(crate) async fn list_topics(
        &self,
        namespace: EntityName,
        after: Option<EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        self.request(|response| MessageStoreCommand::ListTopics {
            namespace,
            after,
            limit,
            response,
        })
        .await
    }

    pub(crate) async fn create_entity(&self, key: EntityKey) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::CreateEntity { key, response })
            .await
    }

    #[cfg(test)]
    pub(crate) async fn entity_exists(&self, key: EntityKey) -> Result<bool, StoreError> {
        self.request(|response| MessageStoreCommand::EntityExists { key, response })
            .await
    }

    pub(crate) async fn require_delivery_target(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::RequireDeliveryTarget {
            namespace,
            target,
            response,
        })
        .await
    }

    pub(crate) async fn create_subscription(
        &self,
        definition: SubscriptionDefinition,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::CreateSubscription {
            definition,
            response,
        })
        .await
    }

    pub(crate) async fn list_subscriptions(
        &self,
        namespace: EntityName,
        topic: EntityName,
    ) -> Result<Vec<SubscriptionDefinition>, StoreError> {
        self.request(|response| MessageStoreCommand::ListSubscriptions {
            namespace,
            topic,
            response,
        })
        .await
    }

    pub(crate) async fn create_api_key(
        &self,
        namespace: EntityName,
        application: EntityName,
    ) -> Result<IssuedApiKey, StoreError> {
        self.request(|response| MessageStoreCommand::CreateApiKey {
            namespace,
            application,
            response,
        })
        .await
    }

    pub(crate) async fn list_api_keys(
        &self,
        namespace: EntityName,
        after: Option<ApiKeyId>,
        limit: usize,
    ) -> Result<Page<ApiKeyInfo, ApiKeyId>, StoreError> {
        self.request(|response| MessageStoreCommand::ListApiKeys {
            namespace,
            after,
            limit,
            response,
        })
        .await
    }

    #[cfg(test)]
    pub(in crate::broker) async fn issue_api_key(
        &self,
        namespace: EntityName,
        application: EntityName,
        ttl: Duration,
        audit: Audit,
    ) -> Result<IssuedApiKey, StoreError> {
        self.execute_on_worker("issue_api_key", move |store| {
            store.issue_api_key(&namespace, application, ttl, &audit)
        })
        .await
    }

    pub(crate) async fn revoke_api_key(
        &self,
        namespace: EntityName,
        id: ApiKeyId,
    ) -> Result<(), StoreError> {
        self.request(|response| MessageStoreCommand::RevokeApiKey {
            namespace,
            id,
            response,
        })
        .await
    }

    pub(crate) async fn authenticate_api_key(
        &self,
        id: ApiKeyId,
        digest: SecretDigest,
    ) -> Result<Option<ApiKeyIdentity>, StoreError> {
        self.request(|response| MessageStoreCommand::AuthenticateApiKey {
            id,
            digest,
            response,
        })
        .await
    }

    pub(in crate::broker) async fn revoke_api_key_audited(
        &self,
        namespace: EntityName,
        id: ApiKeyId,
        audit: Audit,
    ) -> Result<(), StoreError> {
        self.execute_with_availability("revoke_api_key", move |store| {
            store
                .revoke_api_key_audited(&namespace, id, Some(&audit))
                .map(|()| ((), Availability::Notify))
        })
        .await
    }

    pub(in crate::broker) fn observe_channel(
        &self,
        meter: &opentelemetry::metrics::Meter,
    ) -> opentelemetry::metrics::ObservableGauge<u64> {
        let sender = self.sender.downgrade();
        meter
            .u64_observable_gauge("spool.broker.storage.channel.used")
            .with_description("Channel slots occupied by queued commands or reservations")
            .with_callback(move |observer| {
                if let Some(sender) = sender.upgrade() {
                    observer.observe((sender.max_capacity() - sender.capacity()) as u64, &[]);
                }
            })
            .build()
    }

    pub(in crate::broker) async fn prune(
        &self,
        namespace: EntityName,
        options: super::retention::PruneOptions,
    ) -> Result<super::retention::PruneResult, StoreError> {
        self.request(|response| MessageStoreCommand::Prune {
            namespace,
            options,
            response,
        })
        .await
    }

    pub(in crate::broker) async fn retention_policy(
        &self,
        namespace: EntityName,
    ) -> Result<super::retention::RetentionPolicy, StoreError> {
        self.execute_on_worker("retention_policy", move |store| {
            store.retention_policy(&namespace)
        })
        .await
    }

    pub(in crate::broker) async fn configure_retention(
        &self,
        namespace: EntityName,
        input: super::retention::RetentionUpdate,
        actor: String,
    ) -> Result<super::retention::RetentionPolicy, StoreError> {
        self.execute_on_worker("configure_retention", move |store| {
            store.configure_retention(&namespace, input, actor)
        })
        .await
    }

    pub(in crate::broker) async fn retention_tick(&self) -> Option<Result<(), StoreError>> {
        if self
            .retention_enabled
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
            || self.sender.capacity() <= self.sender.max_capacity() / 2
        {
            return None;
        }
        let permit = match self.sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => return None,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Some(Err(Self::worker_stopped("retention_tick")));
            }
        };
        Some(
            Self::request_on(permit, None, |response| {
                MessageStoreCommand::RetentionTick { response }
            })
            .await,
        )
    }

    pub(crate) async fn check_health(&self) -> Option<Result<(), StoreError>> {
        let permit = match self.sender.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(_)) => return None,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Some(Err(Self::worker_stopped("health_check")));
            }
        };
        Some(
            Self::request_on(permit, None, |response| MessageStoreCommand::HealthCheck {
                response,
            })
            .await,
        )
    }

    async fn request<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T, StoreError>>) -> MessageStoreCommand,
    ) -> Result<T, StoreError> {
        let permit = self
            .sender
            .reserve()
            .await
            .map_err(|_| Self::worker_stopped("enqueue"))?;
        Self::request_on(permit, self.access_guard.clone(), command).await
    }

    fn worker_stopped(operation: &'static str) -> StoreError {
        static METRICS: std::sync::OnceLock<crate::broker::metrics::BrokerMetrics> =
            std::sync::OnceLock::new();
        let error = StoreError::WorkerStopped;
        METRICS
            .get_or_init(|| {
                crate::broker::metrics::BrokerMetrics::new(&crate::broker::metrics::meter())
            })
            .storage_failure(operation, &error);
        error
    }

    async fn request_on<T>(
        permit: mpsc::Permit<'_, QueuedCommand>,
        access_guard: Option<AccessGuard>,
        command: impl FnOnce(oneshot::Sender<Result<T, StoreError>>) -> MessageStoreCommand,
    ) -> Result<T, StoreError> {
        let (response, result) = oneshot::channel();
        let mut queued = QueuedCommand::new(command(response));
        queued.access_guard = access_guard;
        let operation = queued.command.operation();
        permit.send(queued);
        result.await.map_err(|_| Self::worker_stopped(operation))?
    }
}

pub(crate) struct MessageStoreWorker {
    thread: thread::JoinHandle<()>,
}

impl MessageStoreWorker {
    /// Waits for queued commands and connection shutdown after all handles are dropped.
    pub(crate) async fn join(self) -> Result<(), StoreError> {
        tokio::task::spawn_blocking(move || self.thread.join())
            .await
            .map_err(StoreError::Join)?
            .map_err(|_| StoreError::WorkerPanicked)
    }
}

pub(crate) async fn start_message_store(
    path: PathBuf,
) -> Result<(MessageStoreHandle, MessageStoreWorker), StoreError> {
    start_message_store_with(path, false, run_commands).await
}

pub(in crate::broker) async fn start_local_message_store(
    path: PathBuf,
) -> Result<(MessageStoreHandle, MessageStoreWorker), StoreError> {
    start_message_store_with(path, true, run_commands).await
}

async fn start_message_store_with(
    path: PathBuf,
    local_defaults: bool,
    run: impl FnOnce(SqliteMessageStore, mpsc::Receiver<QueuedCommand>, &Waiters) + Send + 'static,
) -> Result<(MessageStoreHandle, MessageStoreWorker), StoreError> {
    let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);
    let (ready_tx, ready_rx) = oneshot::channel();
    let availability = Arc::new(Waiters::default());
    let worker_availability = Arc::clone(&availability);

    let thread = thread::Builder::new()
        .name("spool-message-store".to_owned())
        .spawn(move || {
            let opened = if local_defaults {
                SqliteMessageStore::open_profile(&path, true)
            } else {
                SqliteMessageStore::open(&path)
            };
            let store = match opened {
                Ok(store) => store,
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                    return;
                }
            };
            if ready_tx.send(Ok(store.retention_enabled.clone())).is_err() {
                return;
            }

            run(store, receiver, &worker_availability);
        })
        .map_err(StoreError::ThreadStart)?;
    let worker = MessageStoreWorker { thread };

    let startup = ready_rx
        .await
        .map_err(|_| StoreError::WorkerStopped)
        .and_then(|result| result);
    match startup {
        Ok(retention_enabled) => Ok((
            MessageStoreHandle {
                retention_enabled,
                sender,
                availability,
                access_guard: None,
            },
            worker,
        )),
        Err(error) => {
            drop(sender);
            worker.join().await?;
            Err(error)
        }
    }
}

fn run_commands(
    mut store: SqliteMessageStore,
    mut receiver: mpsc::Receiver<QueuedCommand>,
    availability: &Waiters,
) {
    while let Some(command) = receiver.blocking_recv() {
        run_queued(&mut store, availability, command);
    }
}

fn run_queued(store: &mut SqliteMessageStore, availability: &Waiters, queued: QueuedCommand) {
    let started = std::time::Instant::now();
    let operation = queued.command.operation();
    let attributes = [opentelemetry::KeyValue::new("operation", operation)];
    store.metrics.queue_wait.record(
        started.duration_since(queued.queued_at).as_secs_f64(),
        &attributes,
    );
    let dispatch = queued
        .parent_span
        .with_subscriber(|(_, dispatch)| dispatch.clone());
    let run = || {
        let span = tracing::info_span!(parent: &queued.parent_span, "spool.broker.storage.command", operation);
        let _guard = span.enter();
        run_command(store, availability, queued.command, queued.access_guard);
    };
    if let Some(dispatch) = dispatch {
        tracing::dispatcher::with_default(&dispatch, run);
    } else {
        run();
    }
    store
        .metrics
        .command_duration
        .record(started.elapsed().as_secs_f64(), &attributes);
}

fn run_command(
    store: &mut SqliteMessageStore,
    availability: &Waiters,
    command: MessageStoreCommand,
    access_guard: Option<AccessGuard>,
) {
    let check_access = |store: &SqliteMessageStore| {
        access_guard
            .as_ref()
            .map_or(Ok(()), |guard| guard.check_store(store))
    };
    let operation = command.operation();
    macro_rules! reply {
        ($response:expr, $work:expr $(,)?) => {{
            let result = $work;
            if let Err(error) = &result {
                store.metrics.storage_failure(operation, error);
            }
            let _ = $response.send(result);
        }};
    }
    match command {
        MessageStoreCommand::Operation { run, .. } => {
            run(store, availability, access_guard.as_ref())
        }
        MessageStoreCommand::Prune {
            namespace,
            options,
            response,
        } => {
            reply!(response, store.prune(&namespace, options));
        }
        MessageStoreCommand::RetentionTick { response } => {
            if !response.is_closed() {
                reply!(
                    response,
                    system_time_to_unix_ms(SystemTime::now())
                        .and_then(|now| store.retention_tick(now))
                );
            }
        }
        MessageStoreCommand::HealthCheck { response } => {
            let result = store
                .connection
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM messages LIMIT 1)",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .map(|_| ())
                .map_err(StoreError::Read);
            reply!(response, result);
        }
        #[cfg(test)]
        MessageStoreCommand::Insert {
            namespace,
            message,
            response,
        } => {
            reply!(response, store.insert_message(&namespace, *message));
        }
        MessageStoreCommand::Publish(PublishCommand {
            namespace,
            message,
            response,
        }) => {
            let target = message.target().clone();
            let result = check_access(store).and_then(|()| store.publish(&namespace, *message));
            if matches!(&result, Ok(PublishOutcome::Created(_))) {
                availability.notify_publish(&namespace, target);
            }
            reply!(response, result);
        }
        #[cfg(all(unix, feature = "amqp"))]
        MessageStoreCommand::PublishWithReceipt {
            identity,
            message,
            receipt_id,
            response,
        } => {
            let target = message.target().clone();
            let result = check_access(store)
                .and_then(|()| store.publish_with_receipt(&identity, *message, receipt_id));
            if matches!(&result, Ok(PublishOutcome::Created(_))) {
                availability.notify_publish(identity.namespace(), target);
            }
            reply!(response, result);
        }
        MessageStoreCommand::ReadPublishReceipt {
            identity,
            receipt_id,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.read_publish_receipt(&identity, receipt_id));
            reply!(response, result);
        }
        MessageStoreCommand::ReceiveBatch { request, response } => {
            reply!(response, request.reserve(store));
        }
        MessageStoreCommand::Complete {
            access,
            settlement,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.complete(&access, &settlement))
                .map(|promoted| {
                    if let Some(queue) = promoted {
                        availability
                            .notify_target(&settlement.namespace, DeliveryTarget::Queue(queue));
                    }
                });
            reply!(response, result);
        }
        MessageStoreCommand::CompleteBatch {
            access,
            namespace,
            settlements,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.complete_batch(&access, &namespace, &settlements))
                .map(|batch| {
                    for queue in batch.promoted_queues {
                        availability.notify_target(&namespace, DeliveryTarget::Queue(queue));
                    }
                    batch.results
                });
            reply!(response, result);
        }
        MessageStoreCommand::Renew {
            access,
            settlement,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.renew(&access, &settlement))
                .map(|(lease, target)| {
                    availability.notify_target(&settlement.namespace, target);
                    lease
                });
            reply!(response, result);
        }
        MessageStoreCommand::Abandon {
            access,
            settlement,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.abandon(&access, &settlement))
                .map(|target| availability.notify_target(&settlement.namespace, target));
            reply!(response, result);
        }
        #[cfg(all(unix, feature = "amqp"))]
        MessageStoreCommand::Release {
            access,
            settlement,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.release(&access, &settlement))
                .map(|target| availability.notify_target(&settlement.namespace, target));
            reply!(response, result);
        }
        MessageStoreCommand::ListDeadLetters {
            namespace,
            target,
            limit,
            response,
        } => {
            reply!(
                response,
                store.list_dead_letters(&namespace, &target, limit)
            );
        }
        #[cfg(test)]
        MessageStoreCommand::Get {
            namespace,
            id,
            response,
        } => {
            reply!(response, store.get_message(&namespace, id));
        }
        MessageStoreCommand::CreateNamespace {
            namespace,
            response,
        } => {
            reply!(response, store.create_namespace(&namespace));
        }
        MessageStoreCommand::GetNamespace {
            namespace,
            response,
        } => {
            reply!(response, store.get_namespace(&namespace));
        }
        MessageStoreCommand::ListNamespaces {
            after,
            limit,
            response,
        } => {
            reply!(response, store.list_namespaces(after.as_ref(), limit));
        }
        MessageStoreCommand::ListQueues {
            namespace,
            after,
            limit,
            response,
        } => {
            reply!(
                response,
                check_access(store).and_then(|()| store.list_queues(
                    &namespace,
                    after.as_ref(),
                    limit
                )),
            );
        }
        MessageStoreCommand::ListTopics {
            namespace,
            after,
            limit,
            response,
        } => {
            reply!(
                response,
                check_access(store).and_then(|()| store.list_topics(
                    &namespace,
                    after.as_ref(),
                    limit
                )),
            );
        }
        MessageStoreCommand::CreateEntity { key, response } => {
            reply!(response, store.create_entity(&key));
        }
        #[cfg(test)]
        MessageStoreCommand::EntityExists { key, response } => {
            reply!(response, store.entity_exists(&key));
        }
        MessageStoreCommand::RequireDeliveryTarget {
            namespace,
            target,
            response,
        } => {
            let result = check_access(store)
                .and_then(|()| store.require_delivery_target(&namespace, &target));
            reply!(response, result);
        }
        MessageStoreCommand::CreateSubscription {
            definition,
            response,
        } => {
            reply!(response, store.create_subscription(&definition));
        }
        MessageStoreCommand::ListSubscriptions {
            namespace,
            topic,
            response,
        } => {
            reply!(
                response,
                check_access(store).and_then(|()| store.list_subscriptions(&namespace, &topic)),
            );
        }
        MessageStoreCommand::CreateApiKey {
            namespace,
            application,
            response,
        } => {
            reply!(response, store.create_api_key(&namespace, application));
        }
        MessageStoreCommand::ListApiKeys {
            namespace,
            after,
            limit,
            response,
        } => {
            reply!(response, store.list_api_keys(&namespace, after, limit));
        }
        MessageStoreCommand::RevokeApiKey {
            namespace,
            id,
            response,
        } => {
            let result = store.revoke_api_key(&namespace, id);
            if result.is_ok() {
                availability.notify_waiters();
            }
            reply!(response, result);
        }
        MessageStoreCommand::AuthenticateApiKey {
            id,
            digest,
            response,
        } => {
            reply!(response, store.authenticate_api_key(id, &digest));
        }
    }
}
