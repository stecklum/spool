use std::{
    future::pending,
    time::{Duration, SystemTime},
};

use ntex_amqp::{
    ControlFrame, ControlFrameKind, Delivery, ReceiverLink, SenderLink, State,
    codec::protocol::{
        Accepted, AmqpError as Condition, Attach, DeliveryState, LinkError, ReceiverSettleMode,
        Rejected, SenderSettleMode,
    },
    codec::types::{Symbol, Variant},
    error::AmqpError,
    types::Message,
};
use tokio::time::{Instant, sleep, timeout, timeout_at};

use super::{Connection, LinkAccess, MAX_MESSAGE_SIZE, messages};
use crate::broker::{
    delivery::{DeliveryTarget, LeaseSettlement},
    message::PublishTarget,
    publish::PublishOutcome,
    security::authorization::ConsumerAccess,
    store::{StoreError, history::Transport, unix_ms_to_system_time},
};

const BUDGET_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(super) async fn control(
    state: &State<Connection>,
    frame: ControlFrame,
) -> Result<(), AmqpError> {
    match frame.kind() {
        ControlFrameKind::AttachReceiver(attach, response, link) => {
            check_modes(attach)?;
            link.set_max_message_size(MAX_MESSAGE_SIZE);
            let sdk = sdk_link(attach, &state.access)?;
            response.with(|reply| configure_reply(reply, &state.access, sdk));
        }
        ControlFrameKind::AttachSender(attach, response, link) => {
            check_modes(attach)?;
            let target = attach
                .source()
                .filter(|source| !source.dynamic() && source.filter().is_none())
                .and_then(|source| source.address())
                .and_then(|address| DeliveryTarget::parse_reference(address.as_ref()))
                .ok_or_else(AmqpError::invalid_field)?;
            let context = state.access.clone();
            let namespace = context.application.namespace();
            let consumer = context
                .snapshot
                .authorization
                .consumer_access(&context.principal, namespace)
                .map_err(|_| AmqpError::unauthorized_access())?;
            consumer
                .authorize(namespace, &target)
                .map_err(|_| AmqpError::unauthorized_access())?;
            let slot = state
                .slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| rate_limited())?;
            let consumer_slot = context
                .snapshot
                .limits
                .consumer_slots(&context.application)
                .ok_or_else(AmqpError::unauthorized_access)?
                .clone()
                .try_acquire_owned()
                .map_err(|_| rate_limited())?;
            if !context.charge() {
                return Err(rate_limited());
            }
            context
                .store
                .require_delivery_target(namespace.clone(), target.clone())
                .await
                .map_err(attach_error)?;
            let sdk = sdk_link(attach, &context)?;
            response.with(|reply| configure_reply(reply, &context, sdk));
            link.set_manual_drain();
            let link = link.clone();
            state.tasks().spawn_local(async move {
                let (_slot, _consumer_slot) = (slot, consumer_slot);
                if let Err(error) = consume(&context, &link, consumer, target, sdk).await {
                    let _ = timeout(Duration::from_secs(2), link.close_with_error(error)).await;
                }
            });
        }
        _ => {}
    }
    Ok(())
}

pub(super) async fn publish(state: &State<Connection>, frame: Message) -> Result<(), AmqpError> {
    if let Message::Attached(attach, link) = frame {
        let target = attach
            .target()
            .filter(|target| !target.dynamic())
            .and_then(|target| target.address())
            .and_then(|address| publish_target(address.as_ref()))
            .ok_or_else(AmqpError::invalid_field)?;
        let context = state.access.clone();
        let sdk = sdk_link(&attach, &context)?;
        let namespace = context.application.namespace();
        context
            .snapshot
            .authorization
            .authorize_publish(&context.principal, namespace, &target)
            .map_err(|_| AmqpError::unauthorized_access())?;
        let slot = state
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| rate_limited())?;
        if !context.charge() {
            return Err(rate_limited());
        }
        match &target {
            PublishTarget::Queue(name) => {
                context
                    .store
                    .require_delivery_target(namespace.clone(), DeliveryTarget::Queue(name.clone()))
                    .await
            }
            PublishTarget::Topic(name) => {
                context
                    .store
                    .require_topic_for_admin(namespace.clone(), name.clone())
                    .await
            }
        }
        .map_err(attach_error)?;
        state.tasks().spawn_local(async move {
            let _slot = slot;
            if let Err(error) = publish_messages(&context, &link, target, sdk).await {
                let _ = timeout(Duration::from_secs(2), link.close_with_error(error)).await;
            }
        });
    }
    Ok(())
}

fn publish_target(address: &str) -> Option<PublishTarget> {
    let (kind, name) = address.split_once(':')?;
    let name = name.parse().ok()?;
    match kind {
        "queue" => Some(PublishTarget::Queue(name)),
        "topic" => Some(PublishTarget::Topic(name)),
        _ => None,
    }
}

fn check_modes(attach: &Attach) -> Result<(), AmqpError> {
    if attach.snd_settle_mode() == SenderSettleMode::Settled
        || attach.rcv_settle_mode() != ReceiverSettleMode::First
        || attach.unsettled().is_some()
        || attach.incomplete_unsettled()
    {
        return Err(AmqpError::not_implemented().text("only fresh unsettled links are supported"));
    }
    Ok(())
}

fn sdk_link(attach: &Attach, context: &LinkAccess) -> Result<bool, AmqpError> {
    let Some(fields) = attach.properties() else {
        return Ok(false);
    };
    let Some(version) = fields.get(&Symbol::from("spool-sdk-version")) else {
        return Ok(false);
    };
    if !matches!(version, Variant::String(version) if version.as_str() == "1") {
        return Err(AmqpError::not_implemented().text("unsupported SPOOL SDK capability"));
    }
    if !matches!(
        fields.get(&Symbol::from("spool-namespace")),
        Some(Variant::String(namespace)) if namespace.as_str() == context.application.namespace().as_str()
    ) {
        return Err(AmqpError::unauthorized_access()
            .text("credential namespace does not match SDK namespace"));
    }
    Ok(true)
}

fn configure_reply(attach: &mut Attach, context: &LinkAccess, sdk: bool) {
    *attach.snd_settle_mode_mut() = SenderSettleMode::Unsettled;
    *attach.rcv_settle_mode_mut() = ReceiverSettleMode::First;
    if sdk {
        let fields = attach.get_properties_mut();
        fields.insert("spool-sdk-version".into(), "1".into());
        fields.insert("spool-instance".into(), context.instance.to_string().into());
        fields.insert(
            "spool-namespace".into(),
            context.application.namespace().as_str().to_owned().into(),
        );
        fields.insert(
            "spool-application".into(),
            context.application.application().as_str().to_owned().into(),
        );
    }
}

async fn publish_messages(
    context: &LinkAccess,
    link: &ReceiverLink,
    target: PublishTarget,
    sdk: bool,
) -> Result<(), AmqpError> {
    while let Some(Ok((mut delivery, transfer))) = link.recv().await {
        if delivery.is_remote_settled() || transfer.settled() == Some(true) {
            context.metrics.published("rejected");
            return Err(AmqpError::not_allowed().text("publish transfers must be unsettled"));
        }
        if transfer.resume()
            || transfer.state().is_some()
            || transfer.rcv_settle_mode() == Some(ReceiverSettleMode::Second)
        {
            context.metrics.published("rejected");
            return Err(AmqpError::not_implemented().text("unsupported publish transfer mode"));
        }
        let outcome = if !context.charge() {
            Err(rate_limited())
        } else {
            match messages::decode(&transfer, target.clone(), sdk) {
                Ok((message, receipt_id)) => match publish_on(context, message, receipt_id).await {
                    Ok(_) => Ok(()),
                    Err(StoreError::DeduplicationConflict) => {
                        Err(AmqpError::new(Condition::PreconditionFailed)
                            .text("deduplication conflict"))
                    }
                    Err(StoreError::InvalidSchedule) => {
                        Err(AmqpError::invalid_field().text("schedule must be in the next 30 days"))
                    }
                    Err(StoreError::NoMatchingSubscriptions) => {
                        Err(AmqpError::not_found().text("no matching subscription"))
                    }
                    Err(StoreError::NamespaceNotFound | StoreError::TargetNotFound) => {
                        Err(AmqpError::not_found())
                    }
                    Err(
                        StoreError::AccessChanged
                        | StoreError::CredentialInvalid
                        | StoreError::Forbidden,
                    ) => {
                        context.metrics.published("rejected");
                        delivery.settle(rejected(AmqpError::unauthorized_access()));
                        return Err(AmqpError::unauthorized_access());
                    }
                    Err(_) => {
                        // Dropping an unsettled receiver delivery can emit a rejection.
                        // Close the connection first when the commit outcome is unknown.
                        context.metrics.published("unknown");
                        link.session().connection().force_close();
                        return Ok(());
                    }
                },
                Err(error) => Err(error),
            }
        };
        context.metrics.published(if outcome.is_ok() {
            "accepted"
        } else {
            "rejected"
        });
        delivery.settle(match outcome {
            Ok(()) => DeliveryState::Accepted(Accepted {}),
            Err(error) => rejected(error),
        });
        if link.credit() == 0 && !link.has_deliveries() {
            link.set_link_credit(1);
        }
    }
    Ok(())
}

async fn publish_on(
    context: &LinkAccess,
    message: crate::broker::message::NewMessage,
    receipt_id: Option<uuid::Uuid>,
) -> Result<PublishOutcome, StoreError> {
    if let Some(id) = receipt_id {
        context
            .store
            .publish_with_receipt(context.application.clone(), message, id)
            .await
    } else {
        context
            .store
            .publish(context.application.namespace().clone(), message)
            .await
    }
}

async fn consume(
    context: &LinkAccess,
    link: &SenderLink,
    access: ConsumerAccess,
    target: DeliveryTarget,
    sdk: bool,
) -> Result<(), AmqpError> {
    let namespace = context.application.namespace();
    let listener = context.store.listen(namespace, &target);
    while link.ready().await {
        // Reserve budget for both the receive and its eventual settlement. A
        // delivery already on the wire must not compete with new work for tokens.
        // The SDK settles through the authenticated control endpoint.
        // That request is charged there, so the link only reserves the receive.
        if !context.reserve_requests(if sdk { 1 } else { 2 }) {
            tokio::select! {
                _ = link.on_close() => return Ok(()),
                _ = sleep(BUDGET_POLL_INTERVAL) => {}
            }
            continue;
        }
        let mut settlement_budget = SettlementBudget(Some(context));
        // Register before the storage read so that a publish or flow update
        // concurrent with an empty read is still observed.
        let available = listener.notified();
        let credit_updated = link.on_credit_update();
        let maximum = link.max_message_size();
        let mut batch = tokio::select! {
            biased;
            _ = link.on_close() => return Ok(()),
            result = context.store.receive_checked(
                access.clone(), namespace.clone(), target.clone(), Transport::Amqp,
                move |item| messages::prepare(item, maximum, sdk),
            ) => result.map_err(attach_error)?,
        };
        if batch.continue_recovery {
            continue;
        }
        let Some((item, prepared)) = batch.deliveries.pop() else {
            drop(settlement_budget);
            if link.drain_requested() {
                link.finish_drain();
            } else {
                let next_wakeup = batch
                    .next_wakeup_at_unix_ms
                    .map(unix_ms_to_system_time)
                    .transpose()
                    .map_err(attach_error)?;
                tokio::select! {
                    _ = link.on_close() => return Ok(()),
                    _ = available => {}
                    _ = credit_updated => {}
                    _ = wait_until_available(next_wakeup) => {}
                }
            }
            continue;
        };
        if sdk {
            // Keep the reservation refundable only until a delivery is selected.
            settlement_budget.0 = None;
        }
        let lease = item.lease();
        let remaining = lease
            .expires_at()
            .duration_since(SystemTime::now())
            .map_err(|_| AmqpError::not_allowed().text("lease expired"))?;
        let deadline = Instant::now() + remaining;
        let encoded = match prepared {
            Some(encoded) => encoded,
            None => messages::encode(&item, sdk).map_err(attach_error)?,
        };
        let mut delivery = timeout_at(deadline, link.transfer(encoded).send())
            .await
            .map_err(|_| AmqpError::not_allowed().text("lease expired"))?
            .map_err(|_| AmqpError::not_allowed().text("delivery transfer failed"))?;
        if link.credit() == 0 && link.drain_requested() {
            link.finish_drain();
        }
        if sdk {
            // The client's disposition retires the transfer only. Durable settlement
            // remains governed by the ordinary HTTP lease-fencing operations.
            if !matches!(
                timeout_at(deadline, delivery.wait()).await,
                Ok(Ok(Some(DeliveryState::Accepted(_))))
            ) {
                if !link.is_closed() {
                    link.session().connection().force_close();
                }
                return Ok(());
            }
            continue;
        }
        let settlement = LeaseSettlement::new(namespace.clone(), item.id(), lease.token());
        // The driver wakes Delivery::wait on detach. Let it return an already
        // received disposition even if the link or connection is now closed.
        if !matches!(
            timeout_at(
                deadline,
                settle(
                    context,
                    &mut delivery,
                    access.clone(),
                    settlement,
                    &mut settlement_budget
                )
            )
            .await,
            Ok(Ok(()))
        ) {
            if !link.is_closed() {
                // Suppress the driver's implicit disposition when SQLite did not
                // confirm the requested settlement.
                link.session().connection().force_close();
            }
            return Ok(());
        }
    }
    Ok(())
}

async fn wait_until_available(at: Option<SystemTime>) {
    if let Some(at) = at {
        sleep(at.duration_since(SystemTime::now()).unwrap_or_default()).await;
    } else {
        pending::<()>().await;
    }
}

struct SettlementBudget<'a>(Option<&'a LinkAccess>);

impl Drop for SettlementBudget<'_> {
    fn drop(&mut self) {
        if let Some(context) = self.0 {
            context.refund_request();
        }
    }
}

async fn settle(
    context: &LinkAccess,
    delivery: &mut Delivery,
    access: ConsumerAccess,
    settlement: LeaseSettlement,
    budget: &mut SettlementBudget<'_>,
) -> Result<(), AmqpError> {
    let outcome = delivery
        .wait()
        .await
        .map_err(|_| AmqpError::not_allowed().text("delivery outcome unavailable"))?
        .filter(|state| {
            matches!(
                state,
                DeliveryState::Accepted(_)
                    | DeliveryState::Rejected(_)
                    | DeliveryState::Released(_)
            )
        })
        .ok_or_else(|| AmqpError::not_implemented().text("unsupported delivery outcome"))?;
    budget.0 = None;
    match outcome {
        DeliveryState::Accepted(_) => context.store.complete(access, settlement).await,
        DeliveryState::Rejected(_) => context.store.abandon(access, settlement).await,
        DeliveryState::Released(_) => context.store.release(access, settlement).await,
        _ => unreachable!("checked delivery outcome"),
    }
    .map_err(attach_error)?;
    delivery.settle(outcome);
    Ok(())
}

fn rate_limited() -> AmqpError {
    AmqpError::new(Condition::ResourceLimitExceeded).text("AMQP operation capacity exhausted")
}

fn rejected(error: AmqpError) -> DeliveryState {
    DeliveryState::Rejected(Rejected {
        error: Some(error.into()),
    })
}

fn attach_error(error: StoreError) -> AmqpError {
    match error {
        StoreError::AccessChanged | StoreError::CredentialInvalid | StoreError::Forbidden => {
            AmqpError::unauthorized_access()
        }
        StoreError::TargetNotFound | StoreError::TopicNotFound | StoreError::NamespaceNotFound => {
            AmqpError::not_found()
        }
        StoreError::LeaseLost => AmqpError::not_allowed().text("lease lost"),
        StoreError::DeliveryTooLarge => {
            AmqpError::with_error(LinkError::MessageSizeExceeded.into())
                .text("delivery exceeds the receiver's maximum message size")
        }
        _ => AmqpError::internal_error().text("storage operation failed"),
    }
}
