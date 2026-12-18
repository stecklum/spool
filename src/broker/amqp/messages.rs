use ntex_amqp::{
    codec::{
        Decode, Encode, Message,
        protocol::{Header, MessageId, Section, Transfer, TransferBody},
        types::{Variant, VecStringMap},
    },
    error::AmqpError,
};
use ntex_bytes::Bytes;

const ORDERING_ANNOTATION: &str = "x-opt-spool-ordering-key";
const SCHEDULE_ANNOTATION: &str = "x-opt-spool-scheduled-at";

use crate::broker::{
    delivery::LeasedDelivery,
    message::{
        DEDUPLICATION_PROPERTY, MessageHeaders, MessageMetadata, MessageTtl, NewMessage,
        PublishTarget,
    },
    store::{StoreError, system_time_to_unix_ms},
};

pub(super) fn decode(
    transfer: &Transfer,
    target: PublishTarget,
    sdk: bool,
) -> Result<(NewMessage, Option<uuid::Uuid>), AmqpError> {
    if transfer.message_format().unwrap_or_default() != 0 {
        return Err(unsupported());
    }
    let mut encoded = match transfer.body() {
        Some(TransferBody::Data(bytes)) => bytes.clone(),
        Some(TransferBody::Pages(pages)) => Bytes::from(pages.clone()),
        _ => return Err(unsupported()),
    };
    let mut ttl = None;
    let mut properties = None;
    let mut receipt_id = None;
    let mut ordering_key = None;
    let mut schedule = None;
    let mut application_properties = None;
    let mut payload = None;
    let mut last_section = 0;
    while !encoded.is_empty() {
        let next_section = match Section::decode(&mut encoded)
            .map_err(|_| AmqpError::decode_error())?
        {
            Section::Header(header) => {
                ttl = header.ttl();
                1
            }
            Section::MessageAnnotations(annotations) => {
                if annotations.0.is_empty() {
                    return Err(invalid_metadata());
                }
                for (key, value) in annotations.0 {
                    match (key.as_str(), value) {
                        ("x-opt-spool-receipt-id", Variant::String(id))
                            if sdk && receipt_id.is_none() =>
                        {
                            receipt_id = Some(
                                uuid::Uuid::parse_str(id.as_str())
                                    .map_err(|_| invalid_metadata())?,
                            );
                        }
                        (ORDERING_ANNOTATION, Variant::String(key)) if ordering_key.is_none() => {
                            ordering_key = Some(key.as_str().to_owned());
                        }
                        (SCHEDULE_ANNOTATION, Variant::Long(time)) if schedule.is_none() => {
                            schedule = Some(time);
                        }
                        _ => return Err(invalid_metadata()),
                    }
                }
                2
            }
            Section::Properties(value) => {
                properties = Some(value);
                3
            }
            Section::ApplicationProperties(value) => {
                application_properties = Some(value);
                4
            }
            Section::Data(data) => {
                payload = Some(data);
                5
            }
            _ => return Err(unsupported()),
        };
        if next_section <= last_section {
            return Err(unsupported());
        }
        last_section = next_section;
    }
    let payload: Bytes = payload.ok_or_else(unsupported)?;
    let properties = properties.unwrap_or_default();
    if properties.absolute_expiry_time().is_some() {
        return Err(AmqpError::not_implemented()
            .text("absolute-expiry-time is unsupported; use header.ttl"));
    }
    let subject = match properties.subject() {
        Some(subject) => subject.as_ref(),
        None if matches!(target, PublishTarget::Queue(_)) => "message",
        None => return Err(AmqpError::invalid_field().text("topic publishes require a subject")),
    };
    let content_type = properties
        .content_type()
        .map_or("application/octet-stream", |value| value.as_str());
    let correlation = match properties.correlation_id() {
        Some(MessageId::String(value)) => Some(value.as_str().to_owned()),
        None => None,
        _ => return Err(invalid_metadata()),
    };
    let metadata = metadata(application_properties.unwrap_or_default(), correlation)?;
    let mut message = NewMessage::try_new(
        target,
        subject.parse().map_err(|_| invalid_metadata())?,
        content_type.parse().map_err(|_| invalid_metadata())?,
        bytes::Bytes::copy_from_slice(payload.as_ref()),
        metadata,
    )
    .map_err(|_| invalid_metadata())?;
    if let Some(ttl) = ttl {
        message =
            message.with_ttl(MessageTtl::try_from(u64::from(ttl)).map_err(|_| invalid_metadata())?);
    }
    if let Some(key) = ordering_key {
        message = message
            .with_ordering_key(key)
            .map_err(|_| invalid_metadata())?;
    }
    if let Some(time) = schedule {
        message = message.with_schedule(time);
    }
    Ok((message, receipt_id))
}

fn metadata(
    properties: VecStringMap,
    correlation: Option<String>,
) -> Result<MessageMetadata, AmqpError> {
    let mut headers = Vec::new();
    let mut deduplication = None;
    if properties.0.len() > 33 {
        return Err(invalid_metadata());
    }
    for (name, value) in properties.0 {
        let Variant::String(value) = value else {
            return Err(invalid_metadata());
        };
        if name.as_str() == DEDUPLICATION_PROPERTY {
            if deduplication.replace(value.as_str().to_owned()).is_some() {
                return Err(invalid_metadata());
            }
        } else {
            headers.push((name.as_str().to_owned(), value.as_str().to_owned()));
        }
    }
    MessageMetadata::try_new(
        MessageHeaders::try_from_publish_entries(headers).map_err(|_| invalid_metadata())?,
        correlation,
        deduplication,
    )
    .map_err(|_| invalid_metadata())
}

// Reuse the exact message that passed the negotiated size check. Without
// a limit, leave encoding to the link after commit, off the storage thread.
pub(super) fn prepare(
    item: LeasedDelivery,
    maximum: Option<u32>,
    sdk: bool,
) -> Result<(LeasedDelivery, Option<Message>), StoreError> {
    let Some(limit) = maximum else {
        return Ok((item, None));
    };
    if item.message().message().payload().len() > limit as usize {
        return Err(StoreError::DeliveryTooLarge);
    }
    let encoded = encode(&item, sdk)?;
    if encoded.encoded_size() > limit as usize {
        return Err(StoreError::DeliveryTooLarge);
    }
    Ok((item, Some(encoded)))
}

pub(super) fn encode(item: &LeasedDelivery, sdk: bool) -> Result<Message, StoreError> {
    let stored = item.message();
    let source = stored.message();
    let mut message = Message::with_body(Bytes::copy_from_slice(source.payload()));
    message.set_header(Header {
        durable: true,
        delivery_count: u32::try_from(item.attempt_count().get() - 1).unwrap_or(u32::MAX),
        ..Header::default()
    });
    message.set_properties(|properties| {
        *properties.message_id_mut() = Some(MessageId::Ulong(stored.id().as_u64()));
        *properties.subject_mut() = Some(source.subject().as_str().to_owned().into());
        *properties.content_type_mut() = Some(source.content_type().to_string().into());
        *properties.correlation_id_mut() = source
            .metadata()
            .correlation_id()
            .as_ref()
            .map(|value| MessageId::String(value.clone().into()));
    });
    for (name, value) in source.metadata().headers().values() {
        message.set_app_property(name.clone(), value.clone());
    }
    if let Some(key) = source.ordering_key() {
        message.add_message_annotation(ORDERING_ANNOTATION, key.to_owned());
    }
    if sdk {
        let lease = item.lease();
        message
            .add_message_annotation("x-opt-spool-delivery-id", item.id().as_u64().to_string())
            .add_message_annotation("x-opt-spool-lease-token", lease.token().to_wire_string())
            .add_message_annotation(
                "x-opt-spool-lease-expires",
                system_time_to_unix_ms(lease.expires_at())?,
            )
            .add_message_annotation(
                "x-opt-spool-accepted-at",
                system_time_to_unix_ms(stored.accepted_at())?,
            );
        if let Some(ttl) = source.ttl() {
            message.add_message_annotation("x-opt-spool-ttl-ms", ttl.as_millis());
        }
        if let Some(key) = source.metadata().deduplication_key() {
            message.add_message_annotation("x-opt-spool-deduplication-key", key.clone());
        }
    }
    Ok(message)
}

fn unsupported() -> AmqpError {
    AmqpError::not_implemented().text("expected AMQP message format 0 with one binary Data section")
}

fn invalid_metadata() -> AmqpError {
    AmqpError::invalid_field().text("invalid message metadata or payload")
}

#[cfg(test)]
#[test]
fn ordering_annotation_requires_a_valid_string_on_queues_and_topics() {
    let transfer = |value: Variant| {
        let mut message = Message::with_body(Bytes::from_static(b"body"));
        message.set_properties(|props| *props.subject_mut() = Some("job".into()));
        message.add_message_annotation(ORDERING_ANNOTATION, value);
        let mut bytes = ntex_bytes::BytePages::default();
        message.encode(&mut bytes);
        Transfer::build()
            .body(TransferBody::Data(bytes.freeze()))
            .finish()
    };
    let queue = PublishTarget::Queue("jobs".parse().unwrap());
    let topic = PublishTarget::Topic("jobs".parse().unwrap());
    let wire = transfer(Variant::String("order:42".into()));
    for target in [queue, topic] {
        assert_eq!(
            decode(&wire, target.clone(), false)
                .unwrap()
                .0
                .ordering_key(),
            Some("order:42")
        );
        for invalid in [Variant::Long(42), Variant::String("not valid".into())] {
            assert!(decode(&transfer(invalid), target.clone(), false).is_err());
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn negotiated_limit_applies_to_the_encoded_envelope_before_reservation() {
    use crate::broker::{
        delivery::DeliveryTarget,
        message::EntityName,
        resource::EntityKey,
        security::authorization::ConsumerAccess,
        store::{actor::start_message_store, history::Transport},
    };

    let dir = tempfile::tempdir().unwrap();
    let (store, worker) = start_message_store(dir.path().join("broker.db"))
        .await
        .unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store.create_namespace(ns.clone()).await.unwrap();
    store
        .create_entity(EntityKey::new(ns.clone(), target.clone()))
        .await
        .unwrap();
    let message = NewMessage::try_new(
        target,
        "job".parse().unwrap(),
        "text/plain".parse().unwrap(),
        bytes::Bytes::from_static(b"body"),
        MessageMetadata::try_new(
            MessageHeaders::try_from_entries(Vec::new()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
    .unwrap()
    .with_ordering_key("order:42".into())
    .unwrap();
    store.publish(ns.clone(), message).await.unwrap();
    let receive = |limit| {
        store.receive_checked(
            ConsumerAccess::Trusted,
            ns.clone(),
            DeliveryTarget::Queue("jobs".parse().unwrap()),
            Transport::Amqp,
            move |delivery| prepare(delivery, Some(limit), true),
        )
    };
    // The payload fits exactly, but the SDK annotations and properties do not.
    assert!(matches!(
        receive(4).await,
        Err(StoreError::DeliveryTooLarge)
    ));
    let (item, prepared) = receive(4096).await.unwrap().deliveries.pop().unwrap();
    assert_eq!(item.attempt_count().get(), 1);
    assert_eq!(prepared.unwrap(), encode(&item, true).unwrap());
    for sdk in [false, true] {
        assert!(
            matches!(encode(&item, sdk).unwrap().message_annotation(ORDERING_ANNOTATION),
            Some(Variant::String(key)) if key.as_str() == "order:42")
        );
    }
    drop(store);
    worker.join().await.unwrap();
}
