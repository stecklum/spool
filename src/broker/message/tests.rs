use bytes::Bytes;

use super::*;

// Build valid fixtures directly so each test exercises only its named validation.
pub(in crate::broker) fn entity_name(value: &str) -> EntityName {
    EntityName(value.to_owned())
}

fn new_message(payload: Bytes) -> Result<NewMessage, MessageError> {
    NewMessage::try_new(
        PublishTarget::Queue(entity_name("quantabudget.exports")),
        MessageSubject("export.requested".to_owned()),
        "application/json; charset=utf-8".parse().unwrap(),
        payload,
        MessageMetadata::try_new(
            MessageHeaders::try_from_entries(Vec::new()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
}

pub(in crate::broker) fn stored_message() -> (StoredMessage, MessageId) {
    let message = StoredMessage::new(
        MessageId::try_from(42).unwrap(),
        SystemTime::UNIX_EPOCH,
        new_message(Bytes::new()).unwrap(),
    );
    let id = message.id;
    (message, id)
}

#[test]
fn message_id_rejects_zero() {
    assert!(matches!(
        MessageId::try_from(0),
        Err(MessageError::InvalidMessageId)
    ));
}

#[test]
fn message_id_accepts_42() {
    assert_eq!(MessageId::try_from(42).unwrap().0.get(), 42);
}

#[test]
fn queue_name_accepts_lowercase_name() {
    assert!("quantabudget.exports".parse::<EntityName>().is_ok());
}

#[test]
fn queue_name_accepts_single_lowercase_character() {
    assert!("a".parse::<EntityName>().is_ok());
}

#[test]
fn queue_name_accepts_64_byte_lenth() {
    assert!("a".repeat(64).parse::<EntityName>().is_ok());
}

#[test]
fn queue_name_rejects_65_byte_lenth() {
    assert!(matches!(
        "a".repeat(65).parse::<EntityName>(),
        Err(MessageError::InvalidEntityName)
    ));
}

#[test]
fn queue_name_rejects_uppercase_name() {
    assert!(matches!(
        "Quantabudget.exports".parse::<EntityName>(),
        Err(MessageError::InvalidEntityName)
    ));
}

#[test]
fn queue_name_rejects_empty_value() {
    assert!(matches!(
        "".parse::<EntityName>(),
        Err(MessageError::InvalidEntityName)
    ));
}

#[test]
fn queue_name_rejects_empty_trailing_segment() {
    assert!(matches!(
        "billing.".parse::<EntityName>(),
        Err(MessageError::InvalidEntityName)
    ));
}

#[test]
fn queue_name_rejects_empty_segment() {
    assert!(matches!(
        "billing..jobs".parse::<EntityName>(),
        Err(MessageError::InvalidEntityName)
    ));
}

#[test]
fn subject_accepts_nonempty_segments() {
    assert!("billing.jobs".parse::<MessageSubject>().is_ok());
}

#[test]
fn subject_rejects_empty_segment() {
    assert!(matches!(
        "billing..jobs".parse::<MessageSubject>(),
        Err(MessageError::InvalidSubject)
    ));
}

#[test]
fn subject_rejects_empty_trailing_segment() {
    assert!(matches!(
        "billing.".parse::<MessageSubject>(),
        Err(MessageError::InvalidSubject)
    ));
}

#[test]
fn message_accepts_empty_payload() {
    let message = new_message(Bytes::new()).unwrap();

    assert!(message.payload().is_empty());
}

#[test]
fn message_accepts_payload_at_limit() {
    let payload = Bytes::from(vec![0_u8; MAX_PAYLOAD_BYTES]);
    let message = new_message(payload).unwrap();

    assert_eq!(message.payload().len(), 262_144);
}

#[test]
fn message_rejects_payload_above_limit() {
    let payload = Bytes::from(vec![0_u8; MAX_PAYLOAD_BYTES + 1]);

    assert!(matches!(
        new_message(payload),
        Err(MessageError::PayloadTooLarge {
            actual: 262_145,
            maximum: 262_144,
        })
    ));
}

#[test]
fn headers_accept_two_valid_entries() {
    let headers = MessageHeaders::try_from_entries(vec![
        ("tenant-id".to_owned(), "tenant-42".to_owned()),
        ("request-id".to_owned(), "request-7".to_owned()),
    ])
    .unwrap();

    assert_eq!(headers.values.len(), 2);
}

#[test]
fn headers_reject_duplicate_names() {
    let result = MessageHeaders::try_from_entries(vec![
        ("tenant-id".to_owned(), "tenant-42".to_owned()),
        ("tenant-id".to_owned(), "tenant-43".to_owned()),
    ]);

    assert!(matches!(result, Err(MessageError::DuplicateHeader)));
}

#[test]
fn headers_reject_name_with_space() {
    let result =
        MessageHeaders::try_from_entries(vec![("tenant id".to_owned(), "tenant-42".to_owned())]);

    assert!(matches!(result, Err(MessageError::InvalidHeaderName)));
}

#[test]
fn headers_reject_value_with_newline() {
    let result = MessageHeaders::try_from_entries(vec![(
        "tenant-id".to_owned(),
        "tenant-42\nother-value".to_owned(),
    )]);

    assert!(matches!(result, Err(MessageError::InvalidHeaderValue)));
}

#[test]
fn headers_reject_more_than_32_entries() {
    let entries = (0..33)
        .map(|index| (format!("x-{index}"), index.to_string()))
        .collect();

    assert!(matches!(
        MessageHeaders::try_from_entries(entries),
        Err(MessageError::TooManyHeaders)
    ));
}

#[test]
fn headers_reject_total_size_above_8_kib() {
    let entries = (0..9)
        .map(|index| (format!("x-{index}"), format!("{index}{}", "v".repeat(1023))))
        .collect();

    assert!(matches!(
        MessageHeaders::try_from_entries(entries),
        Err(MessageError::HeadersTooLarge)
    ));
}

#[test]
fn metadata_rejects_deduplication_key_with_space() {
    let headers = MessageHeaders::try_from_entries(Vec::new()).unwrap();
    let result = MessageMetadata::try_new(headers, None, Some("export 42".to_owned()));

    assert!(matches!(result, Err(MessageError::InvalidDeduplicationKey)));
}

#[test]
fn metadata_rejects_empty_deduplication_key() {
    let headers = MessageHeaders::try_from_entries(Vec::new()).unwrap();
    let result = MessageMetadata::try_new(headers, None, Some("".to_owned()));

    assert!(matches!(result, Err(MessageError::InvalidDeduplicationKey)));
}

#[test]
fn metadata_rejects_deduplication_key_above_128_bytes() {
    let headers = MessageHeaders::try_from_entries(Vec::new()).unwrap();
    let result = MessageMetadata::try_new(headers, None, Some("a".repeat(129)));

    assert!(matches!(result, Err(MessageError::InvalidDeduplicationKey)));
}

#[test]
fn message_preserves_parsed_content_type() {
    let message = new_message(Bytes::new()).unwrap();
    let expected: mime::Mime = "application/json; charset=utf-8".parse().unwrap();

    assert_eq!(message.content_type(), &expected);
}
