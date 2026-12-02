use super::*;

#[test]
fn api_key_generation_and_wire_roundtrip_are_validated() {
    let key = ApiKey::generate().unwrap();
    let second = ApiKey::generate().unwrap();
    let wire = key.to_wire_string();
    assert_eq!(wire.len(), 75);
    assert!(wire.is_ascii());
    let mut parts = wire.split('.');
    assert_eq!(parts.next(), Some("spool_k1"));
    let encoded_id = parts.next().unwrap();
    let encoded_secret = parts.next().unwrap();
    assert_eq!(encoded_id.len(), 22);
    assert_eq!(encoded_secret.len(), 43);
    assert!(parts.next().is_none());
    assert_eq!(encoded_id, key.id().to_wire_string());
    assert_eq!(ApiKeyId::try_from_wire(encoded_id).unwrap(), key.id());

    let parsed = ApiKey::try_from_wire(&wire).unwrap();
    assert_eq!(parsed.id(), key.id());
    assert!(parsed.digest().matches(&key.digest()));
    assert!(parsed.to_wire_string() == wire);
    assert_ne!(key.id(), second.id());
    assert!(!key.digest().matches(&second.digest()));
    assert!(wire != second.to_wire_string());

    // SHA-256 of the 32 bytes 0x00 through 0x1f, verified independently with shasum.
    const ID: &str = "AAAAAAAAAAAAAAAAAAAAAA";
    const SECRET: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
    let known = ApiKey::try_from_wire(&format!("spool_k1.{ID}.{SECRET}")).unwrap();
    let expected = [
        0x63, 0x0d, 0xcd, 0x29, 0x66, 0xc4, 0x33, 0x66, 0x91, 0x12, 0x54, 0x48, 0xbb, 0xb2, 0x5b,
        0x4f, 0xf4, 0x12, 0xa4, 0x9c, 0x73, 0x2d, 0xb2, 0xc8, 0xab, 0xc1, 0xb8, 0x58, 0x1b, 0xd7,
        0x10, 0xdd,
    ];
    assert!(known.digest().as_bytes() == &expected);
    let tampered = ApiKey::try_from_wire(&format!("spool_k1.{ID}.B{}", &SECRET[1..])).unwrap();
    assert_eq!(known.id(), tampered.id());
    assert!(!known.digest().matches(&tampered.digest()));

    let short_id = &ID[..21];
    let short_secret = &SECRET[..42];
    for invalid in [
        format!("spool_k2.{ID}.{SECRET}"),
        format!("spool_k1.{ID}.{short_secret}"),
        format!("spool_k1.{ID}.{SECRET}."),
        format!("spool_k1.{ID}..{short_secret}"),
        format!("spool_k1.{short_id}.A{SECRET}"),
        format!("spool_k1.{ID}A.{short_secret}"),
        format!("spool_k1.{short_id}=.{SECRET}"),
        format!("spool_k1.{ID}.{short_secret}="),
        format!("spool_k1.+{}.{SECRET}", &ID[1..]),
        format!("spool_k1.{ID}./{}", &SECRET[1..]),
        format!("spool_k1.{short_id}B.{SECRET}"),
        format!("spool_k1.{ID}.{short_secret}9"),
    ] {
        assert!(ApiKey::try_from_wire(&invalid).is_err());
    }
    assert!(ApiKeyId::try_from_wire(&format!("{short_id}B")).is_err());

    assert_eq!(format!("{:?}", key.secret), "ApiKeySecret([REDACTED])");
    assert_eq!(format!("{:?}", key.digest()), "SecretDigest([REDACTED])");
    let issued = IssuedApiKey {
        info: ApiKeyInfo {
            id: key.id(),
            namespace: "demo".parse().unwrap(),
            application: "export-worker".parse().unwrap(),
            created_at: SystemTime::UNIX_EPOCH,
            revoked_at: None,
            expires_at: None,
        },
        credential: key,
    };
    let debug = format!("{issued:?}");
    assert!(debug.contains("ApiKeySecret([REDACTED])"));
    assert!(!debug.contains(encoded_secret));
    assert!(!debug.contains(&wire));
}
