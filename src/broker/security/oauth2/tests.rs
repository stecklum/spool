use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes},
    http::{Response, StatusCode},
    routing::get,
};
use jsonwebtoken::{EncodingKey, Header, encode};
use serde_json::{Value, json};
use tokio::{sync::Notify, time::timeout};

use crate::test_support::TestServer;

use super::*;

pub(crate) const ISSUER: &str = "https://issuer.example.test";
pub(crate) const AUDIENCE: &str = "spool";
pub(crate) const JWKS: &str = include_str!("fixtures/jwks.json");
pub(crate) const CONFIG: &str = r#"
issuer = "https://issuer.example.test"
audience = "spool"
jwks_url = "https://issuer.example.test/keys"

[[bindings]]
subject = "service-account"
client_id = "worker"
namespace = "demo"
application = "export-worker"

[[bindings]]
subject = "other-account"
client_id = "worker"
namespace = "other"
application = "other-worker"
"#;
const KEY_A: &[u8] = include_bytes!("fixtures/key-a.pem");
const KEY_B: &[u8] = include_bytes!("fixtures/key-b.pem");
const PUBLIC_A: &[u8] = include_bytes!("fixtures/key-a-public.pem");
const PUBLIC_B: &[u8] = include_bytes!("fixtures/key-b-public.pem");

#[test]
fn jwks_provider_validates_the_endpoint_before_fetching_keys() {
    for endpoint in [
        "http://issuer.example.test/keys",
        "https://user@issuer.example.test/keys",
        "https://issuer.example.test/keys#fragment",
        "ftp://127.0.0.1/keys",
    ] {
        assert!(
            matches!(
                JwksProvider::new(Url::parse(endpoint).unwrap()),
                Err(OAuth2Error::KeysUnavailable)
            ),
            "{endpoint}"
        );
    }
    assert!(JwksProvider::new(Url::parse("https://issuer.example.test/keys").unwrap()).is_ok());
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

pub(crate) fn claims(subject: &str, client_id: &str, iat: u64, exp: u64) -> Value {
    json!({"iss": ISSUER, "sub": subject, "aud": AUDIENCE, "client_id": client_id,
           "iat": iat, "exp": exp, "jti": "synthetic-token"})
}

fn header(kid: &str) -> Header {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(kid.into());
    header.typ = Some("at+jwt".into());
    header
}

pub(crate) fn sign(kid: &str, claims: &Value) -> String {
    let pem = match kid {
        "key-a" => KEY_A,
        "key-b" => KEY_B,
        _ => panic!("unknown RSA test fixture"),
    };
    encode(
        &header(kid),
        claims,
        &EncodingKey::from_rsa_pem(pem).unwrap(),
    )
    .unwrap()
}

#[test]
fn oauth2_verifies_signatures_and_rejects_invalid_access_tokens() {
    let encoding = EncodingKey::from_rsa_pem(KEY_A).unwrap();
    let key = DecodingKey::from_rsa_pem(PUBLIC_A).unwrap();
    let second_key = DecodingKey::from_rsa_pem(PUBLIC_B).unwrap();
    let now = unix_now();
    let valid = claims("service-account", "worker", now - 5, now + 300);
    let wire = sign("key-a", &valid);
    let parsed = AccessToken::parse(&wire).unwrap();
    assert_eq!(parsed.kid, "key-a");
    assert_eq!(
        parsed.verify(&key, ISSUER, AUDIENCE).unwrap().sub,
        "service-account"
    );
    assert!(parsed.verify(&second_key, ISSUER, AUDIENCE).is_err());
    let wrong_key = encode(
        &header("key-a"),
        &valid,
        &EncodingKey::from_rsa_pem(KEY_B).unwrap(),
    )
    .unwrap();
    assert!(
        AccessToken::parse(&wrong_key)
            .unwrap()
            .verify(&key, ISSUER, AUDIENCE)
            .is_err()
    );
    let (signed, signature) = wire.rsplit_once('.').unwrap();
    let mut signature = URL_SAFE_NO_PAD.decode(signature).unwrap();
    signature[0] ^= 1;
    let tampered = format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature));
    assert!(
        AccessToken::parse(&tampered)
            .unwrap()
            .verify(&key, ISSUER, AUDIENCE)
            .is_err()
    );

    let mut hs256 = header("key-a");
    hs256.alg = Algorithm::HS256;
    let symmetric_key = EncodingKey::from_secret(&[0x42; 32]).unwrap();
    let symmetric = encode(&hs256, &valid, &symmetric_key).unwrap();
    assert!(AccessToken::parse(&symmetric).is_err());
    let mut bad_header = header("key-a");
    for typ in [None, Some("JWT".into())] {
        bad_header.typ = typ;
        assert!(AccessToken::parse(&encode(&bad_header, &valid, &encoding).unwrap()).is_err());
    }
    bad_header.typ = Some("at+jwt".into());
    bad_header.jku = Some("https://untrusted.example.test/keys".into());
    assert!(AccessToken::parse(&encode(&bad_header, &valid, &encoding).unwrap()).is_err());
    for id in ["".into(), "white space".into(), "é".into(), "k".repeat(129)] {
        assert!(AccessToken::parse(&encode(&header(&id), &valid, &encoding).unwrap()).is_err());
    }
    for malformed in [
        "abc.def.ghi.jkl".into(),
        "abc..ghi".into(),
        "abc.def.ghi=".into(),
        "x".repeat(MAX_TOKEN_BYTES + 1),
    ] {
        assert!(AccessToken::parse(&malformed).is_err());
    }
    let mut oversized = valid.clone();
    oversized["metadata"] = json!("x".repeat(MAX_TOKEN_BYTES));
    let oversized = sign("key-a", &oversized);
    assert!(oversized.len() > MAX_TOKEN_BYTES);
    assert!(AccessToken::parse(&oversized).is_err());

    for (claim, incorrect) in [
        ("iss", json!(format!("{ISSUER}/"))),
        ("aud", json!("other")),
        ("aud", json!([1, AUDIENCE])),
        ("exp", json!(now - 1)),
        ("iat", json!(now + 60)),
        ("nbf", json!(now + 60)),
        ("exp", json!(1.5)),
        ("iat", json!(-1)),
        ("nbf", json!(null)),
        ("sub", json!("")),
        ("client_id", json!("é".repeat(129))),
        ("jti", json!("has\nnewline")),
    ] {
        let mut invalid = valid.clone();
        invalid[claim] = incorrect;
        let token = sign("key-a", &invalid);
        assert!(
            AccessToken::parse(&token)
                .unwrap()
                .verify(&key, ISSUER, AUDIENCE)
                .is_err(),
            "claim {claim}"
        );
    }
    for claim in ["iss", "sub", "aud", "client_id", "exp", "iat", "jti"] {
        let mut incomplete = valid.clone();
        incomplete.as_object_mut().unwrap().remove(claim);
        let token = sign("key-a", &incomplete);
        assert!(
            AccessToken::parse(&token)
                .unwrap()
                .verify(&key, ISSUER, AUDIENCE)
                .is_err(),
            "missing claim {claim}"
        );
    }
    let mut multiple = valid;
    multiple["aud"] = json!(["other", AUDIENCE]);
    let mut alternate_type = header("key-a");
    alternate_type.typ = Some("Application/AT+JWT".into());
    let token = encode(&alternate_type, &multiple, &encoding).unwrap();
    assert!(
        AccessToken::parse(&token)
            .unwrap()
            .verify(&key, ISSUER, AUDIENCE)
            .is_ok()
    );

    for (iat, exp, nbf, at, accepted) in [
        (90, 110, None, 110, false),
        (90, 110, Some(100), 100, true),
        (90, 110, Some(100), 99, false),
        (90, 110, Some(110), 109, false),
        (100, 110, None, 99, false),
        (100, 110, None, 100, true),
        (100, 100, None, 100, false),
        (100, 99, None, 100, false),
        (0, 3600, None, 3599, true),
        (0, 3601, None, 3599, false),
        (0, u64::MAX, None, 100, false),
        (u64::MAX - 10, u64::MAX, None, u64::MAX - 1, true),
        (u64::MAX - 10, u64::MAX, None, u64::MAX, false),
    ] {
        let mut value = claims("service-account", "worker", iat, exp);
        if let Some(nbf) = nbf {
            value["nbf"] = json!(nbf);
        }
        let claims = serde_json::from_value(value).unwrap();
        assert_eq!(
            validate_claims(&claims, at).is_ok(),
            accepted,
            "iat={iat}, exp={exp}, nbf={nbf:?}, now={at}"
        );
    }
}

#[test]
fn oauth2_validates_configuration_and_public_key_sets() {
    use jwks::parse_jwks;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("oauth2.toml");
    let load = |text: &str| {
        std::fs::write(&path, text).unwrap();
        OAuth2Config::load(&path)
    };
    let config = load(&CONFIG.replace(ISSUER, "https://ISSUER.example.test/")).unwrap();
    assert_eq!(config.issuer, "https://ISSUER.example.test/");
    assert_eq!(config.bindings.len(), 2);
    assert!(OAuth2Config::load(std::path::Path::new("")).is_err());
    assert!(OAuth2Config::load(&directory.path().join("missing.toml")).is_err());
    assert!(load("issuer = [").is_err());
    for (valid, invalid) in [
        (ISSUER, "http://issuer.example.test"),
        (
            "https://issuer.example.test/keys",
            "http://issuer.example.test/keys",
        ),
        (
            "https://issuer.example.test/keys",
            "https://user@issuer.example.test/keys",
        ),
        (
            "https://issuer.example.test/keys",
            "https://issuer.example.test/keys#fragment",
        ),
        (
            "issuer = \"https://issuer.example.test\"",
            "issuer = \"https://issuer.example.test?a=b\"",
        ),
        ("other-account", "service-account"),
        ("export-worker", "InvalidName"),
        ("namespace = \"demo\"", "namespace = \"demo..bad\""),
        ("service-account", ""),
        ("service-account", "line\\nfeed"),
    ] {
        assert!(load(&CONFIG.replace(valid, invalid)).is_err());
    }
    assert!(load(&CONFIG.replace("service-account", &"é".repeat(129))).is_err());
    assert!(load(&format!("{CONFIG}\n#{}", "x".repeat(128 * 1024))).is_err());
    let mut many = CONFIG.split("[[bindings]]").next().unwrap().to_owned();
    for index in 0..257 {
        many.push_str(&format!("[[bindings]]\nsubject = \"subject-{index}\"\nclient_id = \"worker\"\nnamespace = \"demo\"\napplication = \"worker\"\n"));
    }
    assert!(load(&many).is_err());

    let fixture: Value = serde_json::from_str(JWKS).unwrap();
    let keys = parse_jwks(JWKS.as_bytes()).unwrap();
    assert_eq!(keys.len(), 2);
    assert!(keys.contains_key("key-a") && keys.contains_key("key-b"));
    let mut duplicate = fixture.clone();
    duplicate["keys"][1]["kid"] = json!("key-a");
    assert!(parse_jwks(duplicate.to_string().as_bytes()).is_err());
    let duplicate_modulus = JWKS.replacen("\"n\":", "\"n\":\"AQAB\",\"n\":", 1);
    assert!(parse_jwks(duplicate_modulus.as_bytes()).is_err());
    for (member, malformed) in [
        ("n", json!("not base64url")),
        ("n", json!(URL_SAFE_NO_PAD.encode([255; 255]))),
        ("n", json!(URL_SAFE_NO_PAD.encode([127; 256]))),
        ("e", json!("Aw")),
        ("use", json!(null)),
        ("key_ops", json!([1])),
        ("d", json!("private")),
        ("kid", json!("white space")),
    ] {
        let mut broken = fixture.clone();
        broken["keys"][0][member] = malformed;
        assert!(parse_jwks(broken.to_string().as_bytes()).is_err());
    }
    for (member, excluded) in [
        ("kty", json!("EC")),
        ("use", json!("enc")),
        ("alg", json!("RS512")),
        ("key_ops", json!(["verify", "sign"])),
    ] {
        let mut filtered = fixture.clone();
        filtered["keys"][0][member] = excluded;
        let keys = parse_jwks(filtered.to_string().as_bytes()).unwrap();
        assert_eq!(keys.len(), 1);
        assert!(keys.contains_key("key-b"));
    }
    let many = json!({"keys": (0..33).map(|i| json!({"kty":"EC", "kid":format!("ec-{i}")})).collect::<Vec<_>>()});
    assert!(parse_jwks(many.to_string().as_bytes()).is_err());
    assert!(parse_jwks(&vec![b' '; 128 * 1024 + 1]).is_err());
}

fn key_set(kids: &[&str]) -> String {
    let fixture: Value = serde_json::from_str(JWKS).unwrap();
    let keys: Vec<_> = fixture["keys"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|key| kids.contains(&key["kid"].as_str().unwrap()))
        .collect();
    json!({"keys": keys}).to_string()
}

#[derive(Clone)]
enum Reply {
    Json(String),
    Error,
    Oversized,
    Redirect,
    Hanging {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
}

struct JwksServer {
    server: TestServer,
    reply: Arc<Mutex<Reply>>,
    calls: Arc<AtomicUsize>,
    redirects: Arc<AtomicUsize>,
}

impl JwksServer {
    async fn start(initial: Reply) -> Self {
        let reply = Arc::new(Mutex::new(initial));
        let calls = Arc::new(AtomicUsize::new(0));
        let redirects = Arc::new(AtomicUsize::new(0));
        let server = TestServer::start(
            Router::new()
                .route(
                    "/deliver",
                    get({
                        let reply = reply.clone();
                        let calls = calls.clone();
                        move || {
                            let reply = reply.lock().unwrap().clone();
                            calls.fetch_add(1, Ordering::SeqCst);
                            async move {
                                match reply {
                                    Reply::Json(text) => Response::new(Body::from(text)),
                                    Reply::Error => Response::builder()
                                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                                        .body(Body::empty())
                                        .unwrap(),
                                    Reply::Redirect => Response::builder()
                                        .status(StatusCode::FOUND)
                                        .header("location", "/redirected")
                                        .body(Body::empty())
                                        .unwrap(),
                                    Reply::Oversized => {
                                        let pieces = [
                                            Ok::<_, Infallible>(Bytes::from(vec![
                                                b' ';
                                                128 * 1024
                                            ])),
                                            Ok(Bytes::from_static(b"x")),
                                        ];
                                        Response::new(Body::from_stream(
                                            futures_util::stream::iter(pieces),
                                        ))
                                    }
                                    Reply::Hanging { entered, release } => {
                                        let pending = futures_util::stream::once(async move {
                                            entered.notify_one();
                                            release.notified().await;
                                            Ok::<_, Infallible>(Bytes::new())
                                        });
                                        Response::new(Body::from_stream(pending))
                                    }
                                }
                            }
                        }
                    }),
                )
                .route(
                    "/redirected",
                    get({
                        let redirects = redirects.clone();
                        move || {
                            redirects.fetch_add(1, Ordering::SeqCst);
                            async { JWKS }
                        }
                    }),
                ),
        )
        .await;
        Self {
            server,
            reply,
            calls,
            redirects,
        }
    }

    fn reply(&self, value: Reply) {
        *self.reply.lock().unwrap() = value;
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn provider(&self) -> JwksProvider {
        JwksProvider::load(self.server.endpoint.clone())
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn target_profiles_require_exact_audience_and_apply_independent_token_lifetimes() {
    let server = JwksServer::start(Reply::Json(key_set(&["key-a"]))).await;
    let data = AccessTokenVerifier::new(
        ISSUER.into(),
        AUDIENCE.into(),
        server.server.endpoint.clone(),
        Duration::from_secs(900),
    )
    .unwrap();
    let admin = AccessTokenVerifier::new(
        ISSUER.into(),
        "spool-ops".into(),
        server.server.endpoint.clone(),
        Duration::from_secs(300),
    )
    .unwrap();
    assert_eq!(server.calls(), 0);

    let now = unix_now();
    let mut valid = claims("service-account", "worker", now - 1, now + 899);
    valid["aud"] = json!([AUDIENCE]);
    let data_token = sign("key-a", &valid);
    assert_eq!(
        data.authenticate(&data_token).await.unwrap(),
        VerifiedAccessToken {
            issuer: ISSUER.into(),
            subject: "service-account".into(),
            client_id: "worker".into(),
            key_id: "key-a".into(),
            expires_at_unix_secs: now + 899,
        }
    );
    assert_eq!(
        admin.authenticate(&data_token).await,
        Err(OAuth2Error::InvalidToken)
    );

    valid["aud"] = json!("spool-ops");
    let admin_token = sign("key-a", &valid);
    assert_eq!(
        admin.authenticate(&admin_token).await,
        Err(OAuth2Error::InvalidToken)
    );
    valid["exp"] = json!(now + 299);
    let admin_token = sign("key-a", &valid);
    assert!(admin.authenticate(&admin_token).await.is_ok());
    assert_eq!(
        data.authenticate(&admin_token).await,
        Err(OAuth2Error::InvalidToken)
    );

    valid["aud"] = json!([AUDIENCE, "spool-ops"]);
    let multiple_audiences = sign("key-a", &valid);
    for verifier in [&data, &admin] {
        assert_eq!(
            verifier.authenticate(&multiple_audiences).await,
            Err(OAuth2Error::InvalidToken)
        );
    }

    valid["aud"] = json!(AUDIENCE);
    valid["cnf"] = json!({ "jkt": "synthetic-thumbprint" });
    assert_eq!(
        data.authenticate(&sign("key-a", &valid)).await,
        Err(OAuth2Error::InvalidToken)
    );
    server.server.shutdown().await;
}

#[tokio::test]
async fn target_verifier_starts_during_jwks_outage_then_recovers_on_demand() {
    let server = JwksServer::start(Reply::Error).await;
    let verifier = AccessTokenVerifier::new(
        ISSUER.into(),
        AUDIENCE.into(),
        server.server.endpoint.clone(),
        Duration::from_secs(900),
    )
    .unwrap();
    assert_eq!(server.calls(), 0);
    let now = unix_now();
    let token = sign(
        "key-a",
        &claims("service-account", "worker", now - 1, now + 299),
    );
    assert_eq!(
        verifier.authenticate(&token).await,
        Err(OAuth2Error::KeysUnavailable)
    );
    server.reply(Reply::Json(key_set(&["key-a"])));
    verifier.jwks.age_for_test(jwks::REFRESH_INTERVAL).await;
    assert!(verifier.authenticate(&token).await.is_ok());
    server.reply(Reply::Error);
    verifier.jwks.age_for_test(jwks::CACHE_TTL).await;
    assert_eq!(
        verifier.authenticate(&token).await,
        Err(OAuth2Error::KeysUnavailable)
    );
    assert_eq!(server.calls(), 3);
    server.server.shutdown().await;
}

#[tokio::test]
async fn jwks_cache_coalesces_concurrent_refresh_requests() {
    let server = JwksServer::start(Reply::Json(key_set(&["key-a"]))).await;
    let provider = server.provider().await;
    assert_eq!(server.calls(), 1);
    assert!(provider.key_for("key-a").await.is_ok());
    assert!(matches!(
        provider.key_for("missing-a").await,
        Err(OAuth2Error::InvalidToken)
    ));
    assert_eq!(server.calls(), 1);
    provider.age_for_test(jwks::REFRESH_INTERVAL).await;
    server.reply(Reply::Json(key_set(&["key-a", "key-b"])));
    let (one, two, missing_a, missing_b) = tokio::join!(
        provider.key_for("key-b"),
        provider.key_for("key-b"),
        provider.key_for("missing-a"),
        provider.key_for("missing-b")
    );
    assert!(Arc::ptr_eq(&one.unwrap(), &two.unwrap()));
    assert!(matches!(missing_a, Err(OAuth2Error::InvalidToken)));
    assert!(matches!(missing_b, Err(OAuth2Error::InvalidToken)));
    assert_eq!(server.calls(), 2);
    server.server.shutdown().await;
}

#[tokio::test]
async fn jwks_cache_handles_rotation_and_removes_retired_keys() {
    let server = JwksServer::start(Reply::Json(key_set(&["key-a"]))).await;
    let verifier = OAuth2Verifier::load(OAuth2Config::for_loopback_test(
        CONFIG,
        server.server.endpoint.clone(),
    ))
    .await
    .unwrap();
    let now = unix_now();
    let claims = claims("service-account", "worker", now - 5, now + 300);
    let a = sign("key-a", &claims);
    let b = sign("key-b", &claims);
    assert!(verifier.authenticate(&a).await.is_ok());
    assert_eq!(
        verifier.authenticate(&b).await,
        Err(OAuth2Error::InvalidToken)
    );
    verifier.age_keys_for_test(jwks::REFRESH_INTERVAL).await;
    server.reply(Reply::Json(key_set(&["key-a", "key-b"])));
    assert!(verifier.authenticate(&b).await.is_ok());
    assert!(verifier.authenticate(&a).await.is_ok());
    assert_eq!(server.calls(), 2);

    verifier.age_keys_for_test(jwks::CACHE_TTL).await;
    server.reply(Reply::Json(key_set(&["key-b"])));
    assert_eq!(
        verifier.authenticate(&a).await,
        Err(OAuth2Error::InvalidToken)
    );
    assert!(verifier.authenticate(&b).await.is_ok());
    assert_eq!(server.calls(), 3);

    verifier.age_keys_for_test(jwks::CACHE_TTL).await;
    server.reply(Reply::Json(key_set(&[])));
    assert_eq!(
        verifier.authenticate(&b).await,
        Err(OAuth2Error::InvalidToken)
    );
    assert_eq!(
        verifier.authenticate(&a).await,
        Err(OAuth2Error::InvalidToken)
    );
    assert_eq!(server.calls(), 4);
    assert!(matches!(
        JwksProvider::load(server.server.endpoint.clone()).await,
        Err(OAuth2Error::KeysUnavailable)
    ));
    server.server.shutdown().await;
}

#[tokio::test]
async fn jwks_cache_fails_closed_after_expiry_or_cancelled_refresh() {
    let server = JwksServer::start(Reply::Json(key_set(&["key-a"]))).await;
    let provider = Arc::new(server.provider().await);
    let original = provider.key_for("key-a").await.unwrap();
    for (index, reply) in [
        Reply::Error,
        Reply::Json("broken json".into()),
        Reply::Oversized,
        Reply::Redirect,
    ]
    .into_iter()
    .enumerate()
    {
        provider.age_for_test(jwks::REFRESH_INTERVAL).await;
        server.reply(reply);
        assert!(matches!(
            provider.key_for("missing").await,
            Err(OAuth2Error::KeysUnavailable)
        ));
        assert!(matches!(
            provider.key_for("another").await,
            Err(OAuth2Error::KeysUnavailable)
        ));
        assert!(Arc::ptr_eq(
            &original,
            &provider.key_for("key-a").await.unwrap()
        ));
        assert_eq!(server.calls(), index + 2);
    }
    assert_eq!(server.redirects.load(Ordering::SeqCst), 0);

    provider.age_for_test(jwks::REFRESH_INTERVAL).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    server.reply(Reply::Hanging {
        entered: entered.clone(),
        release: release.clone(),
    });
    let (result, _) = tokio::join!(
        provider.key_for("missing"),
        timeout(Duration::from_secs(2), entered.notified())
    );
    assert!(matches!(result, Err(OAuth2Error::KeysUnavailable)));
    assert_eq!(server.calls(), 6);
    release.notify_one();
    assert!(provider.key_for("key-a").await.is_ok());

    provider.age_for_test(jwks::REFRESH_INTERVAL).await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    server.reply(Reply::Hanging {
        entered: entered.clone(),
        release: release.clone(),
    });
    let task = tokio::spawn({
        let provider = provider.clone();
        async move { provider.key_for("cancelled").await }
    });
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    release.notify_one();
    assert!(provider.key_for("key-a").await.is_ok());
    assert!(matches!(
        provider.key_for("another").await,
        Err(OAuth2Error::KeysUnavailable)
    ));
    assert_eq!(server.calls(), 7);

    provider.age_for_test(jwks::CACHE_TTL).await;
    server.reply(Reply::Error);
    assert!(matches!(
        provider.key_for("key-a").await,
        Err(OAuth2Error::KeysUnavailable)
    ));
    assert!(matches!(
        provider.key_for("key-a").await,
        Err(OAuth2Error::KeysUnavailable)
    ));
    assert_eq!(server.calls(), 8);
    server.server.shutdown().await;
}
