//! The Web Push wire format: what turns a payload and a subscription into
//! the encrypted body and headers `send` posts.
//!
//! No cryptographic primitive is written here. The `aes128gcm` body
//! (RFC 8291 over RFC 8188) is Mozilla's `ece` crate, and the ES256
//! signature is OpenSSL's ECDSA (`vapid_key`). What this module adds is the
//! encoding around them: the JWT of the `vapid` scheme (RFC 8292) and the
//! payload limit.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Serialize;

use crate::vapid_key::VapidKey;

/// The largest payload sent, in bytes before encryption. A push service must
/// accept a body of 4096 bytes and may answer 413 above that (RFC 8030
/// §7.2). 3052 is the limit the notifier has always had; padded and
/// encrypted ([`encrypt`]) it is a body of 3174.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 3052;

/// How long a VAPID token is valid. RFC 8292 §2 allows at most 24 hours; 12
/// leaves room for a clock that is wrong on either side.
const VAPID_TOKEN_LIFETIME: chrono::Duration = chrono::Duration::hours(12);

/// The `Urgency` header (RFC 8030 §5.3). Only the two levels
/// `push_queue::Delivered::push_class` uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Urgency {
    Normal,
    High,
}

impl Urgency {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Why a push could not be built. No variant carries the endpoint, a
/// subscription key or the payload, so all of them are safe to log.
#[derive(Debug)]
pub(crate) enum BuildError {
    /// The endpoint is not an absolute `http`/`https` URL.
    InvalidEndpoint,
    /// The subscription's `p256dh` or `auth` is not in the Push API's format.
    SubscriptionKeys,
    PayloadTooLarge {
        bytes: usize,
    },
    Encrypt(ece::Error),
    Claims(serde_json::Error),
    Sign(openssl::error::ErrorStack),
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidEndpoint => f.write_str("the endpoint is not an http(s) URL"),
            Self::SubscriptionKeys => {
                f.write_str("the subscription's keys are not in the expected format")
            }
            Self::PayloadTooLarge { bytes } => write!(
                f,
                "the payload is {bytes} bytes, over the limit of {MAX_PAYLOAD_BYTES}"
            ),
            Self::Encrypt(err) => write!(f, "encrypting the payload failed: {err}"),
            Self::Claims(err) => write!(f, "serializing the VAPID claims failed: {err}"),
            Self::Sign(err) => write!(f, "signing the VAPID token failed: {err}"),
        }
    }
}

impl std::error::Error for BuildError {}

/// Encrypts `payload` for one subscription (`Content-Encoding: aes128gcm`).
/// `ece` pads it to a multiple of 128 bytes first, so the push service sees
/// only roughly how long it was.
/// Every call makes a new ephemeral key and salt, so no two bodies share a
/// key, including the attempts of one send.
pub(crate) fn encrypt(p256dh: &str, auth: &str, payload: &[u8]) -> Result<Vec<u8>, BuildError> {
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(BuildError::PayloadTooLarge {
            bytes: payload.len(),
        });
    }
    let decode = |key: &str| {
        URL_SAFE_NO_PAD
            .decode(key)
            .map_err(|_| BuildError::SubscriptionKeys)
    };
    let (point, secret) = (decode(p256dh)?, decode(auth)?);
    // An uncompressed P-256 point (RFC 8291 §3.1) and a 16-byte secret
    // (§3.2), checked here rather than left to `ece`.
    if point.len() != 65 || point[0] != 0x04 || secret.len() != 16 {
        return Err(BuildError::SubscriptionKeys);
    }
    ece::encrypt(&point, &secret, payload).map_err(BuildError::Encrypt)
}

/// The claims of a VAPID token (RFC 8292 §2). No `iat` or `nbf`: it needs
/// neither, and a push service whose clock is behind ours could refuse a
/// token that starts now.
#[derive(Serialize)]
struct Claims<'a> {
    exp: i64,
    sub: &'a str,
    aud: &'a str,
}

/// Whether `subject` is a contact RFC 8292 §2.1 allows as `sub`: a `mailto:`
/// address or an `https:` URL.
pub(crate) fn is_contact(subject: &str) -> bool {
    url::Url::parse(subject).is_ok_and(|url| match url.scheme() {
        "mailto" => url.path().contains('@'),
        "https" => url.host().is_some(),
        _ => false,
    })
}

/// The `Authorization` header's value for a push to `endpoint` (RFC 8292
/// §3): `vapid t=<JWT>, k=<public key>`. A bearer credential for that push
/// service until it expires, so never log it.
pub(crate) fn vapid_authorization(
    key: &VapidKey,
    endpoint: &url::Url,
    subject: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<String, BuildError> {
    let origin = endpoint.origin();
    // Every other scheme's origin is opaque, and serializes as "null".
    if !origin.is_tuple() {
        return Err(BuildError::InvalidEndpoint);
    }
    let claims = serde_json::to_vec(&Claims {
        exp: (now + VAPID_TOKEN_LIFETIME).timestamp(),
        sub: subject,
        aud: &origin.ascii_serialization(),
    })
    .map_err(BuildError::Claims)?;
    let mut token = URL_SAFE_NO_PAD.encode(r#"{"alg":"ES256","typ":"JWT"}"#);
    token.push('.');
    URL_SAFE_NO_PAD.encode_string(claims, &mut token);
    let signature = key.sign_es256(token.as_bytes()).map_err(BuildError::Sign)?;
    token.push('.');
    URL_SAFE_NO_PAD.encode_string(signature, &mut token);
    Ok(format!(
        "vapid t={token}, k={}",
        URL_SAFE_NO_PAD.encode(key.public_key())
    ))
}

/// A push service and a browser, for tests: decrypts what `send` posts and
/// verifies its VAPID token. All of it is AWS-LC (`aws-lc-rs`, a
/// dev-dependency), which shares no code with the `ece` and OpenSSL the
/// notifier sends with, so a mistake in those can't cancel itself out here.
/// [`tests`] checks the receiver itself against the RFCs' own vectors.
#[cfg(test)]
pub(crate) mod receiver {
    use aws_lc_rs::{aead, agreement, hkdf, signature};

    use super::*;

    /// RFC 8291 Appendix A's user agent: a complete, published key pair and
    /// authentication secret, so no test needs a key of its own.
    pub(crate) const P256DH: &str =
        "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4";
    pub(crate) const AUTH: &str = "BTBZMqHH6r4Tts7J_aSIgg";
    const PRIVATE_KEY: &str = "q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94";

    pub(crate) fn unbase64(value: &str) -> Vec<u8> {
        URL_SAFE_NO_PAD.decode(value).expect("base64url")
    }

    /// [`P256DH`] in SEC1's other encoding of a point: a valid one, but not
    /// the one the Push API gives.
    pub(crate) fn other_encoding() -> String {
        let point = unbase64(P256DH);
        let mut other = vec![2 + (point[64] & 1)];
        other.extend_from_slice(&point[1..33]);
        URL_SAFE_NO_PAD.encode(other)
    }

    struct Length(usize);

    impl hkdf::KeyType for Length {
        fn len(&self) -> usize {
            self.0
        }
    }

    fn derive(salt: &[u8], ikm: &[u8], info: &[u8], length: usize) -> Vec<u8> {
        let mut out = vec![0; length];
        hkdf::Salt::new(hkdf::HKDF_SHA256, salt)
            .extract(ikm)
            .expand(&[info], Length(length))
            .and_then(|okm| okm.fill(&mut out))
            .expect("HKDF");
        out
    }

    /// The fields of an `aes128gcm` body's header (RFC 8188 §2.1).
    pub(crate) struct Header<'a> {
        pub salt: &'a [u8],
        pub record_size: usize,
        pub key_id: &'a [u8],
        pub records: &'a [u8],
    }

    pub(crate) fn header(body: &[u8]) -> Header<'_> {
        let key_id_end = 21 + usize::from(body[20]);
        Header {
            salt: &body[..16],
            record_size: u32::from_be_bytes(body[16..20].try_into().expect("4 bytes")) as usize,
            key_id: &body[21..key_id_end],
            records: &body[key_id_end..],
        }
    }

    /// Decrypts an RFC 8188 `aes128gcm` body, returning the content and the
    /// number of padding octets after the delimiters.
    pub(crate) fn decrypt_content(ikm: &[u8], body: &[u8]) -> (Vec<u8>, usize) {
        let header = header(body);
        let cek = derive(header.salt, ikm, b"Content-Encoding: aes128gcm\0", 16);
        let nonce = derive(header.salt, ikm, b"Content-Encoding: nonce\0", 12);
        let key = aead::LessSafeKey::new(
            aead::UnboundKey::new(&aead::AES_128_GCM, &cek).expect("a 16-byte key"),
        );
        let records: Vec<&[u8]> = header.records.chunks(header.record_size).collect();
        let (mut content, mut padding) = (Vec::new(), 0);
        for (sequence, record) in records.iter().enumerate() {
            let mut iv: [u8; 12] = nonce.clone().try_into().expect("12 bytes");
            for (byte, counter) in iv[4..].iter_mut().zip((sequence as u64).to_be_bytes()) {
                *byte ^= counter;
            }
            let mut record = record.to_vec();
            let plain = key
                .open_in_place(
                    aead::Nonce::assume_unique_for_key(iv),
                    aead::Aad::empty(),
                    &mut record,
                )
                .expect("the record authenticates");
            let delimiter = plain
                .iter()
                .rposition(|byte| *byte != 0)
                .expect("a padding delimiter");
            let last = sequence + 1 == records.len();
            assert_eq!(plain[delimiter], if last { 2 } else { 1 });
            padding += plain.len() - delimiter - 1;
            content.extend_from_slice(&plain[..delimiter]);
        }
        (content, padding)
    }

    /// Decrypts a push body as the browser holding [`P256DH`] and [`AUTH`]
    /// does (RFC 8291 §3.4).
    pub(crate) fn decrypt_push(body: &[u8]) -> Vec<u8> {
        let sender = header(body).key_id;
        assert_eq!(sender.len(), 65, "the key id is the sender's public key");
        let private =
            agreement::PrivateKey::from_private_key(&agreement::ECDH_P256, &unbase64(PRIVATE_KEY))
                .expect("the RFC's private key");
        let mut info = b"WebPush: info\0".to_vec();
        info.extend(unbase64(P256DH));
        info.extend_from_slice(sender);
        let ikm = agreement::agree(
            &private,
            agreement::UnparsedPublicKey::new(&agreement::ECDH_P256, sender),
            "the sender's key is not a P-256 point",
            |secret| Ok(derive(&unbase64(AUTH), secret, &info, 32)),
        )
        .expect("ECDH");
        decrypt_content(&ikm, body).0
    }

    /// Checks an `Authorization` header as a push service does: the scheme,
    /// that `k` is `public_key`, and the token's ES256 signature. Returns
    /// the claims.
    pub(crate) fn verify_vapid(authorization: &str, public_key: &[u8]) -> serde_json::Value {
        let (token, key) = authorization
            .strip_prefix("vapid t=")
            .and_then(|rest| rest.split_once(", k="))
            .expect("vapid t=<token>, k=<key>");
        assert_eq!(unbase64(key), public_key);
        let (signed, signature) = token.rsplit_once('.').expect("a JWT");
        signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, public_key)
            .verify(signed.as_bytes(), &unbase64(signature))
            .expect("the token's signature verifies");
        let (header, claims) = signed.split_once('.').expect("a JWT");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&unbase64(header)).expect("JSON"),
            serde_json::json!({"alg": "ES256", "typ": "JWT"})
        );
        serde_json::from_slice(&unbase64(claims)).expect("JSON")
    }
}

#[cfg(test)]
mod tests {
    use super::receiver::{decrypt_content, decrypt_push, header, unbase64, verify_vapid};
    use super::*;
    use crate::send::tests::test_vapid_key;

    /// RFC 8291 §5's message, the whole body of its example request.
    const RFC_8291_BODY: &str = "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27ml\
        mlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPT\
        pK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN";

    const WATERMELON: &[u8] = b"When I grow up, I want to be a watermelon";

    /// RFC 8291 Appendix A: the test receiver decrypts the published
    /// message, and so does `ece`.
    #[test]
    fn rfc_8291_appendix_a_decrypts() {
        let body = unbase64(RFC_8291_BODY);
        assert_eq!(decrypt_push(&body), WATERMELON);
        let key = ece::EcKeyComponents::new(
            unbase64("q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94"),
            unbase64(receiver::P256DH),
        );
        assert_eq!(
            ece::decrypt(&key, &unbase64(receiver::AUTH), &body).unwrap(),
            WATERMELON
        );
    }

    /// RFC 8188 §3.1 (one record, no padding) and §3.2 (two records, one
    /// octet of padding).
    #[test]
    fn rfc_8188_examples_decrypt() {
        for (ikm, body, padding) in [
            (
                "yqdlZ-tYemfogSmv7Ws5PQ",
                "I1BsxtFttlv3u_Oo94xnmwAAEAAA-NAVub2qFgBEuQKRapoZu-IxkIva3MEB1PD-ly8Thjg",
                0,
            ),
            (
                "BO3ZVPxUlnLORbVGMpbT1Q",
                "uNCkWiNYzKTnBN9ji3-qWAAAABkCYTHOG8chz_gnvgOqdGYovxyjuqRyJFjEDyoF\
                 1Fvkj6hQPdPHI51OEUKEpgz3SsLWIqS_uA",
                1,
            ),
        ] {
            assert_eq!(
                decrypt_content(&unbase64(ikm), &unbase64(body)),
                (b"I am the walrus".to_vec(), padding)
            );
        }
    }

    /// What we encrypt, an independent receiver decrypts, in the shape
    /// RFC 8291 §4 requires: one record of size 4096, the ephemeral public
    /// key as the key id. The payload is padded to a multiple of 128 bytes, as
    /// it always was.
    #[test]
    fn our_messages_decrypt_and_have_the_required_shape() {
        for (length, body_length) in [(1, 230), (127, 230), (128, 358), (3052, 3174)] {
            let payload = vec![b'a'; length];
            let body = encrypt(receiver::P256DH, receiver::AUTH, &payload).unwrap();
            assert_eq!(decrypt_push(&body), payload);
            assert_eq!(header(&body).record_size, 4096);
            assert_eq!(header(&body).key_id.len(), 65);
            // 86 of header, the padded payload, 16 of tag.
            assert_eq!(body.len(), body_length, "{length}");
        }
    }

    /// Two bodies never share a salt or an ephemeral key.
    #[test]
    fn every_encryption_has_its_own_salt_and_key() {
        let bodies =
            [(); 2].map(|()| encrypt(receiver::P256DH, receiver::AUTH, WATERMELON).unwrap());
        assert_ne!(header(&bodies[0]).salt, header(&bodies[1]).salt);
        assert_ne!(header(&bodies[0]).key_id, header(&bodies[1]).key_id);
    }

    #[test]
    fn a_payload_over_the_limit_is_refused() {
        assert!(encrypt(receiver::P256DH, receiver::AUTH, &[b'a'; MAX_PAYLOAD_BYTES]).is_ok());
        let err = encrypt(
            receiver::P256DH,
            receiver::AUTH,
            &[b'a'; MAX_PAYLOAD_BYTES + 1],
        )
        .expect_err("one byte over");
        assert!(matches!(err, BuildError::PayloadTooLarge { bytes: 3053 }));
    }

    #[test]
    fn subscription_keys_are_checked_without_echoing_them() {
        let point = unbase64(receiver::P256DH);
        let short = receiver::other_encoding();
        let long = URL_SAFE_NO_PAD.encode([point.as_slice(), &[0]].concat());
        let mut other_prefix = point.clone();
        other_prefix[0] = 0x06 + (point[64] & 1);
        let other_prefix = URL_SAFE_NO_PAD.encode(other_prefix);
        for p256dh in [&short, &long, &other_prefix] {
            assert!(matches!(
                encrypt(p256dh, receiver::AUTH, WATERMELON),
                Err(BuildError::SubscriptionKeys)
            ));
        }

        let not_a_point = URL_SAFE_NO_PAD.encode([4_u8; 65]);
        let short_auth = URL_SAFE_NO_PAD.encode([7_u8; 15]);
        for (p256dh, auth) in [
            ("not base64!", receiver::AUTH),
            (not_a_point.as_str(), receiver::AUTH),
            ("", receiver::AUTH),
            (receiver::P256DH, short_auth.as_str()),
            (receiver::P256DH, "not base64!"),
        ] {
            let err = encrypt(p256dh, auth, WATERMELON).expect_err("malformed");
            let logged = format!("{err} {err:?}");
            for key in [p256dh, auth] {
                assert!(key.is_empty() || !logged.contains(key), "{logged}");
            }
        }
    }

    /// The token verifies with an independent ES256 implementation, and its
    /// claims are RFC 8292's: the endpoint's origin, an expiry within 24
    /// hours, the configured contact.
    #[test]
    fn the_vapid_token_verifies_and_carries_the_required_claims() {
        let key = test_vapid_key();
        let now = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        for (endpoint, audience) in [
            (
                "https://push.example.com/wpush/v2/token?a=b",
                "https://push.example.com",
            ),
            ("https://PUSH.example.com:443/t", "https://push.example.com"),
            // An origin includes a port that is not the scheme's own.
            (
                "https://push.example.com:8443/t",
                "https://push.example.com:8443",
            ),
        ] {
            let endpoint = url::Url::parse(endpoint).unwrap();
            let authorization =
                vapid_authorization(&key, &endpoint, "mailto:test@example.com", now).unwrap();
            assert_eq!(
                verify_vapid(&authorization, key.public_key()),
                serde_json::json!({
                    "aud": audience,
                    "sub": "mailto:test@example.com",
                    "exp": 1_800_000_000 + 12 * 3600,
                })
            );
        }
        assert!(VAPID_TOKEN_LIFETIME <= chrono::Duration::hours(24));
    }

    /// ES256's `r` and `s` are fixed at 32 bytes each, zero-padded: about
    /// one signature in 128 has a short one, so sign enough to meet several.
    #[test]
    fn every_signature_is_64_bytes_and_verifies() {
        let key = test_vapid_key();
        let endpoint = url::Url::parse("https://push.example.com/t").unwrap();
        let mut short = 0;
        for second in 0..2000 {
            let now = chrono::DateTime::from_timestamp(1_800_000_000 + second, 0).unwrap();
            let authorization = vapid_authorization(&key, &endpoint, "mailto:a@b.c", now).unwrap();
            verify_vapid(&authorization, key.public_key());
            let token = authorization.split(", k=").next().unwrap();
            let signature = unbase64(token.rsplit('.').next().unwrap());
            assert_eq!(signature.len(), 64);
            short += usize::from(signature[0] == 0 || signature[32] == 0);
        }
        assert!(short > 0, "no signature needed padding");
    }

    #[test]
    fn a_subject_is_a_mailto_or_https_contact() {
        for (subject, expected) in [
            ("mailto:test@example.com", true),
            ("https://example.com/contact", true),
            ("test@example.com", false),
            ("mailto:", false),
            ("http://example.com", false),
            ("", false),
        ] {
            assert_eq!(is_contact(subject), expected, "{subject}");
        }
    }

    #[test]
    fn an_endpoint_without_an_origin_is_refused() {
        let endpoint = url::Url::parse("data:text/plain,x").unwrap();
        assert!(matches!(
            vapid_authorization(&test_vapid_key(), &endpoint, "s", chrono::Utc::now()),
            Err(BuildError::InvalidEndpoint)
        ));
    }

    /// A message and a token `web-push` 0.11.0 (what the notifier sent with
    /// until DS-1014) made for the same subscription and the same VAPID key
    /// as every test here, captured once from the last commit that used it.
    /// The same browser reads both, and the push service sees the same key,
    /// header and claims but for `iat` and `nbf`, which we leave out.
    #[test]
    fn messages_from_web_push_0_11_and_from_us_decrypt_with_one_subscription() {
        const PAYLOAD: &[u8] =
            br#"{"title":"title","body":"body","url":"https://example.com/","tag":"tag"}"#;
        const OLD_BODY: &str = "wGygz30EIZ2r6exJs3UKyQAAEABBBBkqY6DWmNxb4JkljCGGtkNmOD91RWNepji5KrdYsqD_iIVTb9MQDg4KFbFUI2ZmM-ZXk-E1BW8nBrIUVO47XJVIOn8G1SR6gic7uTzXugMxhjqraUlq-8pVX6GKlL6U2L631lFHiFgmOs6xyBtDGHBxHW845rkO8iANwscHR-5Dap6JwTL_m_ZEEwXdr10IqPIUMlxoXDxXfV7grhSxY9VBoZajdj13ghrQBF7dbBQfJ12mnz505_ETZ-np2MvUZQmHF7JdlN5H24nzgZnUbzI";
        const OLD_AUTHORIZATION: &str = "vapid t=eyJhbGciOiJFUzI1NiIsInR5cCI6IkpXVCJ9.eyJpYXQiOjE3OTgxMDU0NzgsImV4cCI6MTc5ODE0ODY3OCwibmJmIjoxNzk4MTA1NDc4LCJhdWQiOiJodHRwczovL3B1c2guZXhhbXBsZS5jb20iLCJzdWIiOiJtYWlsdG86dGVzdEBleGFtcGxlLmNvbSJ9.LHurMsXGLqEaIYbm5W0uidZKkMuQGfVAKUNISpgx9jWIYWXpfce5di_Qcke8C2_YGw7LLAescY3235LFNBMMYg, k=BGRghBnYVPpVSjzfXj9HrFNZVI0Ev0Hpx1wcNvmLD0o0NvE6vura1zMhviik09emp36fJ8AdzNEFbgzkkSmAq3c";

        let old = unbase64(OLD_BODY);
        let new = encrypt(receiver::P256DH, receiver::AUTH, PAYLOAD).unwrap();
        assert_eq!(decrypt_push(&old), PAYLOAD);
        assert_eq!(decrypt_push(&new), PAYLOAD);
        assert_eq!(old.len(), new.len());
        assert_eq!(header(&old).record_size, header(&new).record_size);

        let key = test_vapid_key();
        let mut old_claims = verify_vapid(OLD_AUTHORIZATION, key.public_key());
        let old = old_claims.as_object_mut().unwrap();
        let issued = old.remove("iat").and_then(|iat| iat.as_i64()).unwrap();
        old.remove("nbf");
        let authorization = vapid_authorization(
            &key,
            &url::Url::parse("https://push.example.com/push-endpoint").unwrap(),
            "mailto:test@example.com",
            chrono::DateTime::from_timestamp(issued, 0).unwrap(),
        )
        .unwrap();
        assert_eq!(verify_vapid(&authorization, key.public_key()), old_claims);
    }
}
