#![cfg_attr(not(test), no_main)]

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chacha20poly1305::aead::AeadInOut;
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hmac::{Hmac, Mac as _};
use saysion::jiff::{SignedDuration, Timestamp};
use saysion::{ClientSessionCodec, CookieStore, EncryptedCookieStore, Session, SignedCookieStore};
use serde::Serialize;
use sha2::Sha256;

const KEY_OLD: [u8; 32] = [0x2A; 32];
const KEY_CURRENT: [u8; 32] = [0x7F; 32];
const CONTEXT: &[u8] = b"saysion-fuzz-cookie-ctx";
const SIGNED_DOMAIN: &[u8] = b"saysion:signed-cookie:v1:";
const SIGNED_CTX_DOMAIN: &[u8] = b"saysion:signed-cookie-ctx:v1:";
const ENCRYPTED_DOMAIN: &[u8] = b"saysion:encrypted-cookie:v1:";
const ENCRYPTED_CTX_DOMAIN: &[u8] = b"saysion:encrypted-cookie-ctx:v1:";
const ENCRYPTED_KDF_CONTEXT: &str = "saysion encrypted-cookie v1 aead key";

struct Harness {
    plain: CookieStore,
    signed: SignedCookieStore,
    signed_ctx_bounded: SignedCookieStore,
    signed_wrong_ctx: SignedCookieStore,
    encrypted: EncryptedCookieStore,
    encrypted_ctx_bounded: EncryptedCookieStore,
    encrypted_wrong_ctx: EncryptedCookieStore,
    hmac_key: Hmac<Sha256>,
    aead_cipher: XChaCha20Poly1305,
    ctx_aad: Vec<u8>,
}

fn harness() -> &'static Harness {
    static HARNESS: OnceLock<Harness> = OnceLock::new();
    HARNESS.get_or_init(|| {
        let mut ctx_aad = Vec::with_capacity(ENCRYPTED_CTX_DOMAIN.len() + 8 + CONTEXT.len());
        ctx_aad.extend_from_slice(ENCRYPTED_CTX_DOMAIN);
        ctx_aad.extend_from_slice(&(CONTEXT.len() as u64).to_le_bytes());
        ctx_aad.extend_from_slice(CONTEXT);

        let derived = blake3::derive_key(ENCRYPTED_KDF_CONTEXT, &KEY_CURRENT);
        Harness {
            plain: CookieStore::new(),
            signed: SignedCookieStore::new(KEY_CURRENT).expect("valid signing key"),
            signed_ctx_bounded: SignedCookieStore::new(KEY_CURRENT)
                .expect("valid signing key")
                .with_context(CONTEXT)
                .with_fallback_key(KEY_OLD)
                .expect("valid fallback signing key")
                .with_max_lifetime(Duration::from_secs(1_800)),
            signed_wrong_ctx: SignedCookieStore::new(KEY_CURRENT)
                .expect("valid signing key")
                .with_context(b"other-context"),
            encrypted: EncryptedCookieStore::new(KEY_CURRENT).expect("valid encryption key"),
            encrypted_ctx_bounded: EncryptedCookieStore::new(KEY_CURRENT)
                .expect("valid encryption key")
                .with_context(CONTEXT)
                .with_fallback_key(KEY_OLD)
                .expect("valid fallback encryption key")
                .with_max_lifetime(Duration::from_secs(1_800)),
            encrypted_wrong_ctx: EncryptedCookieStore::new(KEY_CURRENT)
                .expect("valid encryption key")
                .with_context(b"other-context"),
            hmac_key: <Hmac<Sha256> as hmac::KeyInit>::new_from_slice(&KEY_CURRENT)
                .expect("valid hmac key"),
            aead_cipher: <XChaCha20Poly1305 as chacha20poly1305::KeyInit>::new((&derived).into()),
            ctx_aad,
        }
    })
}

#[cfg(not(test))]
libfuzzer_sys::fuzz_target!(|data: &[u8]| check_cookie_codecs(data));

fn forge_signed_cookie(h: &Harness, payload: &[u8], with_context: bool) -> String {
    let mut mac = h.hmac_key.clone();
    if with_context {
        mac.update(SIGNED_CTX_DOMAIN);
        mac.update(&(CONTEXT.len() as u64).to_le_bytes());
        mac.update(CONTEXT);
    } else {
        mac.update(SIGNED_DOMAIN);
    }
    mac.update(payload);
    let tag = mac.finalize().into_bytes();
    let mut frame = Vec::with_capacity(32 + payload.len());
    frame.extend_from_slice(&tag);
    frame.extend_from_slice(payload);
    format!("s1.{}", BASE64_STANDARD.encode(&frame))
}

fn forge_encrypted_cookie(
    h: &Harness,
    nonce_seed: &[u8],
    payload: &[u8],
    with_context: bool,
) -> String {
    let mut nonce_bytes = [0_u8; 24];
    for (dst, &src) in nonce_bytes.iter_mut().zip(nonce_seed.iter()) {
        *dst = src;
    }
    let nonce = XNonce::from(nonce_bytes);
    let aad = if with_context {
        h.ctx_aad.as_slice()
    } else {
        ENCRYPTED_DOMAIN
    };
    let mut ciphertext = payload.to_vec();
    let tag = h
        .aead_cipher
        .encrypt_inout_detached(&nonce, aad, ciphertext.as_mut_slice().into())
        .expect("in-memory AEAD encryption must succeed");
    let mut frame = Vec::with_capacity(24 + 16 + ciphertext.len());
    frame.extend_from_slice(&nonce_bytes);
    frame.extend_from_slice(tag.as_slice());
    frame.extend_from_slice(&ciphertext);
    format!("e1.{}", BASE64_STANDARD.encode(&frame))
}

fn exercise_untrusted_cookie_str(h: &Harness, candidate: &str) {
    let _ = h.plain.decode_session(candidate);
    let _ = CookieStore::load_with_max_len(candidate, 64);
    let _ = CookieStore::load_with_max_len(candidate, 8_192);
    let _ = h.signed.decode_session(candidate);
    let _ = h.signed_ctx_bounded.decode_session(candidate);
    let _ = h.encrypted.decode_session(candidate);
    let _ = h.encrypted_ctx_bounded.decode_session(candidate);
}

fn check_structured_roundtrip(h: &Harness, data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let flags = data[0];
    let body = &data[1..];

    let mut session = Session::new();
    let entry_count = usize::from(flags & 0x03);
    for idx in 0..entry_count {
        let slice = if body.is_empty() {
            &[][..]
        } else {
            let start = (idx * 7) % body.len();
            let end = (start + 1 + ((usize::from(flags) + idx * 13) % 64)).min(body.len());
            &body[start..end]
        };
        let key = format!("k{idx}_{}", String::from_utf8_lossy(slice));
        let val = String::from_utf8_lossy(slice).into_owned();
        session
            .insert(&key, serde_json::json!([val, idx, (flags & 0x10) != 0]))
            .expect("JSON value serialization cannot fail");
    }

    if (flags & 0x04) != 0 {
        let principal = format!("p:{}", String::from_utf8_lossy(&body[..body.len().min(48)]));
        session.set_principal(principal);
    }

    let now = Timestamp::now();
    let expiry_mode = (flags >> 3) & 0x03;
    match expiry_mode {
        0 => {}
        1 => {
            // Live within `max_lifetime` (1800s).
            session.set_expiry(now + SignedDuration::from_secs(600));
        }
        2 => {
            // Live beyond `max_lifetime` (7200s > 1800s) to exercise clamping.
            session.set_expiry(now + SignedDuration::from_secs(7_200));
        }
        _ => {
            // Already expired.
            session.set_expiry(now - SignedDuration::from_secs(10));
        }
    }

    if (flags & 0x20) != 0 {
        session.regenerate();
    }

    if (flags & 0x40) != 0 {
        // Request-local clones share destruction state: destroying one clone must
        // prevent both that clone and the original handle from issuing cookies.
        let mut sibling = session.clone();
        sibling.destroy();
        assert!(
            h.plain
                .encode_session(sibling.clone())
                .unwrap_err()
                .is_conflict()
        );
        assert!(
            h.signed
                .encode_session(session.clone())
                .unwrap_err()
                .is_conflict()
        );
        assert!(
            h.encrypted
                .encode_session(session)
                .unwrap_err()
                .is_conflict()
        );
        return;
    }

    let expected_id = session.id();
    let expected_principal = session.principal();
    let is_expired = expiry_mode == 3;

    // 1. Plain CookieStore round-trip.
    match h.plain.encode_session(session.clone()) {
        Ok(Some(cookie)) => {
            let decoded = h
                .plain
                .decode_session(&cookie)
                .expect("valid CookieStore frame must parse");
            if is_expired {
                assert!(decoded.is_none());
            } else {
                let loaded = decoded.expect("unexpired CookieStore session must load");
                assert_eq!(loaded.id(), expected_id);
                assert_eq!(loaded.principal(), expected_principal);
            }
        }
        Ok(None) => panic!("CookieStore never returns Ok(None) on encode"),
        Err(err) => assert!(err.is_payload_too_large(), "unexpected error: {err}"),
    }

    // 2. SignedCookieStore + context/max_lifetime/tamper invariance.
    match h.signed_ctx_bounded.encode_session(session.clone()) {
        Ok(Some(cookie)) => {
            assert!(h.signed.decode_session(&cookie).unwrap().is_none());
            assert!(
                h.signed_wrong_ctx
                    .decode_session(&cookie)
                    .unwrap()
                    .is_none()
            );
            let decoded = h
                .signed_ctx_bounded
                .decode_session(&cookie)
                .expect("SignedCookieStore decode never errors");
            if is_expired {
                assert!(decoded.is_none());
            } else {
                let loaded = decoded.expect("clamped live signed cookie must load");
                assert_eq!(loaded.id(), expected_id);
                assert_eq!(loaded.principal(), expected_principal);
                assert!(loaded.expiry().is_some());
            }
            if let Some(raw_b64) = cookie.strip_prefix("s1.")
                && let Ok(mut raw) = BASE64_STANDARD.decode(raw_b64)
                && !raw.is_empty()
            {
                let flip_idx = body.first().copied().map_or(0, usize::from) % raw.len();
                raw[flip_idx] ^= 0x01;
                let tampered = format!("s1.{}", BASE64_STANDARD.encode(&raw));
                assert!(
                    h.signed_ctx_bounded
                        .decode_session(&tampered)
                        .unwrap()
                        .is_none()
                );
            }
        }
        Ok(None) => panic!("SignedCookieStore never returns Ok(None) on encode"),
        Err(err) => assert!(err.is_payload_too_large(), "unexpected error: {err}"),
    }

    // 3. EncryptedCookieStore + context/max_lifetime/tamper invariance.
    match h.encrypted_ctx_bounded.encode_session(session) {
        Ok(Some(cookie)) => {
            assert!(h.encrypted.decode_session(&cookie).unwrap().is_none());
            assert!(
                h.encrypted_wrong_ctx
                    .decode_session(&cookie)
                    .unwrap()
                    .is_none()
            );
            let decoded = h
                .encrypted_ctx_bounded
                .decode_session(&cookie)
                .expect("EncryptedCookieStore decode never errors");
            if is_expired {
                assert!(decoded.is_none());
            } else {
                let loaded = decoded.expect("clamped live encrypted cookie must load");
                assert_eq!(loaded.id(), expected_id);
                assert_eq!(loaded.principal(), expected_principal);
                assert!(loaded.expiry().is_some());
            }
            if let Some(raw_b64) = cookie.strip_prefix("e1.")
                && let Ok(mut raw) = BASE64_STANDARD.decode(raw_b64)
                && !raw.is_empty()
            {
                let flip_idx = body.last().copied().map_or(0, usize::from) % raw.len();
                raw[flip_idx] ^= 0x80;
                let tampered = format!("e1.{}", BASE64_STANDARD.encode(&raw));
                assert!(
                    h.encrypted_ctx_bounded
                        .decode_session(&tampered)
                        .unwrap()
                        .is_none()
                );
            }
        }
        Ok(None) => panic!("EncryptedCookieStore never returns Ok(None) on encode"),
        Err(err) => assert!(err.is_payload_too_large(), "unexpected error: {err}"),
    }
}

fn check_cookie_codecs(data: &[u8]) {
    if data.len() > 16_384 {
        return;
    }
    let h = harness();

    // 1. Raw arbitrary string decoding across all three codecs.
    let lossy = String::from_utf8_lossy(data);
    exercise_untrusted_cookie_str(h, &lossy);

    // 2. Base64-framed arbitrary bytes (exercises Base64 decode, tag/nonce slicing,
    // and postcard decoding in CookieStore).
    let b64 = BASE64_STANDARD.encode(data);
    exercise_untrusted_cookie_str(h, &b64);
    exercise_untrusted_cookie_str(h, &format!("s1.{b64}"));
    exercise_untrusted_cookie_str(h, &format!("e1.{b64}"));

    // 3. Cryptographically valid MAC / AEAD envelopes wrapping arbitrary `data` as
    // the inner postcard payload so `Session::decode_postcard_slice`, `RawJson`
    // validation, and `validate_stateless_session` are fuzzed directly inside
    // `SignedCookieStore` and `EncryptedCookieStore`.
    let signed_unctx = forge_signed_cookie(h, data, false);
    let _ = h.signed.decode_session(&signed_unctx);
    let signed_ctx = forge_signed_cookie(h, data, true);
    let _ = h.signed_ctx_bounded.decode_session(&signed_ctx);

    let (nonce_seed, inner) = data.split_at(data.len().min(24));
    let encrypted_unctx = forge_encrypted_cookie(h, nonce_seed, data, false);
    let _ = h.encrypted.decode_session(&encrypted_unctx);
    let encrypted_ctx = forge_encrypted_cookie(h, nonce_seed, inner, true);
    let _ = h.encrypted_ctx_bounded.decode_session(&encrypted_ctx);

    // 4. Structured Session round-trip, clamping, and single-bit tamper rejection.
    check_structured_roundtrip(h, data);
}

#[derive(Serialize)]
struct SyntheticWirePayload<'a> {
    id: &'a str,
    expiry: Option<Timestamp>,
    data: HashMap<&'a str, &'a str>,
    principal: Option<&'a str>,
}

#[derive(Serialize)]
struct LegacyThreeFieldWirePayload<'a> {
    id: &'a str,
    expiry: Option<Timestamp>,
    data: HashMap<&'a str, &'a str>,
}

#[test]
fn replay_cookie_codec_corpus() {
    let h = harness();

    // Basic boundary, prefix, malformed Base64, and truncated header seeds.
    let mut seeds: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"s".to_vec(),
        b"s1".to_vec(),
        b"s1.".to_vec(),
        b"s1.====".to_vec(),
        b"s1.not!valid!base64".to_vec(),
        b"e1.".to_vec(),
        b"e1.====".to_vec(),
        b"e1.AAAA".to_vec(),
        b"\xff\xfe\xfd\x00".to_vec(),
        vec![0_u8; 31],
        vec![0_u8; 32],
        vec![0_u8; 39],
        vec![0_u8; 40],
        vec![0xFF_u8; 128],
        vec![b'A'; 3_799],
        vec![b'A'; 3_800],
        vec![b'A'; 3_801],
        vec![b'A'; 3_804],
        vec![b'A'; 4_096],
    ];

    // Valid & adversarial postcard frames: invalid RawJson, trailing bytes,
    // extreme timestamps, legacy 3-field layout, and special-character principals.
    for expiry in [
        None,
        Some(Timestamp::UNIX_EPOCH),
        Some(Timestamp::MIN),
        Some(Timestamp::MAX),
        Some(Timestamp::from_nanosecond(-1_000_001).unwrap()),
        Some(Timestamp::now() + SignedDuration::from_secs(300)),
        Some(Timestamp::now() + SignedDuration::from_secs(86_400)),
    ] {
        let valid = SyntheticWirePayload {
            id: "seed-session-id",
            expiry,
            data: HashMap::from([("count", "42"), ("nested", "{\"ok\":true}")]),
            principal: Some("acct:\"alice\"\\ops\n"),
        };
        let encoded = postcard::to_stdvec(&valid).unwrap();
        let mut with_trailing = encoded.clone();
        with_trailing.push(0x00);
        seeds.push(encoded);
        seeds.push(with_trailing);
    }

    let malformed_raw_json = SyntheticWirePayload {
        id: "bad-json-id",
        expiry: None,
        data: HashMap::from([("broken", "{unclosed")]),
        principal: None,
    };
    let bad_json_bytes = postcard::to_stdvec(&malformed_raw_json).unwrap();
    assert!(
        h.plain
            .decode_session(&BASE64_STANDARD.encode(&bad_json_bytes))
            .is_err()
    );
    assert!(
        h.signed
            .decode_session(&forge_signed_cookie(h, &bad_json_bytes, false))
            .unwrap()
            .is_none()
    );
    assert!(
        h.encrypted
            .decode_session(&forge_encrypted_cookie(h, b"nonce", &bad_json_bytes, false))
            .unwrap()
            .is_none()
    );
    seeds.push(bad_json_bytes);

    let legacy_three_field = LegacyThreeFieldWirePayload {
        id: "legacy-3-field",
        expiry: Some(Timestamp::now() + SignedDuration::from_secs(120)),
        data: HashMap::from([("role", "\"member\"")]),
    };
    let legacy_bytes = postcard::to_stdvec(&legacy_three_field).unwrap();
    assert!(
        h.signed
            .decode_session(&forge_signed_cookie(h, &legacy_bytes, false))
            .unwrap()
            .is_some()
    );
    assert!(
        h.encrypted
            .decode_session(&forge_encrypted_cookie(h, b"legacy", &legacy_bytes, false))
            .unwrap()
            .is_some()
    );
    let mut legacy_trailing = legacy_bytes.clone();
    legacy_trailing.push(0x02);
    seeds.push(legacy_bytes);
    seeds.push(legacy_trailing);

    // Fallback-key rotation across SignedCookieStore and EncryptedCookieStore.
    let old_signed = SignedCookieStore::new(KEY_OLD)
        .unwrap()
        .with_context(CONTEXT);
    let mut rotating_session = Session::new();
    rotating_session.expire_in(Duration::from_secs(300));
    rotating_session.set_principal("user:rotated");
    let old_signed_cookie = old_signed
        .encode_session(rotating_session.clone())
        .unwrap()
        .unwrap();
    assert!(
        h.signed_ctx_bounded
            .decode_session(&old_signed_cookie)
            .unwrap()
            .is_some()
    );

    let old_encrypted = EncryptedCookieStore::new(KEY_OLD)
        .unwrap()
        .with_context(CONTEXT);
    let old_encrypted_cookie = old_encrypted
        .encode_session(rotating_session)
        .unwrap()
        .unwrap();
    assert!(
        h.encrypted_ctx_bounded
            .decode_session(&old_encrypted_cookie)
            .unwrap()
            .is_some()
    );

    // Deterministic pseudo-random byte sequences covering all flag combinations.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for len in (1..=256).step_by(5) {
        let mut buf = Vec::with_capacity(len);
        for _ in 0..len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            buf.push((state & 0xFF) as u8);
        }
        seeds.push(buf);
    }

    for seed in &seeds {
        check_cookie_codecs(seed);
    }
}
