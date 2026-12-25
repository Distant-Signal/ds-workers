//! Sends one Web Push message to one subscription, VAPID-signed. See
//! docs/superpowers/specs/2026-09-02-line-status-notifications-design.md's
//! Error handling section for the 404/410-vs-transient-failure split this
//! implements.
//!
//! `web_push` builds the encrypted body and the VAPID header; this module
//! owns the request around them, its retries, and what each answer means.

use std::time::Duration;

use base64::Engine as _;
use reqwest::StatusCode;
use reqwest::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderName, HeaderValue};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::queries::PushSubscriptionRow;
use crate::vapid_key::VapidKey;
pub(crate) use crate::web_push::Urgency;
use crate::web_push::{encrypt, vapid_authorization};

/// Bound on a single web-push send attempt -- 2026-09 security/bug review
/// Medium finding M2: the HTTP client configures no connect/request
/// timeout of its own, and every send below then ran
/// sequentially inside the notifier's one main `select!` loop (sends now
/// run on `push_queue`'s workers instead, SVC-02), so a single hanging push
/// endpoint stalled the WHOLE
/// notification cycle -- every other user's notifications too -- for as
/// long as that endpoint stayed silent. Worse, a push endpoint is exactly
/// `endpoint: String` on a subscription an AUTHENTICATED USER registers
/// themselves (`PushSubscriptionRow`/the subscribe route), so any user
/// could point it at their own tarpit server (accept the TCP connection,
/// never respond) and stall every OTHER user's notifications on demand,
/// indefinitely, with no rate limit or auth needed beyond their own
/// account.
///
/// 15s, matching this codebase's existing precedent for an outbound HTTP
/// call with no natural response-size bound of its own --
/// `common::oauth_client::TOKEN_FETCH_TIMEOUT`, also `Duration::from_secs(15)`.
/// A real push service (FCM/Mozilla autopush/etc.) resolves a send in low
/// hundreds of milliseconds; 15s is generous headroom for a slow-but-alive
/// endpoint while still bounding the damage a tarpit endpoint can do to one
/// send attempt.
const PUSH_SEND_TIMEOUT: Duration = Duration::from_secs(15);

/// `PUSH_TTL_SECS`'s default: how long a push service keeps a push it could
/// not deliver yet (the `TTL` header, RFC 8030 §5.2). It was once left to
/// the library's default of 28 days, so a phone that was offline for a
/// week showed a week-old delay or cancellation when it came back. One hour
/// covers a tunnel, a flat battery on a short trip or a phone left in a bag,
/// and every train, line and journey push is about the next hour or two, so
/// after that it is more likely wrong than useful. The same for
/// cancellations: an hour-old one has usually been replaced by the
/// journey's own state on the page. The account security notices are the
/// exception (`push_queue::SECURITY_NOTICE_TTL_SECS`).
pub(crate) const DEFAULT_PUSH_TTL_SECS: u32 = 3600;

/// The Web Push delivery headers a push is sent with: `TTL` (RFC 8030
/// §5.2), `Urgency` (§5.3) and, whenever the payload's `tag` can be one
/// ([`topic_for`]), `Topic` (§5.4).
///
/// Every class sends a hash of its tag as its `Topic` (DS-386, DS-534): a push service holding
/// a push for an offline device replaces it with a newer one of the same
/// topic rather than queueing both. On the device, pushes already replace
/// each other by `NotificationPayload::tag` (the service worker's
/// `showNotification` tag), so a topic only ever replaces what the device
/// would have replaced anyway; it never hides a push the device would have
/// kept. That is what makes a resend safe: a push whose first send ended in
/// [`SendOutcome::Unknown`] or [`SendOutcome::TimedOut`] is re-decided and
/// sent again with the same tag, and whether the first copy is still held
/// by the push service or already shown, the second replaces it instead of
/// appearing beside it. Tags are per target (`train-<public id>`, `line-<id>`,
/// `journey-leg-leave-<public id>`, ...), so the leave-by's topic, the first class
/// to send one, collides with no other class's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DeliveryOptions {
    pub ttl_secs: u32,
    pub urgency: Urgency,
}

/// The length of a `Topic` header's value: at most 32 characters of the
/// URL-safe base64 alphabet (RFC 8030 §5.4).
const TOPIC_LEN: usize = 32;

/// A `Topic` header's value for `tag`: the first 32 characters of the
/// URL-safe, unpadded base64 of the SHA-256 of the tag (DS-534). A tag now
/// carries a public id (`train-t_` and 32 hex digits is 40 characters), so
/// it can no longer be sent as it is, and the push service sees the topic in
/// the clear: hashing keeps every id out of it. The same tag always gives
/// the same topic, so a push service still replaces a held push with a newer
/// one for the same target; 192 bits of the digest keep distinct tags
/// distinct. `None` only for an empty tag.
pub(crate) fn topic_for(tag: &str) -> Option<String> {
    if tag.is_empty() {
        return None;
    }
    let digest = Sha256::digest(tag.as_bytes());
    let mut topic = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest);
    topic.truncate(TOPIC_LEN);
    Some(topic)
}

/// A push's `TTL`: the configured one (`PUSH_TTL_SECS`) or a fixed one for
/// its class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ttl {
    Configured,
    Fixed(u32),
    /// Until `deadline`, and at most `max_secs`: worked out when it is
    /// sent, so time spent queued counts. A push past its deadline is sent
    /// with a TTL of 0 (delivered only to a device that is online).
    Until {
        deadline: chrono::DateTime<chrono::Utc>,
        max_secs: u32,
    },
}

impl Ttl {
    /// The `TTL` in seconds at `now`, `configured` for [`Ttl::Configured`].
    pub(crate) fn secs_at(self, configured: u32, now: chrono::DateTime<chrono::Utc>) -> u32 {
        match self {
            Ttl::Configured => configured,
            Ttl::Fixed(ttl_secs) => ttl_secs,
            Ttl::Until { deadline, max_secs } => {
                let left = (deadline - now).num_seconds().max(0);
                u32::try_from(left).unwrap_or(u32::MAX).min(max_secs)
            }
        }
    }
}

/// How one class of push is delivered (`push_queue::Delivered::push_class`
/// has the mapping): its `Urgency` and its `TTL`. Every class sends its tag
/// as its `Topic` ([`DeliveryOptions`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PushClass {
    pub urgency: Urgency,
    pub ttl: Ttl,
}

/// Exactly the SW contract this plan's Global Constraints section fixes.
/// Any change to this shape must be reflected in Task 9's push-handler
/// code -- they are two hand-written halves of the same wire contract.
#[derive(Debug, Serialize)]
pub(crate) struct NotificationPayload {
    pub title: String,
    pub body: String,
    pub url: String,
    pub tag: String,
    /// Alert again when this replaces a shown notification with the same
    /// tag (`showNotification`'s `renotify`): a moved leave-by. Left out of
    /// the JSON when false, so every other payload is unchanged.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub renotify: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SendOutcome {
    Sent,
    /// 404/410 from the push service -- caller must delete the subscription.
    Expired,
    /// 401 from the push service: this subscription may be bound to another
    /// VAPID key, or every send may be failing the same way. `push_queue`
    /// decides which (`push_service::AcceptedOrigins`), and deletes the
    /// subscription or treats it as a transient failure.
    Unauthorized,
    /// The endpoint stayed silent for a whole attempt (`PUSH_SEND_TIMEOUT`)
    /// or, in `push_queue`, for the whole per-subscription budget. Kept
    /// apart from [`SendOutcome::TransientFailure`] because it is the
    /// signature of a dead or deliberately tarpitting endpoint: `push_queue`
    /// counts consecutive timeouts per subscription and prunes the
    /// subscription after `push_prune_after_timeouts` of them (SVC-02).
    /// Like [`SendOutcome::Unknown`], the push service may have accepted
    /// it, so it is not retried here.
    TimedOut,
    /// The request may have reached the push service, but no answer came
    /// back: the connection failed after the request was handed to it
    /// (reset, or closed before a response). Not retried (DS-386): if the
    /// service had accepted it, a second copy would be a duplicate push.
    /// `push_queue` does not record it as delivered, so the notification
    /// is re-decided on its next read and sent again with the same tag and
    /// `Topic`, which replaces the first copy instead of showing beside it
    /// ([`DeliveryOptions`]). Counted as `outcome="unknown"`.
    Unknown,
    /// The push service certainly did not take it: a 5xx or 429 on every
    /// attempt, a connect failure on every attempt, another 4xx, a refused
    /// send-time endpoint re-validation or a local signing error. The
    /// caller logs and moves on; the notification is re-decided only if
    /// its source row is polled again (see `push_queue`'s module doc for
    /// the delivery semantics).
    TransientFailure,
}

impl SendOutcome {
    /// The `outcome` label of `notifier_push_send_total`.
    pub(crate) fn label(&self) -> &'static str {
        match self {
            SendOutcome::Sent => "sent",
            SendOutcome::Expired => "expired",
            SendOutcome::Unauthorized => "unauthorized",
            SendOutcome::TimedOut => "timeout",
            SendOutcome::Unknown => "unknown",
            SendOutcome::TransientFailure => "failed",
        }
    }
}

/// The configured sender every production push goes through: the VAPID
/// credentials (the private key parsed once at startup, see `vapid_key`),
/// the HTTP client and the per-attempt timeout. `Clone` is cheap (`Arc`s),
/// so each `push_queue` worker can hold one; clones share the client's
/// connection pool.
#[derive(Clone)]
pub(crate) struct Pusher {
    vapid_key: VapidKey,
    vapid_subject: std::sync::Arc<str>,
    /// The `TTL` every push is sent with (`PUSH_TTL_SECS`).
    ttl_secs: u32,
    per_attempt_timeout: Duration,
    /// `false` only for tests that target a local `http://127.0.0.1` mock,
    /// which the L9 send-time re-validation would (correctly) refuse.
    revalidate_endpoint: bool,
    /// Built per `Pusher` rather than shared process-wide (DS-386): a
    /// pooled connection is driven by a task on the runtime that opened it,
    /// and each `#[tokio::test]` has its own runtime, so a static client
    /// handed one test a connection whose runtime had just shut down
    /// ("runtime dropped the dispatch task"). Production has one runtime
    /// and one `Pusher`, so it is the same one pool either way.
    client: reqwest::Client,
}

impl std::fmt::Debug for Pusher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pusher")
            .field("vapid_key", &self.vapid_key)
            .field("vapid_subject", &self.vapid_subject)
            .field("ttl_secs", &self.ttl_secs)
            .field("per_attempt_timeout", &self.per_attempt_timeout)
            .field("revalidate_endpoint", &self.revalidate_endpoint)
            .finish_non_exhaustive()
    }
}

impl Pusher {
    /// The production sender: L9 send-time re-validation on,
    /// `PUSH_SEND_TIMEOUT` per attempt, and `ttl_secs` as every push's `TTL`.
    pub(crate) fn new(vapid_key: VapidKey, vapid_subject: &str, ttl_secs: u32) -> Self {
        Self {
            vapid_key,
            vapid_subject: vapid_subject.into(),
            ttl_secs,
            per_attempt_timeout: PUSH_SEND_TIMEOUT,
            revalidate_endpoint: true,
            client: push_http_client(),
        }
    }

    /// A sender for tests against a local wiremock server: no L9 send-time
    /// re-validation (a `127.0.0.1` endpoint would fail it) and a short,
    /// injected per-attempt timeout. Everything else is the production path.
    #[cfg(test)]
    pub(crate) fn for_local_tests(per_attempt_timeout: Duration) -> Self {
        Self {
            vapid_key: tests::test_vapid_key(),
            vapid_subject: "mailto:test@example.com".into(),
            ttl_secs: DEFAULT_PUSH_TTL_SECS,
            per_attempt_timeout,
            revalidate_endpoint: false,
            client: push_http_client(),
        }
    }

    pub(crate) async fn send(
        &self,
        subscription: &PushSubscriptionRow,
        payload: &NotificationPayload,
        class: PushClass,
    ) -> SendOutcome {
        let options = DeliveryOptions {
            ttl_secs: class.ttl.secs_at(self.ttl_secs, chrono::Utc::now()),
            urgency: class.urgency,
        };
        if self.revalidate_endpoint {
            // Production: `new` always pairs this with `PUSH_SEND_TIMEOUT`,
            // which `send_to_subscription` applies itself.
            return send_to_subscription(
                &self.client,
                &self.vapid_key,
                &self.vapid_subject,
                subscription,
                payload,
                options,
            )
            .await;
        }
        send_to_subscription_with_timeout(
            &self.client,
            &self.vapid_key,
            &self.vapid_subject,
            subscription,
            payload,
            options,
            self.per_attempt_timeout,
        )
        .await
    }
}

/// A push endpoint's host, for logs. The full endpoint is a capability URL
/// (whoever holds it can push to the device), so it is never logged
/// (review finding N5).
fn endpoint_host(endpoint: &str) -> String {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_else(|| "(unparseable)".to_string())
}

pub(crate) async fn send_to_subscription(
    client: &reqwest::Client,
    vapid_key: &VapidKey,
    vapid_subject: &str,
    subscription: &PushSubscriptionRow,
    payload: &NotificationPayload,
    options: DeliveryOptions,
) -> SendOutcome {
    // L9 (2026-09-26 review): `crates/api::data::notifications::
    // validate_push_endpoint` only ever validates an `endpoint` once, at
    // registration time. A DNS-rebinding-capable attacker can register a
    // subscription whose hostname resolves to a public IP that day, then
    // repoint the same name at an internal/private/loopback address by the
    // time this send actually runs -- possibly hours or days later, on a
    // completely different notifier pod invocation, with no further
    // opportunity for `api` to catch it. Re-running the SAME check here,
    // immediately before the real send, closes that window: this is a
    // fresh, real DNS resolution against the endpoint's CURRENT state, not
    // a cached judgment from registration time. See
    // `ds_runtime::outbound_endpoint_guard`'s own module doc for the shared
    // implementation both crates now call.
    if let Err(err) =
        ds_runtime::outbound_endpoint_guard::validate_outbound_url(&subscription.endpoint).await
    {
        tracing::error!(
            endpoint_host = %endpoint_host(&subscription.endpoint),
            error = %err,
            "push endpoint failed send-time re-validation -- it passed registration-time \
             validation but now resolves to a disallowed (private/internal/loopback) address; \
             refusing to send rather than risk an SSRF via DNS rebinding. Not treated as \
             Expired: this may be a transient resolver issue rather than a genuinely hostile \
             endpoint, so the subscription is kept and retried on the next real transition \
             rather than deleted"
        );
        return SendOutcome::TransientFailure;
    }

    send_to_subscription_with_timeout(
        client,
        vapid_key,
        vapid_subject,
        subscription,
        payload,
        options,
        PUSH_SEND_TIMEOUT,
    )
    .await
}

/// [`send_to_subscription`] with the per-attempt timeout injectable. Does NOT
/// run the L9 send-time endpoint re-validation -- that lives in the
/// production entry point [`send_to_subscription`], which every real send
/// goes through; the timeout test calls this directly because its local
/// `http://127.0.0.1` mock would (correctly) fail that guard.
///
/// Every
/// production call goes through that wrapper with `PUSH_SEND_TIMEOUT`;
/// this exists so the timeout regression test can use a short timeout in
/// REAL time. It cannot use a paused tokio clock instead: this path does
/// real network IO against a local mock server, and paused time
/// auto-advances while the runtime waits on that real TCP connect, so the
/// timeout could fire before any request ever reached the mock.
async fn send_to_subscription_with_timeout(
    client: &reqwest::Client,
    vapid_key: &VapidKey,
    vapid_subject: &str,
    subscription: &PushSubscriptionRow,
    payload: &NotificationPayload,
    options: DeliveryOptions,
    per_attempt_timeout: Duration,
) -> SendOutcome {
    send_with_retries(
        client,
        vapid_key,
        vapid_subject,
        subscription,
        payload,
        options,
        per_attempt_timeout,
    )
    .await
    .0
}

/// Attempts per send: the first plus two retries, per the spec's Error
/// handling section.
const MAX_ATTEMPTS: u32 = 3;

/// [`send_to_subscription_with_timeout`], also returning how many attempts
/// were made (for the retry tests).
///
/// # Retries (DS-386)
///
/// A send is retried only when the push service certainly did not take
/// it, so a retry can never deliver a second copy:
///
/// * the connection was never made (resolution, TCP connect or TLS
///   handshake failed), so the request was never sent;
/// * the service answered 5xx or 429. RFC 8030 §5 makes `201 Created` the
///   only "accepted"; a 5xx or 429 is an explicit "not now". A
///   `Retry-After` is not waited for: the retries are immediate and the
///   whole send is bounded by `push_queue`'s per-subscription budget, so a
///   service that is still refusing leaves it to the next re-decision.
///
/// Everything else stops at once. A timeout and a connection that failed
/// after the request was handed to it are [`SendOutcome::TimedOut`] and
/// [`SendOutcome::Unknown`]: the service may have accepted it, and
/// retrying there is exactly how a slow push service that did accept the
/// first copy received a second. The trade-off is that a push the service
/// did NOT accept waits for its re-decision (the next read of its source
/// row) instead of an immediate retry; that resend carries the same tag
/// and `Topic` ([`DeliveryOptions`]), so if the first copy did arrive the
/// second replaces it rather than showing twice. Another 4xx would fail
/// the same way again, so it is not retried either.
#[expect(
    clippy::cast_possible_truncation,
    reason = "these durations are seconds to hours, far below u64::MAX milliseconds"
)]
async fn send_with_retries(
    client: &reqwest::Client,
    vapid_key: &VapidKey,
    vapid_subject: &str,
    subscription: &PushSubscriptionRow,
    payload: &NotificationPayload,
    options: DeliveryOptions,
    per_attempt_timeout: Duration,
) -> (SendOutcome, u32) {
    let endpoint = match url::Url::parse(&subscription.endpoint) {
        Ok(endpoint) => endpoint,
        Err(err) => {
            tracing::error!(error = %err, "the push endpoint is not a URL");
            return (SendOutcome::TransientFailure, 0);
        }
    };

    // The key was parsed (and checked against VAPID_PUBLIC_KEY) once at
    // startup; this only signs for the subscription's audience. One token
    // serves every attempt.
    let authorization =
        match vapid_authorization(vapid_key, &endpoint, vapid_subject, chrono::Utc::now()) {
            Ok(authorization) => authorization,
            Err(err) => {
                tracing::error!(error = %err, "failed to build VAPID signature");
                return (SendOutcome::TransientFailure, 0);
            }
        };

    let body = match serde_json::to_vec(payload) {
        Ok(body) => body,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "failed to serialize notification payload"
            );
            return (SendOutcome::TransientFailure, 0);
        }
    };

    let topic = topic_for(&payload.tag);
    for attempt in 1..=MAX_ATTEMPTS {
        // Encrypted afresh for each attempt, so no two requests share a
        // content key.
        let message = match encrypt(&subscription.p256dh, &subscription.auth, &body) {
            Ok(body) => PushMessage {
                endpoint: endpoint.clone(),
                authorization: &authorization,
                topic: topic.as_deref(),
                options,
                body,
            },
            Err(err) => {
                tracing::error!(error = %err, "failed to build web push message");
                return (SendOutcome::TransientFailure, attempt - 1);
            }
        };

        // Wrapped in `tokio::time::timeout` (see `PUSH_SEND_TIMEOUT`'s own
        // doc comment for the tarpit-endpoint bug this closes).
        let err =
            match tokio::time::timeout(per_attempt_timeout, send_message(client, message)).await {
                Ok(Ok(())) => return (SendOutcome::Sent, attempt),
                Ok(Err(err)) => err,
                // A timed-out attempt is NOT retried (M2 follow-up, 2026-09-27):
                // an endpoint that sat silent for the whole timeout is either
                // down or a deliberate tarpit, and retrying it only tripled the
                // time one subscription could hold up the notification cycle
                // (3 x PUSH_SEND_TIMEOUT = 45s per subscription). It may also
                // have accepted the push and only been slow to say so, and a
                // retry would then deliver it twice (DS-386).
                Err(_elapsed) => {
                    tracing::warn!(
                        attempt,
                        timeout_ms = per_attempt_timeout.as_millis() as u64,
                        "web push send timed out; not retrying"
                    );
                    return (SendOutcome::TimedOut, attempt);
                }
            };
        if let PushSendError::Rejected { status, .. } = &err {
            crate::push_service::count_refused(&subscription.endpoint, status.as_u16());
        }
        match after_failure(&err) {
            AfterFailure::Stop(outcome) => {
                tracing::warn!(error = ?err, attempt, ?outcome, "web push send failed");
                return (outcome, attempt);
            }
            AfterFailure::Retry(reason) if attempt < MAX_ATTEMPTS => {
                tracing::warn!(error = ?err, attempt, reason, "web push send failed, retrying");
                metrics::counter!(
                    ds_runtime::metrics::metric_name("notifier_push_send_retry_total"),
                    "reason" => reason
                )
                .increment(1);
            }
            AfterFailure::Retry(reason) => {
                tracing::warn!(error = ?err, attempt, reason, "web push send failed, giving up");
            }
        }
    }
    (SendOutcome::TransientFailure, MAX_ATTEMPTS)
}

/// What a failed attempt leads to (see [`send_with_retries`]'s Retries).
#[derive(Debug, PartialEq, Eq)]
enum AfterFailure {
    /// The service certainly did not take it: try again. The reason is the
    /// `reason` label of `notifier_push_send_retry_total`.
    Retry(&'static str),
    /// Stop with this outcome.
    Stop(SendOutcome),
}

fn after_failure(err: &PushSendError) -> AfterFailure {
    match err {
        PushSendError::Connect(_) => AfterFailure::Retry("connect"),
        PushSendError::Unanswered(_) => AfterFailure::Stop(SendOutcome::Unknown),
        PushSendError::Local(_) | PushSendError::Header => {
            AfterFailure::Stop(SendOutcome::TransientFailure)
        }
        PushSendError::Rejected { status, .. } => {
            if is_expired(*status) {
                AfterFailure::Stop(SendOutcome::Expired)
            } else if *status == StatusCode::UNAUTHORIZED {
                AfterFailure::Stop(SendOutcome::Unauthorized)
            } else if status.is_server_error() {
                AfterFailure::Retry("server_error")
            } else if *status == StatusCode::TOO_MANY_REQUESTS {
                AfterFailure::Retry("too_many_requests")
            } else {
                AfterFailure::Stop(SendOutcome::TransientFailure)
            }
        }
    }
}

/// The HTTP client push sends go through (L9 follow-up, 2026-09-27):
/// `ds_runtime::outbound_endpoint_guard::public_only_client_builder`,
/// i.e. a resolver that refuses private/internal/loopback answers at
/// CONNECT time, plus no redirects and no proxy. A plain client's
/// connector would resolve the endpoint's name a second time after
/// [`send_to_subscription`]'s own `validate_outbound_url` check, and a
/// 0-TTL rebinding name can answer differently the second time, so that
/// check alone doesn't constrain where the POST actually goes. Built once per [`Pusher`] and reused
/// (connection pool). It has no retry policy beyond reqwest's default,
/// which for HTTP/1 retries nothing that was sent.
#[expect(
    clippy::expect_used,
    reason = "a client builder with static settings fails only if TLS init does, which is fatal"
)]
fn push_http_client() -> reqwest::Client {
    ds_runtime::outbound_endpoint_guard::public_only_client_builder()
        .build()
        .expect("the push HTTP client's static configuration is always valid")
}

/// Most of a push service's error body read back for the log.
const MAX_PUSH_RESPONSE_BYTES: usize = 4096;

/// Why one attempt failed. It is logged as it is, so nothing in it may name
/// the endpoint beyond its host: every `reqwest::Error` is stripped of its
/// URL, and a push service's text goes through [`redact`].
#[derive(Debug)]
enum PushSendError {
    /// Resolution (including a [`ds_runtime::outbound_endpoint_guard::PublicOnlyResolver`]
    /// refusal), TCP connect or TLS handshake failed: the request was never
    /// sent. Retried.
    Connect(#[expect(dead_code, reason = "only logged")] reqwest::Error),
    /// The connection failed after the request was handed to it: the push
    /// service may have it. [`SendOutcome::Unknown`], not retried.
    Unanswered(#[expect(dead_code, reason = "only logged")] reqwest::Error),
    /// The request could not be built: it would fail the same way again.
    Local(#[expect(dead_code, reason = "only logged")] reqwest::Error),
    /// The same, for the `Authorization` header.
    Header,
    /// The push service answered with a non-success status.
    Rejected {
        status: StatusCode,
        #[expect(dead_code, reason = "only logged")]
        response: String,
    },
}

/// One push, encrypted and ready to post.
struct PushMessage<'a> {
    endpoint: url::Url,
    /// A credential: never log it.
    authorization: &'a str,
    topic: Option<&'a str>,
    options: DeliveryOptions,
    body: Vec<u8>,
}

/// One push POST (RFC 8030 §5) through the [`Pusher`]'s client.
async fn send_message(
    client: &reqwest::Client,
    message: PushMessage<'_>,
) -> Result<(), PushSendError> {
    let mut authorization =
        HeaderValue::from_str(message.authorization).map_err(|_| PushSendError::Header)?;
    authorization.set_sensitive(true);
    let mut request = client
        .post(message.endpoint.clone())
        .header(HeaderName::from_static("ttl"), message.options.ttl_secs)
        .header(
            HeaderName::from_static("urgency"),
            message.options.urgency.as_str(),
        )
        .header(CONTENT_ENCODING, "aes128gcm")
        .header(CONTENT_TYPE, "application/octet-stream")
        .header(AUTHORIZATION, authorization);
    if let Some(topic) = message.topic {
        request = request.header(HeaderName::from_static("topic"), topic);
    }
    let mut response = request.body(message.body).send().await.map_err(|err| {
        // The error names the URL it was for.
        let err = err.without_url();
        if err.is_connect() {
            PushSendError::Connect(err)
        } else if err.is_builder() {
            PushSendError::Local(err)
        } else {
            PushSendError::Unanswered(err)
        }
    })?;
    let status = response.status();
    if status.is_success() {
        // Accepted. Its body is not used, so failing to read one must not
        // turn an accepted push into a failure (and a resend).
        return Ok(());
    }
    // Best effort: the status alone decides what happens next; the body
    // only adds the push service's error text to the log.
    let mut response_body = Vec::new();
    while response_body.len() < MAX_PUSH_RESPONSE_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => response_body.extend_from_slice(&chunk),
            Ok(None) | Err(_) => break,
        }
    }
    Err(PushSendError::Rejected {
        status,
        response: redact(&response_body, &message.endpoint),
    })
}

/// The most of a push service's error text that is logged, in characters.
const MAX_LOGGED_RESPONSE_CHARS: usize = 300;

/// The longest unbroken run of token characters logged from a response.
/// Error codes and words are shorter; endpoint tokens, keys and JWTs are
/// longer.
const MAX_LOGGED_RUN_BYTES: usize = 32;

/// A push service's error text, safe to log. A service can quote the request
/// back (a 404 page naming the path, an "invalid token" naming the token),
/// and the endpoint is a capability URL. So a run of token characters is
/// left out if it holds any part of the endpoint's path or query, or if it
/// is long, whatever it is.
///
/// Both the answer and the endpoint are someone else's choice, so the work
/// is bounded: only the answer's first [`MAX_PUSH_RESPONSE_BYTES`] are read,
/// each distinct part is looked for once and only in the answer itself, and
/// nothing left out is looked at again.
fn redact(response: &[u8], endpoint: &url::Url) -> String {
    let cut = response.len() >= MAX_PUSH_RESPONSE_BYTES;
    let text = String::from_utf8_lossy(&response[..response.len().min(MAX_PUSH_RESPONSE_BYTES)]);
    let query = endpoint.query().unwrap_or_default();
    let secrets: std::collections::HashSet<&str> = endpoint
        .path()
        .split('/')
        .chain(query.split(['&', '=']))
        // A shorter one is a word such as "send" or "wpush", not a secret.
        .filter(|part| part.len() >= 8)
        .collect();
    let mut secret = vec![false; text.len()];
    for part in secrets {
        for (start, _) in text.match_indices(part) {
            secret[start..start + part.len()].fill(true);
        }
    }

    let in_run =
        |at: usize, c: char| secret[at] || c.is_ascii_alphanumeric() || "-_=+%:.~".contains(c);
    let mut out = String::new();
    let mut chars = text.char_indices().peekable();
    while let Some(&(start, first)) = chars.peek() {
        if !in_run(start, first) {
            out.push(first);
            chars.next();
            continue;
        }
        let mut end = start;
        while let Some((at, c)) = chars.next_if(|&(at, c)| in_run(at, c)) {
            end = at + c.len_utf8();
        }
        // A run the cut went through may be the start of something longer.
        let unfinished = cut && end == text.len();
        if unfinished || end - start > MAX_LOGGED_RUN_BYTES || secret[start..end].contains(&true) {
            out.push_str("[redacted]");
        } else {
            out.push_str(&text[start..end]);
        }
    }
    out.chars().take(MAX_LOGGED_RESPONSE_CHARS).collect()
}

/// Whether a push service's answer means this SUBSCRIPTION itself can never
/// be delivered to again (prune it), or merely that this one attempt failed
/// for a reason that might not recur (a transient failure; whether it is
/// retried at once is [`after_failure`]'s call).
///
/// **The bug this closes.** Before this function existed,
/// `send_to_subscription` only recognised 410 Gone and 404 Not Found ("this
/// endpoint no longer exists," the textbook signal every push service
/// documents for a device that unsubscribed or was wiped) as permanent.
/// Every OTHER error, including 401 Unauthorized, fell into the catch-all
/// "log and retry next cycle" branch -- retried forever, with no cap, since
/// this crate deliberately has no dead-letter queue or failure counter (a
/// genuinely transient 5xx/timeout is expected to eventually succeed on its
/// own).
///
/// 401 is told apart ([`SendOutcome::Unauthorized`]) because it can be
/// either. RFC 8292 §4.2 binds a subscription to the VAPID key it was made
/// with, so after a key rotation the old subscriptions are refused for
/// good, and only the browser subscribing again mends that. But Mozilla
/// documents its 401 as an invalid or missing `Authorization` header, and
/// FCM as an invalid or missing web push key (it documents a key that
/// doesn't match the subscription as a 403): faults of ours, which every
/// subscription would meet at once. So `push_queue` deletes on a 401 only
/// when the same push service has accepted a push for another subscription
/// since (`push_service::AcceptedOrigins`). A 403 never deletes.
fn is_expired(status: StatusCode) -> bool {
    matches!(status, StatusCode::GONE | StatusCode::NOT_FOUND)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::push_service::tests::refused_series;

    #[test]
    fn an_endpoint_is_logged_by_its_host_only() {
        assert_eq!(
            endpoint_host("https://push.example.com/wpush/v2/gAAAA-secret-token"),
            "push.example.com"
        );
        assert_eq!(endpoint_host("not a url"), "(unparseable)");
    }

    #[test]
    fn only_gone_and_not_found_expire_a_subscription() {
        for (status, expired) in [
            // The device unsubscribed or was wiped.
            (StatusCode::GONE, true),
            (StatusCode::NOT_FOUND, true),
            // One subscription bound to a key pair this crate no longer signs
            // with, or every send refused: `push_queue` tells which.
            (StatusCode::UNAUTHORIZED, false),
            // This crate's own bug or a one-off payload issue, not evidence
            // that the subscription itself is unreachable.
            (StatusCode::BAD_REQUEST, false),
            (StatusCode::FORBIDDEN, false),
            (StatusCode::PAYLOAD_TOO_LARGE, false),
            (StatusCode::TOO_MANY_REQUESTS, false),
            (StatusCode::INTERNAL_SERVER_ERROR, false),
            (StatusCode::SERVICE_UNAVAILABLE, false),
        ] {
            assert_eq!(is_expired(status), expired, "{status}");
        }
    }

    /// The whole path against a mock push service that behaves as a real one
    /// and a browser do: for every answer, it checks the request's headers,
    /// verifies the VAPID token and decrypts the body (`web_push::receiver`,
    /// which shares no code with the sender), and the outcome and the number
    /// of attempts are the ones `push_queue` relies on.
    #[tokio::test]
    async fn a_mock_push_service_reads_every_attempt_whatever_it_answers() {
        use crate::web_push::receiver;

        for (status, outcome, attempts) in [
            (201, SendOutcome::Sent, 1),
            (200, SendOutcome::Sent, 1),
            (202, SendOutcome::Sent, 1),
            (301, SendOutcome::TransientFailure, 1),
            (400, SendOutcome::TransientFailure, 1),
            (401, SendOutcome::Unauthorized, 1),
            (403, SendOutcome::TransientFailure, 1),
            (404, SendOutcome::Expired, 1),
            (410, SendOutcome::Expired, 1),
            (413, SendOutcome::TransientFailure, 1),
            (429, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (500, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (502, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (503, SendOutcome::TransientFailure, MAX_ATTEMPTS),
        ] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::any())
                .respond_with(
                    wiremock::ResponseTemplate::new(status)
                        // Neither is acted on: a `Retry-After` is not waited
                        // for (the test would time out), and a redirect is
                        // not followed.
                        .insert_header("retry-after", "3600")
                        .insert_header("location", "/elsewhere"),
                )
                .mount(&server)
                .await;
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/wpush/v2/token?a=b", server.uri()),
                p256dh: receiver::P256DH.to_string(),
                auth: receiver::AUTH.to_string(),
            };
            let options = DeliveryOptions {
                ttl_secs: 600,
                urgency: Urgency::High,
            };

            let before = chrono::Utc::now().timestamp();
            let sent = send_with_retries(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &subscription,
                &payload(),
                options,
                TEST_GENEROUS_TIMEOUT,
            )
            .await;
            let after = chrono::Utc::now().timestamp();
            assert_eq!(sent, (outcome, attempts), "status {status}");

            let requests = server.received_requests().await.expect("requests");
            assert_eq!(requests.len(), attempts as usize, "status {status}");
            let mut bodies = std::collections::HashSet::new();
            for request in requests {
                assert_eq!(request.method.as_str(), "POST");
                assert_eq!(request.url.path(), "/wpush/v2/token");
                assert_eq!(request.url.query(), Some("a=b"));
                let header = |name: &str| {
                    let values: Vec<_> = request.headers.get_all(name).iter().collect();
                    assert_eq!(values.len(), 1, "one {name} header");
                    values[0].to_str().expect("ASCII").to_string()
                };
                assert_eq!(header("ttl"), "600");
                assert_eq!(header("urgency"), "high");
                assert_eq!(header("topic"), topic_for("tag").unwrap());
                assert_eq!(header("content-encoding"), "aes128gcm");
                assert_eq!(header("content-type"), "application/octet-stream");
                assert_eq!(header("content-length"), request.body.len().to_string());

                let claims =
                    receiver::verify_vapid(&header("authorization"), test_vapid_key().public_key());
                assert_eq!(claims["aud"], server.uri());
                assert_eq!(claims["sub"], "mailto:test@example.com");
                let expires = claims["exp"].as_i64().expect("exp");
                assert!(expires > after && expires <= before + 24 * 3600);

                assert_eq!(
                    receiver::decrypt_push(&request.body),
                    serde_json::to_vec(&payload()).unwrap()
                );
                assert!(
                    bodies.insert(request.body),
                    "each attempt is encrypted anew"
                );
            }
        }
    }

    /// A payload over the limit is refused here, before any request.
    #[tokio::test]
    async fn an_oversized_payload_is_never_sent() {
        let server = wiremock::MockServer::start().await;
        let subscription = PushSubscriptionRow {
            id: 1,
            endpoint: format!("{}/push-endpoint", server.uri()),
            p256dh: TEST_P256DH.to_string(),
            auth: TEST_AUTH.to_string(),
        };
        let payload = NotificationPayload {
            body: "a".repeat(crate::web_push::MAX_PAYLOAD_BYTES),
            ..payload()
        };
        let sent = send_with_retries(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &subscription,
            &payload,
            test_options(),
            TEST_GENEROUS_TIMEOUT,
        )
        .await;
        assert_eq!(sent, (SendOutcome::TransientFailure, 0));
        assert_eq!(server.received_requests().await.expect("requests").len(), 0);
    }

    /// Nothing a send logs, in any failure, contains the endpoint's path,
    /// the subscription's keys, the VAPID token or the payload, even when
    /// the push service quotes the request back.
    #[tokio::test]
    async fn no_failure_logs_the_endpoint_the_keys_or_the_payload() {
        const SECRET: &str = "c2VjcmV0LWVuZHBvaW50LXRva2Vu";
        #[derive(Clone, Default)]
        struct Log(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("log").extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let quoting = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(|request: &wiremock::Request| {
                let authorization = request.headers["authorization"].to_str().expect("ASCII");
                wiremock::ResponseTemplate::new(503).set_body_string(format!(
                    "BadJwtToken: {} was refused, {authorization}",
                    request.url
                ))
            })
            .mount(&quoting)
            .await;
        let hangs_up = SilentServer::start(Silence::HangUp).await;
        let hangs = SilentServer::start(Silence::Hang).await;
        let closed_port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            listener.local_addr().expect("addr").port()
        };

        // tracing caches which log lines anyone listens to. With exactly one
        // subscriber alive it asks only the thread that first reaches a line,
        // so a test on another thread could switch a line off for this one; a
        // second subscriber makes it ask them all.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());

        for (origin, timeout, logged) in [
            (quoting.uri(), TEST_GENEROUS_TIMEOUT, "BadJwtToken"),
            (
                format!("http://127.0.0.1:{}", hangs_up.port),
                TEST_GENEROUS_TIMEOUT,
                "Unanswered",
            ),
            (
                format!("http://127.0.0.1:{}", hangs.port),
                Duration::from_millis(500),
                "timed out",
            ),
            (
                format!("http://127.0.0.1:{closed_port}"),
                TEST_GENEROUS_TIMEOUT,
                "Connect",
            ),
        ] {
            let log = Log::default();
            let writer = log.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);
            send_with_retries(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &PushSubscriptionRow {
                    id: 1,
                    endpoint: format!("{origin}/fcm/send/{SECRET}"),
                    p256dh: TEST_P256DH.to_string(),
                    auth: TEST_AUTH.to_string(),
                },
                &NotificationPayload {
                    body: "private words".to_string(),
                    ..payload()
                },
                test_options(),
                timeout,
            )
            .await;
            drop(guard);

            let log = String::from_utf8(log.0.lock().expect("log").clone()).expect("UTF-8");
            assert!(log.contains(logged), "{logged}: {log}");
            for secret in [
                SECRET,
                TEST_P256DH,
                TEST_AUTH,
                "private words",
                // A JWT's header, and so any token.
                "eyJ",
            ] {
                assert!(!log.contains(secret), "{secret}: {log}");
            }
        }
    }

    #[test]
    fn a_logged_response_keeps_its_words_and_loses_its_tokens() {
        let endpoint =
            url::Url::parse("https://push.example.com/v2/short-token?key=k1234567").expect("a URL");
        assert_eq!(
            redact(
                br#"{"code":403,"errno":109,"message":"BadJwtToken for /v2/short-token k1234567"}"#,
                &endpoint
            ),
            r#"{"code":403,"errno":109,"message":"BadJwtToken for /v2/[redacted] [redacted]"}"#
        );
        assert_eq!(
            redact(
                format!("no {} here", "aB3-".repeat(9)).as_bytes(),
                &endpoint
            ),
            "no [redacted] here"
        );
        assert_eq!(redact("word ".repeat(200).as_bytes(), &endpoint).len(), 300);
    }

    /// The endpoint's parts and the answer are both chosen elsewhere: the
    /// work and the output stay small whatever they are.
    #[test]
    fn redacting_a_response_is_bounded() {
        // Parts found in the replacement itself, over and over.
        let endpoint = format!("https://push.example.com/{}", "redacted/".repeat(200));
        let endpoint = url::Url::parse(&endpoint).expect("a URL");
        assert_eq!(
            redact(b"was redacted here", &endpoint),
            "was [redacted] here"
        );

        // Nothing past the cut is looked at, and a run the cut goes through
        // is left out even though what remains of it is short.
        let mut response = " ".repeat(MAX_PUSH_RESPONSE_BYTES - 5) + "abcdefgh";
        response = response.replacen(' ', "x", 1) + &" more".repeat(1_000_000);
        let logged = redact(response.as_bytes(), &endpoint);
        assert_eq!(logged.len(), MAX_LOGGED_RESPONSE_CHARS);
        let token = "a".repeat(MAX_PUSH_RESPONSE_BYTES - 6) + " " + "abcdefgh";
        assert_eq!(redact(token.as_bytes(), &endpoint), "[redacted] [redacted]");

        // Bytes that are not UTF-8, cut or not.
        assert_eq!(redact(&[0xff, b' ', 0xc3], &endpoint), "\u{fffd} \u{fffd}");
        redact(&[0xc3; 10_000], &endpoint);
    }

    // A real (freshly generated, single-purpose-for-this-test) P-256 EC
    // private key, `openssl ecparam -name prime256v1 -genkey -noout`
    // output verbatim -- signing needs a real,
    // parseable SEC1 EC key to get past signature-building and actually
    // reach the network call this test means to exercise; a bogus/empty
    // string would fail at `VapidKey::parse`, before
    // `PUSH_SEND_TIMEOUT` is ever in play, and the test would pass for the
    // wrong reason.
    pub(crate) const TEST_VAPID_PRIVATE_KEY_PEM: &str = "-----BEGIN EC PRIVATE KEY-----
MHcCAQEEINajp+9GEKgTlNQuPdFvXAHS31oSZgBg8YnjOLkOKSkVoAoGCCqGSM49
AwEHoUQDQgAEZGCEGdhU+lVKPN9eP0esU1lUjQS/QenHXBw2+YsPSjQ28Tq+6trX
MyG+KKTT16anfp8nwB3M0QVuDOSRKYCrdw==
-----END EC PRIVATE KEY-----
";

    /// [`TEST_VAPID_PRIVATE_KEY_PEM`], parsed the way `main` parses the
    /// configured key.
    pub(crate) fn test_vapid_key() -> VapidKey {
        VapidKey::parse(TEST_VAPID_PRIVATE_KEY_PEM).expect("test key parses")
    }

    // A real, correctly-shaped P-256 uncompressed point (65 bytes, leading
    // 0x04) / 16-byte auth secret, base64url-no-padding -- same reasoning
    // as `TEST_VAPID_PRIVATE_KEY_PEM` above: the AES-128-GCM encryption
    // step needs real-shaped key material to get past message
    // building and actually reach the network call.
    pub(crate) const TEST_P256DH: &str =
        "BElgNxkQ0haRG9SKY_JeamLar9TZiJi-17S3_yCr7BfS8e2CU0ahMb3FiZEfdtvc-cdK2euyDsiOYvbsRdrZ7ug";
    pub(crate) const TEST_AUTH: &str = "sXOd9HnSDnFaPZIqFzICvw";

    /// M2 regression (2026-09 security/bug review): before this fix,
    /// nothing bounded a send, so a subscription endpoint that
    /// accepted the connection and then never responded (exactly what an
    /// authenticated user's own tarpit server can do on demand, per
    /// `PUSH_SEND_TIMEOUT`'s own doc comment) hung this call forever,
    /// stalling the whole notification cycle for every user behind it.
    ///
    /// Runs in REAL time with a short injected per-attempt timeout against
    /// a local server that reads the request and never answers. An earlier
    /// version used a paused tokio clock with the real 15s timeout and was
    /// flaky: this test does real TCP IO, and paused time auto-advances
    /// while the runtime waits on that IO.
    ///
    /// The timed-out attempt is not retried (DS-386): the push service may
    /// have accepted it. The attempt count proves that whatever the
    /// timing; the server's count of requests may be 0 on a loaded machine
    /// (the timeout fired before the request arrived) but never 2.
    #[tokio::test]
    async fn a_hanging_push_endpoint_times_out_and_is_not_retried() {
        const TEST_PER_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
        let server = SilentServer::start(Silence::Hang).await;

        let (outcome, attempts) = send_with_retries(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &server.subscription(),
            &payload(),
            test_options(),
            TEST_PER_ATTEMPT_TIMEOUT,
        )
        .await;

        assert_eq!(
            outcome,
            SendOutcome::TimedOut,
            "a send whose response never arrives must time out -- reported as TimedOut so \
             push_queue can count it towards pruning -- not hang this call forever"
        );
        assert_eq!(attempts, 1, "a timed-out attempt is not retried");
        assert!(server.requests() <= 1, "{} requests", server.requests());
    }

    /// A connection that fails after the request was sent (the server read
    /// it and hung up without answering) is `Unknown` and not retried: the
    /// push service may have accepted it, so a retry could deliver it
    /// twice (DS-386). Deterministic: the server always reads the whole
    /// request before closing, so exactly one arrives.
    #[tokio::test]
    async fn a_connection_lost_after_the_request_is_unknown_and_not_retried() {
        let server = SilentServer::start(Silence::HangUp).await;

        let (outcome, attempts) = send_with_retries(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &server.subscription(),
            &payload(),
            test_options(),
            TEST_GENEROUS_TIMEOUT,
        )
        .await;

        assert_eq!(outcome, SendOutcome::Unknown);
        assert_eq!(attempts, 1);
        assert_eq!(server.requests(), 1);
    }

    /// A connect failure never sent the request, so it is retried, up to
    /// `MAX_ATTEMPTS` in all. The port is one nothing listens on: bound,
    /// then closed.
    #[tokio::test]
    async fn a_connect_failure_is_retried() {
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            listener.local_addr().expect("addr").port()
        };
        let subscription = PushSubscriptionRow {
            id: 1,
            endpoint: format!("http://127.0.0.1:{port}/push-endpoint"),
            p256dh: TEST_P256DH.to_string(),
            auth: TEST_AUTH.to_string(),
        };

        let (outcome, attempts) = send_with_retries(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &subscription,
            &payload(),
            test_options(),
            TEST_GENEROUS_TIMEOUT,
        )
        .await;

        assert_eq!(outcome, SendOutcome::TransientFailure);
        assert_eq!(attempts, MAX_ATTEMPTS);
    }

    /// A 5xx or 429 is the push service saying it did not take the push,
    /// so it is retried; another 4xx would only fail again, so it is not.
    /// A 201 needs no body read to count as sent.
    #[tokio::test]
    async fn only_a_server_error_or_429_is_retried() {
        for (status, outcome, attempts) in [
            (503, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (500, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (429, SendOutcome::TransientFailure, MAX_ATTEMPTS),
            (400, SendOutcome::TransientFailure, 1),
            (413, SendOutcome::TransientFailure, 1),
            (401, SendOutcome::Unauthorized, 1),
            (403, SendOutcome::TransientFailure, 1),
            (404, SendOutcome::Expired, 1),
            (410, SendOutcome::Expired, 1),
            (201, SendOutcome::Sent, 1),
        ] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .respond_with(wiremock::ResponseTemplate::new(status))
                .expect(u64::from(attempts))
                .mount(&server)
                .await;
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/push-endpoint", server.uri()),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            };
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let local = metrics::set_default_local_recorder(&recorder);
            let sent = send_with_retries(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &subscription,
                &payload(),
                test_options(),
                TEST_GENEROUS_TIMEOUT,
            )
            .await;
            drop(local);
            assert_eq!(sent, (outcome, attempts), "status {status}");

            // Every refused attempt is counted, under its own status.
            let scrape = recorder.handle().render();
            let counted: Vec<&str> = scrape
                .lines()
                .filter(|line| line.contains("push_refused_total{"))
                .collect();
            let label = match status {
                201 => None,
                500..=599 => Some("5xx".to_string()),
                _ => Some(status.to_string()),
            };
            let expected: Vec<String> = label
                .iter()
                .map(|label| refused_series("other", label, attempts))
                .collect();
            assert_eq!(counted, expected, "status {status}");
        }
    }

    /// Per-attempt timeout for tests that are not about the timeout: far
    /// beyond anything a local server needs, so a loaded CI runner can't
    /// turn a slow attempt into a `TimedOut`.
    const TEST_GENEROUS_TIMEOUT: Duration = Duration::from_secs(60);

    /// What a [`SilentServer`] does after reading a request.
    #[derive(Clone, Copy)]
    enum Silence {
        /// Keep the connection open and never answer.
        Hang,
        /// Close the connection without answering.
        HangUp,
    }

    /// A local HTTP/1 server that reads whole requests and never answers
    /// them, counting the requests it read.
    struct SilentServer {
        port: u16,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }

    impl SilentServer {
        async fn start(silence: Silence) -> Self {
            use tokio::io::AsyncReadExt as _;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let port = listener.local_addr().expect("addr").port();
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = Arc::clone(&requests);
            let task = tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((mut stream, _)) = listener.accept().await {
                    let mut request = Vec::new();
                    let mut buf = [0_u8; 4096];
                    while !whole_request(&request) {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    if whole_request(&request) {
                        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    match silence {
                        Silence::Hang => held.push(stream),
                        Silence::HangUp => drop(stream),
                    }
                }
            });
            Self {
                port,
                requests,
                task,
            }
        }

        fn subscription(&self) -> PushSubscriptionRow {
            PushSubscriptionRow {
                id: 1,
                endpoint: format!("http://127.0.0.1:{}/push-endpoint", self.port),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            }
        }

        fn requests(&self) -> usize {
            self.requests.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl Drop for SilentServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// Whether `request` holds a whole HTTP/1 request: its headers and a
    /// `content-length` body.
    fn whole_request(request: &[u8]) -> bool {
        let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
            return false;
        };
        let headers = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
        let length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        request.len() >= end + 4 + length
    }

    /// L9 follow-up: the send path's OWN connector refuses a name that
    /// resolves to loopback, independently of `send_to_subscription`'s
    /// up-front `validate_outbound_url` (which this entry point skips) --
    /// so a rebinding name that passed that check can't be dialled at a
    /// private address on the second resolution. The mock listens on
    /// 127.0.0.1; addressing it as `localhost` must never reach it.
    #[tokio::test]
    async fn the_send_connector_refuses_a_name_that_resolves_to_loopback() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(201))
            .expect(0)
            .mount(&server)
            .await;

        let port = server.address().port();
        let subscription = PushSubscriptionRow {
            id: 1,
            endpoint: format!("http://localhost:{port}/push-endpoint"),
            p256dh: TEST_P256DH.to_string(),
            auth: TEST_AUTH.to_string(),
        };

        let outcome = send_to_subscription_with_timeout(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &subscription,
            &payload(),
            test_options(),
            TEST_GENEROUS_TIMEOUT,
        )
        .await;

        assert_eq!(outcome, SendOutcome::TransientFailure);
    }

    /// A 201 is Sent and a 410 is Expired, through the entry point without
    /// the retry count.
    #[tokio::test]
    async fn the_reqwest_transport_classifies_success_and_gone() {
        for (status, expected) in [(201, SendOutcome::Sent), (410, SendOutcome::Expired)] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .and(wiremock::matchers::header("content-encoding", "aes128gcm"))
                .respond_with(wiremock::ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/push-endpoint", server.uri()),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            };
            let outcome = send_to_subscription_with_timeout(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &subscription,
                &payload(),
                test_options(),
                TEST_GENEROUS_TIMEOUT,
            )
            .await;
            assert_eq!(outcome, expected, "status {status}");
        }
    }

    fn test_options() -> DeliveryOptions {
        DeliveryOptions {
            ttl_secs: DEFAULT_PUSH_TTL_SECS,
            urgency: Urgency::Normal,
        }
    }

    /// Every push carries its `TTL` and `Urgency` headers, so a push
    /// service drops it after the TTL.
    #[tokio::test]
    async fn a_push_carries_its_ttl_and_urgency() {
        for (options, ttl, urgency) in [
            (test_options(), "3600", "normal"),
            (
                DeliveryOptions {
                    ttl_secs: 600,
                    urgency: Urgency::High,
                },
                "600",
                "high",
            ),
        ] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .and(wiremock::matchers::header("ttl", ttl))
                .and(wiremock::matchers::header("urgency", urgency))
                .respond_with(wiremock::ResponseTemplate::new(201))
                .expect(1)
                .mount(&server)
                .await;
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/push-endpoint", server.uri()),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            };
            let outcome = send_to_subscription_with_timeout(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &subscription,
                &payload(),
                options,
                TEST_GENEROUS_TIMEOUT,
            )
            .await;
            assert_eq!(outcome, SendOutcome::Sent, "{options:?}");
        }
    }

    /// Every push's `Topic` is the hash of its tag ([`topic_for`]), so a push
    /// service holding one for an offline phone replaces it with a newer one
    /// (a moved leave-by, a resend after an unknown outcome), whatever the
    /// tag's length or characters.
    #[tokio::test]
    async fn every_push_sends_the_hash_of_its_tag_as_its_topic() {
        for (tag, topic) in [
            (
                "journey-leg-leave-l_0123456789abcdef0123456789abcdef",
                Some("SZJFQZL9q-sowY8RQBWt0kWxgeAqWmPe"),
            ),
            (
                "train-t_0123456789abcdef0123456789abcdef",
                Some("rtQk5a5fLp5Vv-O59pif9H3jc9KIMQKO"),
            ),
            ("line-victoria", Some("OYxAVAiQ0Q7rUDE9TZ5TBVKHXUbwkod2")),
            ("", None),
        ] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .and(wiremock::matchers::header("ttl", "480"))
                .and(wiremock::matchers::header("urgency", "high"))
                .respond_with(wiremock::ResponseTemplate::new(201))
                .expect(1)
                .mount(&server)
                .await;
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/push-endpoint", server.uri()),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            };
            let payload = NotificationPayload {
                tag: tag.to_string(),
                ..payload()
            };
            let options = DeliveryOptions {
                ttl_secs: 480,
                urgency: Urgency::High,
            };
            let outcome = send_to_subscription_with_timeout(
                &push_http_client(),
                &test_vapid_key(),
                "mailto:test@example.com",
                &subscription,
                &payload,
                options,
                TEST_GENEROUS_TIMEOUT,
            )
            .await;
            assert_eq!(outcome, SendOutcome::Sent, "{tag}");
            let requests = server.received_requests().await.expect("requests");
            let sent = requests[0]
                .headers
                .get("topic")
                .map(|value| value.to_str().unwrap().to_string());
            assert_eq!(sent.as_deref(), topic, "{tag}");
        }
    }

    /// DS-534: a topic is exactly 32 characters of the URL-safe base64
    /// alphabet for any tag, the same for the same tag, different for
    /// different ones, and never the tag or the id in it.
    #[test]
    fn a_topic_is_32_url_safe_characters_deterministic_and_distinct_per_tag() {
        let tags = [
            "train-t_0123456789abcdef0123456789abcdef",
            "train-t_0123456789abcdef0123456789abcdee",
            "journey-leg-skip-l_0123456789abcdef0123456789abcdef",
            "journey-leg-unmatched-l_0123456789abcdef0123456789abcdef",
            "journey-leg-leave-l_0123456789abcdef0123456789abcdef",
            "journey-break-j_0123456789abcdef0123456789abcdef",
            "line-victoria",
            "regular-summary-2026-11-09",
            "a",
            "has a space and \u{e9}",
        ];
        let mut seen = std::collections::HashSet::new();
        for tag in tags {
            let topic = topic_for(tag).expect("a topic");
            assert_eq!(topic.len(), 32, "{tag}");
            assert!(
                topic
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "{tag}: {topic}"
            );
            assert_eq!(topic_for(tag).as_deref(), Some(topic.as_str()), "{tag}");
            assert_ne!(topic, tag, "{tag}");
            assert!(!topic.contains("0123456789"), "{tag}: {topic}");
            assert!(seen.insert(topic), "{tag} collides");
        }
        assert_eq!(topic_for(""), None);
    }

    #[test]
    fn a_topic_is_the_prefix_of_the_unpadded_url_safe_sha256() {
        assert_eq!(
            topic_for("train-t_0123456789abcdef0123456789abcdef").as_deref(),
            Some("rtQk5a5fLp5Vv-O59pif9H3jc9KIMQKO")
        );
        assert_eq!(
            topic_for("line-victoria").as_deref(),
            Some("OYxAVAiQ0Q7rUDE9TZ5TBVKHXUbwkod2")
        );
    }

    #[test]
    fn renotify_is_in_the_payload_only_when_set() {
        let plain = serde_json::to_value(payload()).unwrap();
        assert!(plain.get("renotify").is_none());
        let moved = serde_json::to_value(NotificationPayload {
            renotify: true,
            ..payload()
        })
        .unwrap();
        assert_eq!(moved["renotify"], serde_json::json!(true));
    }

    #[test]
    fn an_until_ttl_counts_down_to_its_deadline_and_stops_at_its_cap() {
        let now = chrono::Utc::now();
        let until = Ttl::Until {
            deadline: now + chrono::Duration::seconds(300),
            max_secs: 900,
        };
        assert_eq!(until.secs_at(3600, now), 300);
        assert_eq!(until.secs_at(3600, now - chrono::Duration::hours(1)), 900);
        assert_eq!(until.secs_at(3600, now + chrono::Duration::hours(1)), 0);
        assert_eq!(Ttl::Configured.secs_at(3600, now), 3600);
        assert_eq!(Ttl::Fixed(60).secs_at(3600, now), 60);
    }

    /// `Pusher` sends a `Ttl::Configured` class with its configured TTL
    /// and a `Ttl::Fixed` one with the class's own.
    #[tokio::test]
    async fn the_pusher_sends_its_configured_ttl_unless_the_class_fixes_one() {
        for (class, ttl, urgency) in [
            (
                PushClass {
                    urgency: Urgency::High,
                    ttl: Ttl::Configured,
                },
                "120",
                "high",
            ),
            (
                PushClass {
                    urgency: Urgency::Normal,
                    ttl: Ttl::Fixed(2_419_200),
                },
                "2419200",
                "normal",
            ),
        ] {
            let server = wiremock::MockServer::start().await;
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .and(wiremock::matchers::header("ttl", ttl))
                .and(wiremock::matchers::header("urgency", urgency))
                .respond_with(wiremock::ResponseTemplate::new(201))
                .expect(1)
                .mount(&server)
                .await;
            let pusher = Pusher {
                ttl_secs: 120,
                ..Pusher::for_local_tests(TEST_GENEROUS_TIMEOUT)
            };
            let subscription = PushSubscriptionRow {
                id: 1,
                endpoint: format!("{}/push-endpoint", server.uri()),
                p256dh: TEST_P256DH.to_string(),
                auth: TEST_AUTH.to_string(),
            };
            assert_eq!(
                pusher.send(&subscription, &payload(), class).await,
                SendOutcome::Sent,
                "{class:?}"
            );
        }
    }

    fn payload() -> NotificationPayload {
        NotificationPayload {
            title: "title".to_string(),
            body: "body".to_string(),
            url: "https://example.com/".to_string(),
            tag: "tag".to_string(),
            renotify: false,
        }
    }

    /// **L9 regression test.** A subscription whose `endpoint` resolves to
    /// a private/internal address at SEND time -- imagine it passed
    /// `crates/api`'s registration-time check when the DNS name still
    /// pointed at a public IP, then got rebound -- must never reach the
    /// real web-push send at all: `send_to_subscription` has to catch it
    /// and refuse, not merely rely on `crates/api` having caught it once
    /// in the past. Using a bare private IPv4 literal (not a hostname)
    /// means this needs no real DNS/network access to fail the check --
    /// `ds_runtime::outbound_endpoint_guard::validate_outbound_url` parses an
    /// IP literal locally.
    #[tokio::test]
    async fn refuses_to_send_when_the_endpoint_now_resolves_to_a_private_address() {
        let subscription = PushSubscriptionRow {
            id: 1,
            endpoint: "https://10.0.0.7/push".to_string(),
            p256dh: "p256dh".to_string(),
            auth: "auth".to_string(),
        };

        let outcome = send_to_subscription(
            &push_http_client(),
            &test_vapid_key(),
            "mailto:test@example.com",
            &subscription,
            &payload(),
            test_options(),
        )
        .await;

        assert_eq!(
            outcome,
            SendOutcome::TransientFailure,
            "a send-time-disallowed endpoint must be refused before any VAPID/web-push work \
             happens, and must not be classified as Expired (it might be a transient resolver \
             blip, not a genuinely dead subscription)"
        );
    }
}
