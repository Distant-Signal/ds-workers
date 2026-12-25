//! What the notifier remembers and counts about the push services it sends
//! to: which of them have accepted a push from this process, and how often
//! each kind refuses one.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

/// The push services (by origin) that have accepted a push signed with the
/// key this process runs with, each with the subscription it last accepted
/// one for, so that a 401 for another subscription there can be taken as
/// being about that subscription.
///
/// A 401 can mean one subscription is bound to another VAPID key, but it is
/// also what every subscription gets when our signing, our clock or the
/// push service is at fault, and deleting a subscription can only be undone
/// by its browser. So an accepted push vouches for one deletion at most,
/// and never for that of the subscription it went to: one that was accepted
/// and then refused has met a fault, not another key.
///
/// In memory only: a restart (and so a new key) starts with nothing
/// accepted.
#[derive(Default)]
pub(crate) struct AcceptedOrigins(Mutex<HashMap<String, i64>>);

/// Endpoints are chosen by users, so the map is bounded. A push service
/// that doesn't fit is never deleted from on a 401, which is the safe side.
const MAX_ORIGINS: usize = 1024;

impl AcceptedOrigins {
    /// Records that `endpoint`'s push service accepted a push for
    /// `subscription_id`.
    pub(crate) fn insert(&self, endpoint: &str, subscription_id: i64) {
        let Some(origin) = origin(endpoint) else {
            return;
        };
        let mut origins = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if origins.len() < MAX_ORIGINS || origins.contains_key(&origin) {
            origins.insert(origin, subscription_id);
        }
    }

    /// Whether a 401 for `subscription_id` may delete it: `endpoint`'s push
    /// service has accepted a push for another subscription. Either way the
    /// accepted push is used up; if it was this subscription's own, it no
    /// longer shows that the push service accepts what we send.
    pub(crate) fn take(&self, endpoint: &str, subscription_id: i64) -> bool {
        origin(endpoint)
            .and_then(|origin| {
                self.0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&origin)
            })
            .is_some_and(|accepted| accepted != subscription_id)
    }
}

fn origin(endpoint: &str) -> Option<String> {
    let origin = url::Url::parse(endpoint).ok()?.origin();
    origin.is_tuple().then(|| origin.ascii_serialization())
}

/// Every `service` label of the metrics below.
const SERVICES: [&str; 5] = ["apple", "google", "microsoft", "mozilla", "other"];

/// The `service` label of `endpoint`'s push service: one of a fixed few,
/// since a user can register any host.
pub(crate) fn service(endpoint: &str) -> &'static str {
    let host = url::Url::parse(endpoint)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_default();
    let is_under = |domain: &str| {
        host.strip_suffix(domain)
            .is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
    };
    if is_under("push.apple.com") {
        "apple"
    } else if is_under("fcm.googleapis.com") {
        "google"
    } else if is_under("notify.windows.com") {
        "microsoft"
    } else if is_under("push.services.mozilla.com") {
        "mozilla"
    } else {
        "other"
    }
}

/// The `status` label for an answer: the statuses with a meaning of their
/// own, and the rest by class.
fn status_label(status: u16) -> &'static str {
    match status {
        400 => "400",
        401 => "401",
        403 => "403",
        404 => "404",
        410 => "410",
        413 => "413",
        429 => "429",
        402..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

/// Counts one subscription deleted, by why.
pub(crate) fn count_pruned(endpoint: &str, reason: &'static str) {
    pruned_counter(service(endpoint), reason).increment(1);
}

/// Counts one push refused with a 401 whose subscription was kept. A kept
/// subscription is refused again each time its notification is re-decided,
/// so this counts refusals, not subscriptions.
pub(crate) fn count_refused_unpruned(endpoint: &str) {
    refused_unpruned_counter(service(endpoint)).increment(1);
}

/// Counts one attempt a push service answered with anything but a success.
pub(crate) fn count_refused(endpoint: &str, status: u16) {
    refused_counter(service(endpoint), status_label(status)).increment(1);
}

/// Registers at 0 every deletion and kept-refusal series, and the refusals
/// the chart alerts on, so `increase()` sees the first of each.
pub(crate) fn register_metrics() {
    for service in SERVICES {
        for reason in PRUNED_REASONS {
            pruned_counter(service, reason).increment(0);
        }
        refused_unpruned_counter(service).increment(0);
        for status in ["401", "403"] {
            refused_counter(service, status).increment(0);
        }
    }
}

/// Every `reason` label of `notifier_push_subscription_pruned_total`.
const PRUNED_REASONS: [&str; 3] = ["expired", "unauthorized", "timeouts"];

fn pruned_counter(service: &'static str, reason: &'static str) -> metrics::Counter {
    metrics::counter!(
        ds_runtime::metrics::metric_name("notifier_push_subscription_pruned_total"),
        "service" => service,
        "reason" => reason
    )
}

fn refused_unpruned_counter(service: &'static str) -> metrics::Counter {
    metrics::counter!(
        ds_runtime::metrics::metric_name("notifier_push_refused_unpruned_total"),
        "service" => service
    )
}

fn refused_counter(service: &'static str, status: &'static str) -> metrics::Counter {
    metrics::counter!(
        ds_runtime::metrics::metric_name("notifier_push_refused_total"),
        "service" => service,
        "status" => status
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The rendered line of one `notifier_push_refused_total` series.
    pub(crate) fn refused_series(service: &str, status: &str, count: u32) -> String {
        format!(
            "{}{{service=\"{service}\",status=\"{status}\"}} {count}",
            ds_runtime::metrics::metric_name("notifier_push_refused_total")
        )
    }

    #[test]
    fn an_accepted_push_vouches_for_one_other_subscription_at_its_origin() {
        let accepted = AcceptedOrigins::default();
        assert!(!accepted.take("https://push.example/a", 1), "nothing yet");

        accepted.insert("https://push.example/a", 1);
        assert!(!accepted.take("https://other.example/a", 2));
        assert!(!accepted.take("https://push.example:8443/a", 2));
        assert!(accepted.take("https://PUSH.example:443/c", 2));
        assert!(!accepted.take("https://push.example/d", 3), "used up");
    }

    #[test]
    fn an_accepted_push_never_vouches_for_its_own_subscription() {
        let accepted = AcceptedOrigins::default();
        accepted.insert("https://push.example/a", 1);
        assert!(!accepted.take("https://push.example/a", 1));
        assert!(
            !accepted.take("https://push.example/b", 2),
            "refused since it was accepted"
        );

        accepted.insert("https://push.example/a", 1);
        accepted.insert("https://push.example/b", 2);
        assert!(accepted.take("https://push.example/a", 1));
    }

    #[test]
    fn an_endpoint_without_an_origin_vouches_for_nothing() {
        let accepted = AcceptedOrigins::default();
        for endpoint in ["not a url", "data:text/plain,x"] {
            accepted.insert(endpoint, 1);
            assert!(!accepted.take(endpoint, 2));
        }
    }

    #[test]
    fn the_origins_are_bounded() {
        let accepted = AcceptedOrigins::default();
        for n in 0..=MAX_ORIGINS {
            accepted.insert(&format!("https://push{n}.example/"), 1);
        }
        // A known one is still updated when the map is full.
        accepted.insert("https://push0.example/", 2);
        assert!(!accepted.take("https://push0.example/", 2));
        assert!(accepted.take("https://push1.example/", 2));
        assert!(!accepted.take(&format!("https://push{MAX_ORIGINS}.example/"), 2));
    }

    #[test]
    fn a_refusal_is_counted_by_service_and_status() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || {
            count_refused("https://web.push.apple.com/x", 403);
            count_refused("https://fcm.googleapis.com/fcm/send/x", 401);
            count_refused("https://fcm.googleapis.com/fcm/send/y", 401);
            count_refused("https://push.example/x", 418);
        });
        let rendered = recorder.handle().render();
        for (service, status, count) in [
            ("apple", "403", 1),
            ("google", "401", 2),
            ("other", "4xx", 1),
        ] {
            let series = refused_series(service, status, count);
            assert!(rendered.lines().any(|line| line == series), "{rendered}");
        }
        assert!(!rendered.contains("example"), "no endpoint in a label");
    }

    #[test]
    fn labels_come_from_a_fixed_set() {
        for (endpoint, expected) in [
            ("https://web.push.apple.com/x", "apple"),
            ("https://fcm.googleapis.com/fcm/send/x", "google"),
            (
                "https://wns2-par02p.notify.windows.com/w/?token=x",
                "microsoft",
            ),
            (
                "https://updates.push.services.mozilla.com/wpush/v2/x",
                "mozilla",
            ),
            ("https://push.example/x", "other"),
            ("https://notpush.apple.com.example/x", "other"),
            ("https://evilfcm.googleapis.com/x", "other"),
            ("not a url", "other"),
        ] {
            assert_eq!(service(endpoint), expected, "{endpoint}");
            assert!(SERVICES.contains(&expected));
        }
        for (status, expected) in [
            (401, "401"),
            (403, "403"),
            (402, "4xx"),
            (418, "4xx"),
            (503, "5xx"),
            (301, "other"),
        ] {
            assert_eq!(status_label(status), expected);
        }
    }
}
