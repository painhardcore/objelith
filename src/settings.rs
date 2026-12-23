//! Remote servers, tiers and event targets, and the general settings in `GENERAL`. They come
//! from `OBJELITH_REMOTE_*`, `OBJELITH_TIER_*`, `OBJELITH_NOTIFY_*` and those settings, in the
//! environment or added through the admin API. Added settings are stored through Raft
//! (`Store::settings`), so every node applies a change; connections without a restart, general
//! settings as `GENERAL` says. The admin API can't change a setting the environment sets.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::s3::State;
use crate::{notify, replicate};

/// Settings by name.
pub type Vars = BTreeMap<String, String>;

/// The kinds of connection the admin API adds, each with its fields and the setting each one
/// sets, `OBJELITH_<setting>_<id>`. The first field names the connection.
const KINDS: &[(&str, &[(&str, &str)])] = &[
    ("remote", &[("endpoint", "REMOTE_ENDPOINT"), ("access_key", "REMOTE_ACCESS_KEY"), ("secret_key", "REMOTE_SECRET_KEY")]),
    ("tier", &[("arn", "TIER")]),
    ("webhook", &[("endpoint", "NOTIFY_WEBHOOK_ENDPOINT"), ("auth_token", "NOTIFY_WEBHOOK_AUTH_TOKEN")]),
    (
        "kafka",
        &[
            ("brokers", "NOTIFY_KAFKA_BROKERS"),
            ("topic", "NOTIFY_KAFKA_TOPIC"),
            ("tls", "NOTIFY_KAFKA_TLS"),
            ("sasl_username", "NOTIFY_KAFKA_SASL_USERNAME"),
            ("sasl_password", "NOTIFY_KAFKA_SASL_PASSWORD"),
            ("sasl_mechanism", "NOTIFY_KAFKA_SASL_MECHANISM"),
        ],
    ),
    (
        "nats",
        &[
            ("address", "NOTIFY_NATS_ADDRESS"),
            ("subject", "NOTIFY_NATS_SUBJECT"),
            ("tls", "NOTIFY_NATS_TLS"),
            ("token", "NOTIFY_NATS_TOKEN"),
            ("username", "NOTIFY_NATS_USERNAME"),
            ("password", "NOTIFY_NATS_PASSWORD"),
            ("jetstream", "NOTIFY_NATS_JETSTREAM"),
        ],
    ),
    (
        "mqtt",
        &[
            ("address", "NOTIFY_MQTT_ADDRESS"),
            ("topic", "NOTIFY_MQTT_TOPIC"),
            ("qos", "NOTIFY_MQTT_QOS"),
            ("tls", "NOTIFY_MQTT_TLS"),
            ("username", "NOTIFY_MQTT_USERNAME"),
            ("password", "NOTIFY_MQTT_PASSWORD"),
        ],
    ),
    (
        "redis",
        &[
            ("address", "NOTIFY_REDIS_ADDRESS"),
            ("key", "NOTIFY_REDIS_KEY"),
            ("format", "NOTIFY_REDIS_FORMAT"),
            ("tls", "NOTIFY_REDIS_TLS"),
            ("username", "NOTIFY_REDIS_USERNAME"),
            ("password", "NOTIFY_REDIS_PASSWORD"),
        ],
    ),
    (
        "postgres",
        &[
            ("address", "NOTIFY_POSTGRES_ADDRESS"),
            ("database", "NOTIFY_POSTGRES_DATABASE"),
            ("table", "NOTIFY_POSTGRES_TABLE"),
            ("format", "NOTIFY_POSTGRES_FORMAT"),
            ("tls", "NOTIFY_POSTGRES_TLS"),
            ("username", "NOTIFY_POSTGRES_USERNAME"),
            ("password", "NOTIFY_POSTGRES_PASSWORD"),
        ],
    ),
    (
        "amqp",
        &[
            ("address", "NOTIFY_AMQP_ADDRESS"),
            ("vhost", "NOTIFY_AMQP_VHOST"),
            ("exchange", "NOTIFY_AMQP_EXCHANGE"),
            ("exchange_type", "NOTIFY_AMQP_EXCHANGE_TYPE"),
            ("routing_key", "NOTIFY_AMQP_ROUTING_KEY"),
            ("tls", "NOTIFY_AMQP_TLS"),
            ("username", "NOTIFY_AMQP_USERNAME"),
            ("password", "NOTIFY_AMQP_PASSWORD"),
        ],
    ),
];

/// A connection's fields and the settings they set; None for an unknown kind.
pub fn fields(kind: &str, id: &str) -> Option<Vec<(&'static str, String)>> {
    let (_, fields) = KINDS.iter().find(|(k, _)| *k == kind)?;
    Some(fields.iter().map(|(field, setting)| (*field, format!("OBJELITH_{setting}_{id}"))).collect())
}

/// A general setting the admin API can change.
pub struct General {
    pub name: &'static str,
    pub about: &'static str,
    /// What applies when it is not set.
    pub default: &'static str,
    /// Whether a change applies without a restart.
    pub live: bool,
    /// Whether a value must be a positive number.
    pub number: bool,
}

pub const GENERAL: &[General] = &[
    General { name: "OBJELITH_REGION", about: "The region bucket locations report; creating a bucket in another is refused", default: "us-east-1", live: true, number: false },
    General { name: "OBJELITH_WEBSITE_DOMAIN", about: "Serves bucket websites at <bucket>.<domain>", default: "", live: true, number: false },
    General { name: "OBJELITH_METRICS_TOKEN", about: "A bearer token that may read /metrics without signing", default: "", live: true, number: false },
    General { name: "OBJELITH_RATE_BUCKET", about: "Requests per second the cluster serves a bucket without a rate limit of its own", default: "", live: true, number: true },
    General { name: "OBJELITH_RATE_KEY", about: "Requests per second the cluster serves an access key without a rate limit of its own", default: "", live: true, number: true },
    General { name: "OBJELITH_RATE_ANONYMOUS", about: "Requests per second the cluster serves one client address that does not sign", default: "", live: true, number: true },
    General { name: "OBJELITH_SCRUB_MIBPS", about: "How fast scrubbing reads, in MiB/s", default: "64", live: true, number: true },
    General { name: "OBJELITH_ACCESS_LOG_SECS", about: "How often access logs are written to their target buckets, in seconds", default: "300", live: false, number: true },
    General { name: "OBJELITH_AUDIT_BUCKET", about: "A bucket that keeps a copy of every audit record", default: "", live: false, number: false },
    General { name: "OBJELITH_AUDIT_BUCKET_SECS", about: "How often audit records are written to the audit bucket, in seconds", default: "60", live: false, number: true },
    General { name: "OBJELITH_OIDC_ISSUER", about: "Single sign-on: the OpenID Connect issuer's URL; empty turns sign-on off", default: "", live: true, number: false },
    General { name: "OBJELITH_OIDC_CLIENT_ID", about: "Single sign-on: this server's client id at the issuer", default: "", live: true, number: false },
    General { name: "OBJELITH_OIDC_CLIENT_SECRET", about: "Single sign-on: the client secret, for issuers that require one", default: "", live: true, number: false },
    General { name: "OBJELITH_OIDC_CLAIM", about: "Single sign-on: the ID token claim that names the user's policies", default: "policy", live: true, number: false },
    General { name: "OBJELITH_OIDC_POLICY", about: "Single sign-on: policies, comma-separated, for tokens whose claim names none of this server's", default: "", live: true, number: false },
    General { name: "OBJELITH_OIDC_SCOPES", about: "Single sign-on: the scopes the console asks for", default: "openid profile email", live: true, number: false },
    General { name: "OBJELITH_OIDC_REDIRECT_URI", about: "Single sign-on: the console's callback URL as the browser sees it, behind a reverse proxy", default: "", live: true, number: false },
];

/// Whether a setting configures a remote, tier or event target, or is a general one.
pub fn changeable(name: &str) -> bool {
    ["OBJELITH_REMOTE_", "OBJELITH_TIER_", "OBJELITH_NOTIFY_"].iter().any(|k| name.len() > k.len() && name.starts_with(k)) || GENERAL.iter().any(|g| g.name == name)
}

/// The settings last loaded: the environment's and the stored ones.
static CURRENT: RwLock<Vars> = RwLock::new(BTreeMap::new());

/// Hot-path settings cached as atomics/parsed values, updated in `Connections::apply`.
/// Until `apply` has run (e.g. in unit tests), callers fall back to `var`.
static APPLIED: AtomicBool = AtomicBool::new(false);
static HAS_WEBSITE_DOMAIN: AtomicBool = AtomicBool::new(false);
static WEBSITE_DOMAIN: RwLock<Option<String>> = RwLock::new(None);
static HAS_SITE: AtomicBool = AtomicBool::new(false);
/// Stored as `rate as u64 + 1`, with `0` meaning unset.
static RATE_BUCKET: AtomicU64 = AtomicU64::new(0);
static RATE_KEY: AtomicU64 = AtomicU64::new(0);
static RATE_ANON: AtomicU64 = AtomicU64::new(0);

fn parse_rate_opt(v: Option<&str>) -> u64 {
    v.and_then(|s| s.parse::<f64>().ok()).map_or(0, |n| (n.ceil() as u32) as u64 + 1)
}

/// Cached `OBJELITH_WEBSITE_DOMAIN` (trimmed & lowercased), without touching env or `CURRENT`
/// locks on the common path where no website domain is set.
pub fn website_domain() -> Option<String> {
    if APPLIED.load(Ordering::Acquire) {
        if !HAS_WEBSITE_DOMAIN.load(Ordering::Relaxed) {
            return None;
        }
        return WEBSITE_DOMAIN.read().expect("website domain lock poisoned").clone();
    }
    var("OBJELITH_WEBSITE_DOMAIN").map(|d| d.trim_matches('.').to_ascii_lowercase()).filter(|d| !d.is_empty())
}

/// Whether `OBJELITH_SITE` is set.
pub fn has_site() -> bool {
    if APPLIED.load(Ordering::Acquire) {
        return HAS_SITE.load(Ordering::Relaxed);
    }
    var(crate::store::SITE).is_some()
}

/// Cached default request rate for `OBJELITH_RATE_{BUCKET,KEY,ANONYMOUS}`.
pub fn cached_rate(name: &str) -> Option<Option<u32>> {
    if !APPLIED.load(Ordering::Acquire) {
        return None;
    }
    let slot = match name {
        "OBJELITH_RATE_BUCKET" => &RATE_BUCKET,
        "OBJELITH_RATE_KEY" => &RATE_KEY,
        "OBJELITH_RATE_ANONYMOUS" => &RATE_ANON,
        _ => return None,
    };
    let v = slot.load(Ordering::Relaxed);
    Some((v > 0).then(|| (v - 1) as u32))
}

/// A setting the admin API can change, from the environment or as last stored; any other
/// setting from the environment.
pub fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().or_else(|| CURRENT.read().expect("settings lock poisoned").get(name).cloned())
}

/// Whether the setting is hidden from the admin API.
pub fn secret(name: &str) -> bool {
    ["SECRET", "PASSWORD", "TOKEN"].iter().any(|s| name.contains(s))
}

/// The environment's settings of these kinds.
pub fn env() -> Vars {
    std::env::vars().filter(|(n, _)| changeable(n)).collect()
}

pub struct Connections {
    /// The settings these were parsed from: the stored ones and the environment's.
    pub vars: Vars,
    pub targets: notify::Targets,
    pub remotes: replicate::Remotes,
}

impl Connections {
    /// From `stored` settings and the environment's, which win.
    pub fn parse(mut vars: Vars) -> Result<Connections, String> {
        vars.extend(env());
        let targets = notify::Targets::from_vars(&vars)?;
        let remotes = replicate::Remotes::from_vars(&vars)?;
        if let Some(site) = vars.get(crate::store::SITE).filter(|s| !remotes.servers.contains_key(*s)) {
            return Err(format!("site replication goes to remote {site}, which is not configured"));
        }
        for g in GENERAL.iter().filter(|g| g.number) {
            if let Some(v) = vars.get(g.name).filter(|v| !v.parse::<f64>().is_ok_and(|n| n > 0.0)) {
                return Err(format!("{}: {v:?} is not a positive number", g.name));
            }
            if let Some(v) = vars.get(g.name).filter(|v| g.name.ends_with("_SECS") && v.parse::<u32>().is_err()) {
                return Err(format!("{}: {v:?} is not a whole number of seconds", g.name));
            }
        }
        crate::oidc::check(&vars)?;
        Ok(Connections { vars, targets, remotes })
    }

    /// Makes these the settings `var` reads.
    pub fn apply(&self) {
        *CURRENT.write().expect("settings lock poisoned") = self.vars.clone();
        let domain = self.vars.get("OBJELITH_WEBSITE_DOMAIN").map(|d| d.trim_matches('.').to_ascii_lowercase()).filter(|d| !d.is_empty());
        HAS_WEBSITE_DOMAIN.store(domain.is_some(), Ordering::Relaxed);
        *WEBSITE_DOMAIN.write().expect("website domain lock poisoned") = domain;
        HAS_SITE.store(self.vars.contains_key(crate::store::SITE), Ordering::Relaxed);
        RATE_BUCKET.store(parse_rate_opt(self.vars.get("OBJELITH_RATE_BUCKET").map(String::as_str)), Ordering::Relaxed);
        RATE_KEY.store(parse_rate_opt(self.vars.get("OBJELITH_RATE_KEY").map(String::as_str)), Ordering::Relaxed);
        RATE_ANON.store(parse_rate_opt(self.vars.get("OBJELITH_RATE_ANONYMOUS").map(String::as_str)), Ordering::Relaxed);
        APPLIED.store(true, Ordering::Release);
        crate::oidc::reload();
    }
}

/// Runs the event delivery and replication workers of the current targets and remotes, and
/// starts them over when the settings change. A worker stopped in a batch sends that batch again
/// later, as delivery is at least once.
pub fn supervise(state: Arc<State>) {
    tokio::spawn(async move {
        let mut running: Vec<JoinHandle<()>> = Vec::new();
        let mut last: Option<Vars> = None;
        loop {
            let c = state.connections();
            if last.as_ref() != Some(&c.vars) {
                running.drain(..).for_each(|w| w.abort());
                running.extend(notify::spawn(state.store.clone(), &c.targets));
                running.extend(replicate::spawn(&state, &c.remotes));
                last = Some(c.vars.clone());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_remotes_tiers_and_targets_change_at_run_time() {
        assert!(changeable("OBJELITH_REMOTE_ENDPOINT_B"));
        assert!(changeable("OBJELITH_TIER_COLD"));
        assert!(changeable("OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_HOOK"));
        assert!(!changeable("OBJELITH_TIER_"));
        assert!(!changeable("OBJELITH_SECRET_KEY"));
        assert!(!changeable("OBJELITH_AUDIT_WEBHOOK_ENDPOINT"));
        assert!(changeable("OBJELITH_REGION") && !changeable("OBJELITH_PARITY"));
        for (kind, _) in KINDS {
            assert!(fields(kind, "X").unwrap().iter().all(|(_, name)| changeable(name)), "{kind}");
        }
        assert_eq!(fields("tier", "COLD").unwrap(), [("arn", "OBJELITH_TIER_COLD".to_owned())]);
        assert!(fields("ldap", "X").is_none());
    }

    #[test]
    fn stored_settings_parse_with_the_environments() {
        let vars: Vars = [
            ("OBJELITH_REMOTE_ENDPOINT_FAR", "http://127.0.0.1:1"),
            ("OBJELITH_REMOTE_ACCESS_KEY_FAR", "key"),
            ("OBJELITH_REMOTE_SECRET_KEY_FAR", "secret"),
            ("OBJELITH_TIER_COLDER", "arn:objelith:s3::FAR:cold"),
            ("OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_HOOK2", "http://127.0.0.1:2/in"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        let c = Connections::parse(vars.clone()).unwrap();
        assert!(c.remotes.servers.contains_key("FAR"));
        assert_eq!(c.remotes.tiers["COLDER"], ("FAR".to_owned(), "cold".to_owned()));
        assert!(c.targets.0.contains_key("arn:objelith:sqs::HOOK2:webhook"));

        let mut slow = vars.clone();
        slow.insert("OBJELITH_SCRUB_MIBPS".into(), "fast".into());
        assert!(Connections::parse(slow).is_err(), "a number setting that is not a number is refused");

        let mut part = vars.clone();
        part.insert("OBJELITH_ACCESS_LOG_SECS".into(), "0.5".into());
        assert!(Connections::parse(part).is_err(), "part of a second, which would stop the next start, is refused");

        let mut orphan = vars;
        orphan.remove("OBJELITH_REMOTE_ENDPOINT_FAR");
        assert!(Connections::parse(orphan).is_err(), "a tier on a remote that is gone is refused");
    }
}
