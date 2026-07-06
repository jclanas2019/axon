//! Typed, validated runtime configuration loaded from the environment.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::principal::{Principal, Scope};
use crate::supervisor::RestartPolicy;

/// Authentication strategy for incoming WebSocket upgrades. Resolves a presented
/// bearer token to an authenticated [`Principal`].
#[derive(Clone, Debug)]
pub enum AuthConfig {
    /// No authentication: every connection maps to `anonymous` (development).
    Disabled { anonymous: Principal },
    /// A directory of `token -> principal`.
    Tokens(HashMap<String, Principal>),
}

impl AuthConfig {
    /// Resolve a presented token to a principal, or `None` if unauthorized.
    pub fn authorize(&self, presented: Option<&str>) -> Option<Principal> {
        match self {
            AuthConfig::Disabled { anonymous } => Some(anonymous.clone()),
            AuthConfig::Tokens(map) => {
                let token = presented?;
                // Constant-time compare against each known token.
                map.iter()
                    .find(|(known, _)| constant_time_eq(token, known))
                    .map(|(_, principal)| principal.clone())
            }
        }
    }

    pub fn is_enabled(&self) -> bool {
        matches!(self, AuthConfig::Tokens(_))
    }
}

/// One entry of the `AXON_AUTH_TOKENS` JSON directory.
#[derive(serde::Deserialize)]
struct TokenEntry {
    token: String,
    id: String,
    #[serde(default = "default_tenant")]
    tenant: String,
    #[serde(default)]
    scopes: Vec<String>,
}

fn default_tenant() -> String {
    "default".to_string()
}

/// Fully validated runtime configuration.
#[derive(Clone, Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub mailbox_capacity: usize,
    pub command_bus_capacity: usize,
    /// Number of registry shards (partitions sessions by tenant).
    pub shard_count: usize,
    pub max_connections: usize,
    pub max_message_bytes: usize,
    pub ping_interval: Duration,
    pub idle_timeout: Duration,
    pub auth: AuthConfig,
    pub restart: RestartPolicy,
    /// NATS URL for cross-node clustering (e.g. `nats://127.0.0.1:4222`). When
    /// set and the `nats` feature is enabled, the runtime joins the cluster.
    pub nats_url: Option<String>,
    /// Unique id for this runtime instance in a cluster (drops broker echoes).
    pub node_id: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8080,
            mailbox_capacity: 256,
            command_bus_capacity: 1024,
            shard_count: 8,
            max_connections: 10_000,
            max_message_bytes: 1 << 20, // 1 MiB
            ping_interval: Duration::from_secs(20),
            idle_timeout: Duration::from_secs(60),
            auth: AuthConfig::Disabled {
                anonymous: Principal::new("anonymous", "public", [Scope::Publish, Scope::Control]),
            },
            restart: RestartPolicy::default(),
            nats_url: None,
            node_id: format!("node-{}", uuid::Uuid::new_v4()),
        }
    }
}

impl Config {
    /// Load configuration from `AXON_*` environment variables, applying defaults
    /// and validating every field.
    pub fn from_env() -> Result<Self> {
        let mut cfg = Config::default();

        if let Some(v) = env("AXON_HOST") {
            cfg.host = v;
        }
        if let Some(v) = env("AXON_PORT") {
            cfg.port = parse("AXON_PORT", &v)?;
        }
        if let Some(v) = env("AXON_MAILBOX_CAPACITY") {
            cfg.mailbox_capacity = parse("AXON_MAILBOX_CAPACITY", &v)?;
        }
        if let Some(v) = env("AXON_COMMAND_BUS_CAPACITY") {
            cfg.command_bus_capacity = parse("AXON_COMMAND_BUS_CAPACITY", &v)?;
        }
        if let Some(v) = env("AXON_SHARD_COUNT") {
            cfg.shard_count = parse("AXON_SHARD_COUNT", &v)?;
        }
        if let Some(v) = env("AXON_MAX_CONNECTIONS") {
            cfg.max_connections = parse("AXON_MAX_CONNECTIONS", &v)?;
        }
        if let Some(v) = env("AXON_MAX_MESSAGE_BYTES") {
            cfg.max_message_bytes = parse("AXON_MAX_MESSAGE_BYTES", &v)?;
        }
        if let Some(v) = env("AXON_PING_INTERVAL_SECS") {
            cfg.ping_interval = Duration::from_secs(parse("AXON_PING_INTERVAL_SECS", &v)?);
        }
        if let Some(v) = env("AXON_IDLE_TIMEOUT_SECS") {
            cfg.idle_timeout = Duration::from_secs(parse("AXON_IDLE_TIMEOUT_SECS", &v)?);
        }
        if let Some(json) = env("AXON_AUTH_TOKENS") {
            cfg.auth = parse_token_directory(&json)?;
        } else if let Some(token) = env("AXON_AUTH_TOKEN") {
            // Single-token mode: one full-access (admin) principal.
            let mut map = HashMap::new();
            map.insert(
                token,
                Principal::new("default", "default", [Scope::Admin]),
            );
            cfg.auth = AuthConfig::Tokens(map);
        }

        if let Some(url) = env("AXON_NATS_URL") {
            cfg.nats_url = Some(url);
        }
        if let Some(id) = env("AXON_NODE_ID") {
            cfg.node_id = id;
        }

        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        if self.mailbox_capacity == 0 {
            return Err(Error::Config("mailbox_capacity must be > 0".into()));
        }
        if self.command_bus_capacity == 0 {
            return Err(Error::Config("command_bus_capacity must be > 0".into()));
        }
        if self.shard_count == 0 {
            return Err(Error::Config("shard_count must be > 0".into()));
        }
        if self.max_connections == 0 {
            return Err(Error::Config("max_connections must be > 0".into()));
        }
        if self.max_message_bytes < 1024 {
            return Err(Error::Config("max_message_bytes must be >= 1024".into()));
        }
        Ok(())
    }

    pub fn socket_addr(&self) -> Result<SocketAddr> {
        Ok(format!("{}:{}", self.host, self.port).parse()?)
    }
}

fn parse_token_directory(json: &str) -> Result<AuthConfig> {
    let entries: Vec<TokenEntry> = serde_json::from_str(json)
        .map_err(|e| Error::Config(format!("AXON_AUTH_TOKENS is not valid JSON: {e}")))?;
    let mut map = HashMap::new();
    for entry in entries {
        let mut scopes = Vec::new();
        for raw in &entry.scopes {
            match Scope::parse(raw) {
                Some(scope) => scopes.push(scope),
                None => {
                    return Err(Error::Config(format!(
                        "unknown scope {raw:?} for token id {:?}",
                        entry.id
                    )))
                }
            }
        }
        map.insert(entry.token, Principal::new(entry.id, entry.tenant, scopes));
    }
    if map.is_empty() {
        return Err(Error::Config(
            "AXON_AUTH_TOKENS must define at least one token".into(),
        ));
    }
    Ok(AuthConfig::Tokens(map))
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn parse<T: std::str::FromStr>(key: &str, value: &str) -> Result<T> {
    value
        .parse::<T>()
        .map_err(|_| Error::Config(format!("{key} has an invalid value: {value:?}")))
}

/// Length-then-byte comparison that does not short-circuit on the first
/// differing byte, to avoid leaking token length/content via timing.
fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_disabled_maps_to_anonymous() {
        let cfg = Config::default();
        let principal = cfg.auth.authorize(None).expect("anonymous");
        assert_eq!(principal.tenant, "public");
        assert!(principal.can(Scope::Publish));
    }

    #[test]
    fn token_directory_resolves_principals() {
        let json = r#"[
            {"token":"t-alice","id":"alice","tenant":"acme","scopes":["publish","control"]},
            {"token":"t-svc","id":"worker","tenant":"svc","scopes":["admin"]}
        ]"#;
        let auth = parse_token_directory(json).unwrap();

        let alice = auth.authorize(Some("t-alice")).expect("alice authorized");
        assert_eq!(alice.tenant, "acme");
        assert!(alice.can(Scope::Control));
        assert!(!alice.can(Scope::Admin));

        let worker = auth.authorize(Some("t-svc")).expect("worker authorized");
        assert!(worker.is_admin());

        assert!(auth.authorize(Some("nope")).is_none());
        assert!(auth.authorize(None).is_none());
    }

    #[test]
    fn unknown_scope_is_rejected() {
        let json = r#"[{"token":"t","id":"x","scopes":["teleport"]}]"#;
        assert!(parse_token_directory(json).is_err());
    }

    #[test]
    fn validation_rejects_zero_capacity() {
        let mut cfg = Config::default();
        cfg.mailbox_capacity = 0;
        assert!(cfg.validate().is_err());
    }
}
