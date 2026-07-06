//! Service-mesh traffic policy for message delivery — the Envoy/Istio-homologous
//! layer, applied to Axon's own message routing rather than to HTTP sidecars.
//!
//! A "service" is a consumer group; its "endpoints" are the group members, each
//! optionally tagged with a `subset` (version label, e.g. `v1`/`v2`). The mesh
//! provides the data-plane essentials Envoy gives an HTTP mesh, at the message
//! layer:
//!
//! - **Weighted subset routing** (Istio `VirtualService` + `DestinationRule`):
//!   split a service's traffic across subsets by weight — canary / blue-green.
//! - **Outlier detection / circuit breaking**: eject an endpoint that fails
//!   repeatedly, for a cooldown, then let it back in.
//! - **Retries with a budget**: on a failed delivery, fall over to the next
//!   healthy endpoint, up to `retry_budget` attempts.
//!
//! [`Mesh::plan`] returns an ordered list of endpoint indices to attempt; the
//! caller delivers to them in order, reporting [`Mesh::record_success`] /
//! [`Mesh::record_failure`] so outlier state stays current.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::RwLock;
use std::time::{Duration, Instant};

/// A service endpoint (a group member) as the mesh sees it.
#[derive(Clone, Debug)]
pub struct Endpoint {
    pub id: String,
    pub subset: Option<String>,
}

impl Endpoint {
    pub fn new(id: impl Into<String>, subset: Option<String>) -> Self {
        Self {
            id: id.into(),
            subset,
        }
    }
}

/// Tunables for outlier detection and retries.
#[derive(Clone, Debug)]
pub struct MeshConfig {
    /// consecutive failed deliveries before an endpoint is ejected
    pub outlier_max_failures: u32,
    /// how long an ejected endpoint stays out of rotation
    pub outlier_eject: Duration,
    /// max delivery attempts (endpoints tried) per message
    pub retry_budget: u32,
}

impl Default for MeshConfig {
    fn default() -> Self {
        Self {
            outlier_max_failures: 5,
            outlier_eject: Duration::from_secs(10),
            retry_budget: 3,
        }
    }
}

#[derive(Default)]
struct Health {
    consecutive_failures: u32,
    ejected_until: Option<Instant>,
}

/// The mesh policy: weighted routes + endpoint health, shared and cheap to clone
/// (`Arc` it). Reads (planning) take short read locks; writes (route changes,
/// health updates) take short write locks.
pub struct Mesh {
    routes: RwLock<HashMap<String, Vec<(String, u32)>>>,
    health: RwLock<HashMap<String, Health>>,
    rr: AtomicUsize,
    config: MeshConfig,
}

impl Default for Mesh {
    fn default() -> Self {
        Self::new(MeshConfig::default())
    }
}

impl Mesh {
    pub fn new(config: MeshConfig) -> Self {
        Self {
            routes: RwLock::new(HashMap::new()),
            health: RwLock::new(HashMap::new()),
            rr: AtomicUsize::new(0),
            config,
        }
    }

    /// Set weighted subset routing for a service (e.g. `[("v1",90),("v2",10)]`).
    /// Empty clears the route (all endpoints eligible, plain round-robin).
    pub fn set_route(&self, service: &str, weights: Vec<(String, u32)>) {
        let mut routes = self.routes.write().unwrap_or_else(|e| e.into_inner());
        if weights.is_empty() {
            routes.remove(service);
        } else {
            routes.insert(service.to_string(), weights);
        }
    }

    /// Ordered endpoint indices to attempt for `service`: the weighted-primary
    /// subset first (round-robin within it), other subsets as retry fallback,
    /// ejected endpoints skipped, capped at `retry_budget`.
    pub fn plan(&self, service: &str, members: &[Endpoint]) -> Vec<usize> {
        if members.is_empty() {
            return Vec::new();
        }
        let now = Instant::now();
        let healthy: Vec<usize> = {
            let health = self.health.read().unwrap_or_else(|e| e.into_inner());
            (0..members.len())
                .filter(|i| {
                    // `map_or(true, …)` keeps this compiling on Rust 1.75; on
                    // newer toolchains clippy prefers `is_none_or` (1.82+).
                    #[allow(clippy::unnecessary_map_or)]
                    let live = health
                        .get(&members[*i].id)
                        .and_then(|h| h.ejected_until)
                        .map_or(true, |t| now >= t);
                    live
                })
                .collect()
        };
        if healthy.is_empty() {
            return Vec::new();
        }

        let n = self.rr.fetch_add(1, Ordering::Relaxed);
        let route = {
            let routes = self.routes.read().unwrap_or_else(|e| e.into_inner());
            routes.get(service).cloned()
        };

        let mut order: Vec<usize> = Vec::new();
        match route {
            Some(weights) if !weights.is_empty() => {
                let subset = pick_weighted(&weights, n);
                let primary: Vec<usize> = healthy
                    .iter()
                    .copied()
                    .filter(|i| members[*i].subset.as_deref() == Some(subset.as_str()))
                    .collect();
                let others: Vec<usize> = healthy
                    .iter()
                    .copied()
                    .filter(|i| members[*i].subset.as_deref() != Some(subset.as_str()))
                    .collect();
                extend_rr(&mut order, &primary, n);
                extend_rr(&mut order, &others, n);
            }
            _ => extend_rr(&mut order, &healthy, n),
        }
        order.truncate(self.config.retry_budget.max(1) as usize);
        order
    }

    /// Report a delivered message; clears the endpoint's failure state.
    pub fn record_success(&self, id: &str) {
        let mut health = self.health.write().unwrap_or_else(|e| e.into_inner());
        if let Some(h) = health.get_mut(id) {
            h.consecutive_failures = 0;
            h.ejected_until = None;
        }
    }

    /// Report a failed delivery; ejects the endpoint once it trips the
    /// threshold. Returns `true` if this call caused an ejection.
    pub fn record_failure(&self, id: &str) -> bool {
        let mut health = self.health.write().unwrap_or_else(|e| e.into_inner());
        let h = health.entry(id.to_string()).or_default();
        h.consecutive_failures += 1;
        if h.consecutive_failures >= self.config.outlier_max_failures {
            h.ejected_until = Some(Instant::now() + self.config.outlier_eject);
            h.consecutive_failures = 0;
            return true;
        }
        false
    }

    /// True if `id` is currently ejected (for observability/tests).
    pub fn is_ejected(&self, id: &str) -> bool {
        let now = Instant::now();
        self.health
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .and_then(|h| h.ejected_until)
            .is_some_and(|t| now < t)
    }
}

/// Pick a subset by weight. `n` is a rotating counter, so over a full weight
/// cycle the split is exactly proportional.
fn pick_weighted(weights: &[(String, u32)], n: usize) -> String {
    let total: u32 = weights.iter().map(|(_, w)| *w).sum();
    if total == 0 {
        return weights[0].0.clone();
    }
    let mut r = (n as u32) % total;
    for (name, w) in weights {
        if r < *w {
            return name.clone();
        }
        r -= *w;
    }
    weights[0].0.clone()
}

/// Append `pool` to `order` starting at a rotating offset (round-robin).
fn extend_rr(order: &mut Vec<usize>, pool: &[usize], n: usize) {
    if pool.is_empty() {
        return;
    }
    let start = n % pool.len();
    for k in 0..pool.len() {
        order.push(pool[(start + k) % pool.len()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eps(spec: &[(&str, Option<&str>)]) -> Vec<Endpoint> {
        spec.iter()
            .map(|(id, s)| Endpoint::new(*id, s.map(str::to_string)))
            .collect()
    }

    #[test]
    fn no_route_is_round_robin() {
        let mesh = Mesh::default();
        let members = eps(&[("a", None), ("b", None), ("c", None)]);
        let mut firsts = std::collections::HashMap::new();
        for _ in 0..300 {
            let plan = mesh.plan("svc", &members);
            *firsts.entry(members[plan[0]].id.clone()).or_insert(0) += 1;
        }
        // round-robin => each member leads ~1/3 of the time
        for id in ["a", "b", "c"] {
            assert!((90..=110).contains(firsts.get(id).unwrap()), "{id}: {firsts:?}");
        }
    }

    #[test]
    fn weighted_routing_splits_by_subset() {
        let mesh = Mesh::default();
        mesh.set_route("svc", vec![("v1".into(), 80), ("v2".into(), 20)]);
        let members = eps(&[
            ("a", Some("v1")),
            ("b", Some("v1")),
            ("c", Some("v2")),
        ]);
        let mut v1 = 0;
        let n = 1000;
        for _ in 0..n {
            let plan = mesh.plan("svc", &members);
            if members[plan[0]].subset.as_deref() == Some("v1") {
                v1 += 1;
            }
        }
        let pct = v1 * 100 / n;
        assert!((75..=85).contains(&pct), "v1 share was {pct}% (want ~80)");
    }

    #[test]
    fn outlier_ejection_removes_failing_endpoint() {
        let mesh = Mesh::new(MeshConfig {
            outlier_max_failures: 3,
            ..Default::default()
        });
        let members = eps(&[("a", None), ("b", None)]);
        for _ in 0..3 {
            mesh.record_failure("a");
        }
        assert!(mesh.is_ejected("a"));
        // plan never routes to the ejected endpoint
        for _ in 0..50 {
            for &i in &mesh.plan("svc", &members) {
                assert_ne!(members[i].id, "a", "ejected endpoint must not be planned");
            }
        }
    }

    #[test]
    fn success_resets_failures_before_ejection() {
        let mesh = Mesh::new(MeshConfig {
            outlier_max_failures: 3,
            ..Default::default()
        });
        mesh.record_failure("a");
        mesh.record_failure("a");
        mesh.record_success("a"); // resets the streak
        mesh.record_failure("a");
        mesh.record_failure("a");
        assert!(!mesh.is_ejected("a"), "streak should have reset");
    }

    #[test]
    fn ejected_endpoint_recovers_after_cooldown() {
        let mesh = Mesh::new(MeshConfig {
            outlier_max_failures: 1,
            outlier_eject: Duration::from_millis(30),
            ..Default::default()
        });
        let members = eps(&[("a", None), ("b", None)]);
        mesh.record_failure("a");
        assert!(mesh.is_ejected("a"));
        std::thread::sleep(Duration::from_millis(45));
        assert!(!mesh.is_ejected("a"));
        let routed_to_a = (0..50)
            .flat_map(|_| mesh.plan("svc", &members))
            .any(|i| members[i].id == "a");
        assert!(routed_to_a, "endpoint should be back in rotation");
    }

    #[test]
    fn retry_budget_caps_attempts_and_falls_across_subsets() {
        let mesh = Mesh::new(MeshConfig {
            retry_budget: 2,
            ..Default::default()
        });
        mesh.set_route("svc", vec![("v1".into(), 100)]);
        let members = eps(&[("a", Some("v1")), ("b", Some("v2")), ("c", Some("v2"))]);
        let plan = mesh.plan("svc", &members);
        assert_eq!(plan.len(), 2, "capped at retry_budget");
        // primary subset (v1) first, then a v2 endpoint as fallback
        assert_eq!(members[plan[0]].subset.as_deref(), Some("v1"));
        assert_eq!(members[plan[1]].subset.as_deref(), Some("v2"));
    }
}
