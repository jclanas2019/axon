//! Cluster transport seam — the abstraction that turns Axon's in-process
//! delivery into cross-node delivery.
//!
//! A [`ClusterTransport`] forwards a locally-originated, tenant-scoped event to
//! other nodes. The inbound side (receiving events from other nodes and
//! injecting them into the local registry) is impl-specific glue wired at
//! bootstrap — see [`crate::registry::Router::inject_remote`].
//!
//! The default [`LocalTransport`] is a no-op: single-node behaviour is
//! unchanged. The production [`NatsTransport`](crate::transport_nats) implements
//! the same trait over NATS (behind the `nats` feature).
//!
//! Loop prevention is structural: `Router::publish` forwards, `inject_remote`
//! does not — an event received from another node is delivered locally but
//! never re-forwarded.

use serde::{Deserialize, Serialize};

use crate::event::AxonEvent;

/// Forwards locally-originated events to the rest of the cluster.
///
/// `forward` must be non-blocking (it runs on the publish hot path); real
/// transports enqueue to a background task that does the network I/O.
pub trait ClusterTransport: Send + Sync {
    /// Forward `event`, scoped to `tenant`, to other nodes. Fire-and-forget.
    fn forward(&self, tenant: &str, event: &AxonEvent);
}

/// Single-node default: forwarding is a no-op.
#[derive(Debug, Default, Clone)]
pub struct LocalTransport;

impl ClusterTransport for LocalTransport {
    fn forward(&self, _tenant: &str, _event: &AxonEvent) {}
}

/// The wire format exchanged between nodes. `origin` lets a node drop the
/// copies of its own publishes that a broker echoes back to it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterEnvelope {
    pub origin: String,
    pub tenant: String,
    pub event: AxonEvent,
}

impl ClusterEnvelope {
    /// NATS subject a tenant's traffic is published on / subscribed to.
    pub fn subject(prefix: &str, tenant: &str) -> String {
        format!("{prefix}.{tenant}")
    }

    /// Subject wildcard a node subscribes to for all tenants.
    pub fn wildcard(prefix: &str) -> String {
        format!("{prefix}.*")
    }
}
