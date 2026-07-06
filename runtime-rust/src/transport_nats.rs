//! NATS implementation of [`ClusterTransport`](crate::transport::ClusterTransport)
//! for cross-node delivery. Compiled only under the `nats` feature.
//!
//! **Build note.** `async-nats`'s current dependency tree requires Cargo ≥ 1.85
//! (it pulls edition-2024 crates). The pinned 1.75 toolchain in this repo's
//! sandbox cannot compile it, so this module — while written against the real
//! `async-nats` 0.38 API — was not compiled or run there. The transport *seam*
//! it plugs into (and the exact cross-node delivery semantics: forward → inject
//! → tenant-scoped local fan-out, with loop prevention) is verified by the
//! in-memory two-node tests in `registry.rs`. Enable and verify against a live
//! cluster on a ≥1.85 toolchain: `cargo run --features nats` with two runtimes
//! and a NATS server (see `docs/nats-clustering.md`).
//!
//! Wire it in a custom `main` (the `embed-rust` pattern):
//! ```ignore
//! let (mut router, drivers) = registry_cluster(shards, cap, metrics);
//! // start the drivers (supervised) ...
//! let nats = NatsTransport::connect(&url, node_id, "axon.cluster", router.clone()).await?;
//! router.set_transport(nats);   // publishes now fan out across nodes
//! ```

use std::sync::Arc;

use futures_util::StreamExt;
use tokio::sync::mpsc;

use crate::event::AxonEvent;
use crate::registry::Router;
use crate::transport::{ClusterEnvelope, ClusterTransport};

/// A [`ClusterTransport`] backed by NATS core pub/sub.
///
/// Outbound events are serialized as [`ClusterEnvelope`] and published on
/// `"{prefix}.{tenant}"`. An inbound task subscribes to `"{prefix}.*"`, drops
/// envelopes this node originated (broker echo), and injects the rest into the
/// local registry via [`Router::inject_remote`], preserving tenant scope.
pub struct NatsTransport {
    outbound: mpsc::UnboundedSender<(String, AxonEvent)>,
}

impl ClusterTransport for NatsTransport {
    fn forward(&self, tenant: &str, event: &AxonEvent) {
        // Non-blocking: hand off to the outbound pump; the network I/O happens
        // off the publish hot path.
        let _ = self.outbound.send((tenant.to_string(), event.clone()));
    }
}

impl NatsTransport {
    /// Connect to NATS at `url`, start the outbound pump and the inbound
    /// subscriber, and return a transport ready to hand to the router.
    ///
    /// `node_id` must be unique per runtime instance (used to drop echoes).
    /// `prefix` is the subject namespace, e.g. `"axon.cluster"`.
    pub async fn connect(
        url: &str,
        node_id: impl Into<String>,
        prefix: impl Into<String>,
        router: Router,
    ) -> anyhow::Result<Arc<Self>> {
        let client = async_nats::connect(url).await?;
        let node_id = node_id.into();
        let prefix = prefix.into();
        let (tx, mut rx) = mpsc::unbounded_channel::<(String, AxonEvent)>();

        // Outbound pump: serialize envelopes and publish them per tenant.
        {
            let client = client.clone();
            let origin = node_id.clone();
            let prefix = prefix.clone();
            tokio::spawn(async move {
                while let Some((tenant, event)) = rx.recv().await {
                    let envelope = ClusterEnvelope {
                        origin: origin.clone(),
                        tenant: tenant.clone(),
                        event,
                    };
                    match serde_json::to_vec(&envelope) {
                        Ok(bytes) => {
                            let subject = ClusterEnvelope::subject(&prefix, &tenant);
                            if let Err(err) = client.publish(subject, bytes.into()).await {
                                tracing::warn!(%err, "nats publish failed");
                            }
                        }
                        Err(err) => tracing::warn!(%err, "envelope serialize failed"),
                    }
                }
            });
        }

        // Inbound: subscribe to every tenant's subject and inject foreign events.
        let mut subscriber = client.subscribe(ClusterEnvelope::wildcard(&prefix)).await?;
        {
            let origin = node_id.clone();
            tokio::spawn(async move {
                while let Some(message) = subscriber.next().await {
                    match serde_json::from_slice::<ClusterEnvelope>(&message.payload) {
                        Ok(envelope) => {
                            if envelope.origin == origin {
                                continue; // our own publish, echoed back
                            }
                            router.inject_remote(&envelope.tenant, envelope.event).await;
                        }
                        Err(err) => tracing::warn!(%err, "envelope deserialize failed"),
                    }
                }
                tracing::warn!("nats inbound subscription ended");
            });
        }

        tracing::info!(%url, node = %node_id, "connected to NATS cluster transport");
        Ok(Arc::new(Self { outbound: tx }))
    }
}
