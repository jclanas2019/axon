//! Per-connection session actor: one WebSocket connection with its own mailbox,
//! keepalive pings, an idle timeout, and the OTP-style control plane.

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, OwnedSemaphorePermit};
use tokio::time::{interval, timeout};
use tracing::{error, info};

use crate::event::AxonEvent;
use crate::principal::{Principal, Scope};
use crate::registry::{ExitReason, Router};
use crate::AppState;

/// Drive one WebSocket connection to completion. The `permit` is held for the
/// lifetime of the connection so the global connection limit is enforced.
pub async fn handle_socket(
    socket: WebSocket,
    state: AppState,
    permit: OwnedSemaphorePermit,
    principal: Principal,
) {
    let _permit = permit;
    let registry = state.registry.clone();
    let metrics = state.metrics.clone();
    let config = state.config.clone();

    metrics.connection_opened();
    info!(principal = %principal.id, tenant = %principal.tenant, "session connected");

    let (mut sink, mut stream) = socket.split();
    let (mailbox_tx, mut mailbox_rx) = mpsc::channel::<AxonEvent>(config.mailbox_capacity);
    // The router assigns a shard-encoded id from the principal's tenant.
    let session_id = registry.register(mailbox_tx, principal.clone()).await;
    info!(%session_id, "session registered");

    // Tell the client its own id so it can be linked/monitored (OTP `self()`).
    registry
        .route_to(
            session_id.clone(),
            AxonEvent::new(
                "session.welcome",
                "registry",
                serde_json::json!({ "session_id": session_id }),
            ),
        )
        .await;

    let mut ping = interval(config.ping_interval);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut clean_exit = true;

    loop {
        tokio::select! {
            // Outbound: drain this session's own mailbox to the socket.
            maybe_event = mailbox_rx.recv() => {
                match maybe_event {
                    Some(event) => match serde_json::to_string(&event) {
                        Ok(body) => {
                            if sink.send(Message::Text(body)).await.is_err() {
                                break;
                            }
                        }
                        Err(err) => error!(?err, "failed to serialize outbound event"),
                    },
                    None => break, // mailbox closed (e.g. registry evicted us)
                }
            }

            // Inbound, bounded by the idle timeout.
            framed = timeout(config.idle_timeout, stream.next()) => {
                match framed {
                    Err(_) => {
                        info!(%session_id, "idle timeout; closing");
                        clean_exit = false;
                        break;
                    }
                    Ok(None) | Ok(Some(Err(_))) => break,
                    Ok(Some(Ok(msg))) => match msg {
                        Message::Text(text) => {
                            metrics.message_in();
                            let (topic, payload, incoming_trace) = parse_frame(&text);
                            if let Some(control) = Control::parse(&topic, &payload) {
                                if principal.can(Scope::Control) {
                                    control.apply(&registry, &session_id, &principal).await;
                                } else {
                                    registry
                                        .route_to(
                                            session_id.clone(),
                                            denied("control", "missing 'control' scope"),
                                        )
                                        .await;
                                }
                            } else if principal.can(Scope::Publish) {
                                // Distributed tracing: continue an incoming
                                // traceparent (worker propagating a trace), else
                                // root a fresh trace at the gateway.
                                let traceparent = incoming_trace
                                    .as_deref()
                                    .and_then(AxonEvent::continue_traceparent)
                                    .unwrap_or_else(AxonEvent::new_traceparent);
                                tracing::info!(
                                    target: "axon::trace",
                                    traceparent = %traceparent,
                                    topic = %topic,
                                    session = %session_id,
                                    tenant = %principal.tenant,
                                    "publish"
                                );
                                let event = AxonEvent::new(topic, session_id.clone(), payload)
                                    .with_trace(traceparent);
                                registry
                                    .publish(
                                        event,
                                        Some(session_id.clone()),
                                        Some(principal.clone()),
                                    )
                                    .await;
                            } else {
                                registry
                                    .route_to(
                                        session_id.clone(),
                                        denied("publish", "missing 'publish' scope"),
                                    )
                                    .await;
                            }
                        }
                        Message::Ping(data) => {
                            let _ = sink.send(Message::Pong(data)).await;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    },
                }
            }

            // Keepalive.
            _ = ping.tick() => {
                if sink.send(Message::Ping(Vec::new())).await.is_err() {
                    break;
                }
            }
        }
    }

    let reason = if clean_exit {
        ExitReason::Normal
    } else {
        ExitReason::Abnormal("idle_timeout".into())
    };
    registry.deregister(session_id.clone(), reason).await;
    metrics.connection_closed();
    info!(%session_id, "session disconnected");
}

/// Build a `sys.denied` event returned to a session whose request was refused
/// by authorization.
fn denied(op: &str, reason: &str) -> AxonEvent {
    AxonEvent::new(
        "sys.denied",
        "registry",
        serde_json::json!({ "op": op, "reason": reason }),
    )
}

/// Control frames let a client/worker use the actor primitives over the wire.
enum Control {
    Monitor { target: String },
    Demonitor { mon_ref: String },
    Link { target: String },
    Unlink { target: String },
    TrapExit { on: bool },
    JoinGroup { group: String, subset: Option<String> },
    LeaveGroup,
    MeshRoute { service: String, weights: Vec<(String, u32)> },
}

impl Control {
    fn parse(topic: &str, payload: &serde_json::Value) -> Option<Control> {
        let s = |k: &str| payload.get(k).and_then(|v| v.as_str()).map(str::to_string);
        match topic {
            "sys.monitor" => Some(Control::Monitor { target: s("target")? }),
            "sys.demonitor" => Some(Control::Demonitor { mon_ref: s("ref")? }),
            "sys.link" => Some(Control::Link { target: s("target")? }),
            "sys.unlink" => Some(Control::Unlink { target: s("target")? }),
            "sys.trap_exit" => Some(Control::TrapExit {
                on: payload.get("on").and_then(|v| v.as_bool()).unwrap_or(true),
            }),
            "sys.join_group" => Some(Control::JoinGroup {
                group: s("group")?,
                subset: s("subset"),
            }),
            "sys.leave_group" => Some(Control::LeaveGroup),
            "sys.mesh_route" => {
                let service = s("service")?;
                let weights = payload
                    .get("weights")?
                    .as_object()?
                    .iter()
                    .filter_map(|(k, v)| v.as_u64().map(|w| (k.clone(), w as u32)))
                    .collect();
                Some(Control::MeshRoute { service, weights })
            }
            _ => None,
        }
    }

    async fn apply(self, reg: &Router, session_id: &str, principal: &Principal) {
        match self {
            Control::Monitor { target } => {
                let mon_ref = reg
                    .monitor(session_id.to_string(), principal.clone(), target.clone())
                    .await;
                reg.route_to(
                    session_id.to_string(),
                    AxonEvent::new(
                        "sys.monitor.ok",
                        "registry",
                        serde_json::json!({ "ref": mon_ref, "target": target }),
                    ),
                )
                .await;
            }
            Control::Demonitor { mon_ref } => {
                reg.demonitor(session_id.to_string(), mon_ref).await;
            }
            Control::Link { target } => {
                reg.link(session_id.to_string(), principal.clone(), target).await
            }
            Control::Unlink { target } => reg.unlink(session_id.to_string(), target).await,
            Control::TrapExit { on } => reg.trap_exit(session_id.to_string(), on).await,
            Control::JoinGroup { group, subset } => {
                reg.set_group(session_id, Some(group.clone()), subset).await;
                reg.route_to(
                    session_id.to_string(),
                    AxonEvent::new(
                        "sys.group.ok",
                        "registry",
                        serde_json::json!({ "group": group }),
                    ),
                )
                .await;
            }
            Control::LeaveGroup => reg.set_group(session_id, None, None).await,
            Control::MeshRoute { service, weights } => {
                if principal.is_admin() {
                    reg.mesh_set_route(&service, weights);
                    reg.route_to(
                        session_id.to_string(),
                        AxonEvent::new(
                            "sys.mesh_route.ok",
                            "registry",
                            serde_json::json!({ "service": service }),
                        ),
                    )
                    .await;
                } else {
                    reg.route_to(
                        session_id.to_string(),
                        denied("mesh_route", "admin scope required"),
                    )
                    .await;
                }
            }
        }
    }
}

/// Turn a client frame into `(topic, payload)`.
///
/// Two shapes are accepted:
/// - a **full `AxonEvent` envelope** (`{topic, payload, ...}` where `payload` is
///   an object) — its `payload` is used as-is, so a sender that already speaks
///   the envelope (e.g. the Python worker) is not double-wrapped;
/// - a **bare frame** (`{topic, ...fields}`) — the remaining fields become the
///   payload.
///
/// A client-supplied `topic` is always preserved. Non-JSON falls back to raw.
fn parse_frame(text: &str) -> (String, serde_json::Value, Option<String>) {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(mut value) => {
            let has_topic = value.get("topic").and_then(|t| t.as_str()).is_some();
            let topic = value
                .get("topic")
                .and_then(|t| t.as_str())
                .unwrap_or("ws.message.received")
                .to_string();
            // An incoming W3C traceparent (e.g. a worker propagating a trace on a
            // `.processed` reply) is continued rather than re-rooted.
            let trace = value
                .get("trace")
                .and_then(|t| t.as_str())
                .map(str::to_string);

            if has_topic {
                if let Some(payload) = value.get("payload") {
                    if payload.is_object() {
                        return (topic, payload.clone(), trace);
                    }
                }
            }

            if let Some(obj) = value.as_object_mut() {
                obj.remove("topic");
            }
            (topic, value, trace)
        }
        Err(_) => (
            "ws.message.raw".to_string(),
            serde_json::json!({ "raw": text }),
            None,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_topic_and_strips_it_from_payload() {
        let (topic, payload, _trace) = parse_frame(r#"{"topic":"chat.message.created","body":"hi"}"#);
        assert_eq!(topic, "chat.message.created");
        assert!(payload.get("topic").is_none());
        assert_eq!(payload.get("body").and_then(|v| v.as_str()), Some("hi"));
    }

    #[test]
    fn full_envelope_payload_is_not_rewrapped() {
        let frame = r#"{"event_id":"x","topic":"worker.dead_letter","source":"w","payload":{"reason":"timeout"}}"#;
        let (topic, payload, _trace) = parse_frame(frame);
        assert_eq!(topic, "worker.dead_letter");
        assert_eq!(payload.get("reason").and_then(|v| v.as_str()), Some("timeout"));
        assert!(payload.get("event_id").is_none());
    }

    #[test]
    fn non_json_falls_back_to_raw() {
        let (topic, payload, _trace) = parse_frame("not json at all");
        assert_eq!(topic, "ws.message.raw");
        assert_eq!(payload.get("raw").and_then(|v| v.as_str()), Some("not json at all"));
    }

    #[test]
    fn recognises_control_frames() {
        let p = serde_json::json!({ "target": "abc" });
        assert!(matches!(Control::parse("sys.monitor", &p), Some(Control::Monitor { .. })));
        assert!(matches!(Control::parse("sys.link", &p), Some(Control::Link { .. })));
        assert!(Control::parse("chat.created", &p).is_none());
    }
}
