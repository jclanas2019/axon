use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Canonical message that crosses every boundary in Axon.
///
/// Mirrors `schemas/axon-event.schema.json` so the Rust runtime and the
/// Python workers agree on the wire contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AxonEvent {
    pub event_id: Uuid,
    pub topic: String,
    pub source: String,
    pub payload: serde_json::Value,
    /// W3C `traceparent` for distributed tracing; propagated across the message
    /// flow. Omitted on the wire when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
}

impl AxonEvent {
    pub fn new(
        topic: impl Into<String>,
        source: impl Into<String>,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            event_id: Uuid::new_v4(),
            topic: topic.into(),
            source: source.into(),
            payload,
            trace: None,
        }
    }

    /// Attach a W3C `traceparent` (builder-style).
    pub fn with_trace(mut self, trace: impl Into<String>) -> Self {
        self.trace = Some(trace.into());
        self
    }

    /// Generate a fresh W3C `traceparent` (`00-<trace-id>-<span-id>-01`).
    pub fn new_traceparent() -> String {
        let trace_id = Uuid::new_v4().as_u128();
        let span_id = Uuid::new_v4().as_u128() as u64;
        format!("00-{trace_id:032x}-{span_id:016x}-01")
    }

    /// Continue an incoming W3C `traceparent`: keep its 32-hex trace-id, mint a
    /// fresh span-id for this hop. Returns `None` if `parent` is malformed.
    pub fn continue_traceparent(parent: &str) -> Option<String> {
        let parts: Vec<&str> = parent.split('-').collect();
        let trace_id = parts.get(1)?;
        if parts.len() == 4 && trace_id.len() == 32 && trace_id.bytes().all(|b| b.is_ascii_hexdigit())
        {
            let span_id = Uuid::new_v4().as_u128() as u64;
            Some(format!("00-{trace_id}-{span_id:016x}-01"))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_traceparent_is_well_formed() {
        let tp = AxonEvent::new_traceparent();
        let parts: Vec<&str> = tp.split('-').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "00");
        assert_eq!(parts[1].len(), 32);
        assert_eq!(parts[2].len(), 16);
    }

    #[test]
    fn continue_traceparent_keeps_trace_id_new_span() {
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let child = AxonEvent::continue_traceparent(parent).expect("valid parent");
        let cp: Vec<&str> = child.split('-').collect();
        assert_eq!(cp[1], "0af7651916cd43dd8448eb211c80319c", "trace-id preserved");
        assert_ne!(cp[2], "b7ad6b7169203331", "span-id is fresh");
    }

    #[test]
    fn continue_traceparent_rejects_malformed() {
        assert!(AxonEvent::continue_traceparent("garbage").is_none());
        assert!(AxonEvent::continue_traceparent("00-short-abc-01").is_none());
    }
}
