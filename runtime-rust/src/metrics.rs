//! Lightweight, dependency-free metrics rendered in Prometheus text format.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

#[derive(Default)]
pub struct Metrics {
    pub connections_total: AtomicU64,
    pub connections_active: AtomicI64,
    pub messages_in_total: AtomicU64,
    pub messages_out_total: AtomicU64,
    pub mailbox_dropped_total: AtomicU64,
    pub registry_restarts_total: AtomicU64,
    pub mesh_ejections_total: AtomicU64,
    pub dead_letters_total: AtomicU64,
}

impl Metrics {
    pub fn connection_opened(&self) {
        self.connections_total.fetch_add(1, Ordering::Relaxed);
        self.connections_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn connection_closed(&self) {
        self.connections_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn message_in(&self) {
        self.messages_in_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn message_out(&self) {
        self.messages_out_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn mailbox_dropped(&self) {
        self.mailbox_dropped_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn registry_restarted(&self) {
        self.registry_restarts_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn mesh_ejected(&self) {
        self.mesh_ejections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dead_letter(&self) {
        self.dead_letters_total.fetch_add(1, Ordering::Relaxed);
    }

    /// JSON snapshot of every metric — consumed by the observability dashboard.
    pub fn snapshot(&self) -> serde_json::Value {
        let c = |v: &AtomicU64| v.load(Ordering::Relaxed);
        serde_json::json!({
            "connections_total": c(&self.connections_total),
            "connections_active": self.connections_active.load(Ordering::Relaxed),
            "messages_in_total": c(&self.messages_in_total),
            "messages_out_total": c(&self.messages_out_total),
            "mailbox_dropped_total": c(&self.mailbox_dropped_total),
            "registry_restarts_total": c(&self.registry_restarts_total),
            "mesh_ejections_total": c(&self.mesh_ejections_total),
            "dead_letters_total": c(&self.dead_letters_total),
        })
    }

    /// Render all metrics in Prometheus exposition format.
    pub fn render_prometheus(&self) -> String {
        let g = |v: &AtomicU64| v.load(Ordering::Relaxed);
        let mut out = String::new();
        macro_rules! counter {
            ($name:literal, $help:literal, $val:expr) => {
                out.push_str(concat!("# HELP ", $name, " ", $help, "\n"));
                out.push_str(concat!("# TYPE ", $name, " counter\n"));
                out.push_str(&format!(concat!($name, " {}\n"), $val));
            };
        }
        counter!("axon_connections_total", "Total accepted connections.", g(&self.connections_total));
        counter!("axon_messages_in_total", "Total inbound messages.", g(&self.messages_in_total));
        counter!("axon_messages_out_total", "Total outbound messages.", g(&self.messages_out_total));
        counter!("axon_mailbox_dropped_total", "Messages dropped due to full mailboxes.", g(&self.mailbox_dropped_total));
        counter!("axon_registry_restarts_total", "Registry supervisor restarts.", g(&self.registry_restarts_total));
        counter!("axon_mesh_ejections_total", "Endpoints ejected by outlier detection.", g(&self.mesh_ejections_total));
        counter!("axon_dead_letters_total", "Dead-lettered messages observed.", g(&self.dead_letters_total));

        out.push_str("# HELP axon_connections_active Currently open connections.\n");
        out.push_str("# TYPE axon_connections_active gauge\n");
        out.push_str(&format!(
            "axon_connections_active {}\n",
            self.connections_active.load(Ordering::Relaxed)
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_prometheus_text() {
        let m = Metrics::default();
        m.connection_opened();
        m.message_in();
        let text = m.render_prometheus();
        assert!(text.contains("axon_connections_total 1"));
        assert!(text.contains("axon_connections_active 1"));
        assert!(text.contains("# TYPE axon_messages_in_total counter"));
    }
}
