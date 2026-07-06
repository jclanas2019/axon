use std::future::Future;
use std::time::{Duration, Instant};

use tracing::{error, info, warn};

/// Restart intensity, modelled on OTP supervisors: if a child restarts more
/// than `max_restarts` times within `within`, the supervisor gives up and
/// escalates the failure to its own caller.
#[derive(Clone, Debug)]
pub struct RestartPolicy {
    pub max_restarts: u32,
    pub within: Duration,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        Self {
            max_restarts: 5,
            within: Duration::from_secs(10),
            base_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
        }
    }
}

/// One-for-one supervisor.
///
/// Runs `child`, and if it returns an error, restarts it with exponential
/// backoff (plus jitter) until the restart intensity is exceeded, at which
/// point the failure is propagated. A child that returns `Ok(())` is treated
/// as a normal, intentional shutdown and the supervisor stops.
///
/// `child` receives a monotonically increasing generation counter so it can
/// rebuild any per-incarnation state (e.g. a fresh mailbox channel).
pub async fn supervise<F, Fut>(
    name: impl Into<String>,
    policy: RestartPolicy,
    mut child: F,
) -> anyhow::Result<()>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let name = name.into();
    let name = name.as_str();
    let mut restarts: Vec<Instant> = Vec::new();
    let mut generation: u32 = 0;

    loop {
        match child(generation).await {
            Ok(()) => {
                info!(child = name, "child finished normally; supervisor stopping");
                return Ok(());
            }
            Err(err) => error!(child = name, generation, ?err, "child crashed"),
        }

        let now = Instant::now();
        restarts.retain(|t| now.duration_since(*t) <= policy.within);
        restarts.push(now);

        if restarts.len() as u32 > policy.max_restarts {
            error!(child = name, "restart intensity exceeded; escalating failure");
            anyhow::bail!("supervisor '{name}' exceeded restart intensity");
        }

        let backoff = backoff_with_jitter(&policy, restarts.len() as u32);
        warn!(child = name, ?backoff, restart = restarts.len(), "restarting child");
        tokio::time::sleep(backoff).await;
        generation += 1;
    }
}

fn backoff_with_jitter(policy: &RestartPolicy, attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(16);
    let exp = policy.base_backoff.saturating_mul(1u32 << shift);
    let capped = exp.min(policy.max_backoff);
    let cap_ms = capped.as_millis() as u64 / 2 + 1;
    capped + Duration::from_millis(pseudo_jitter(cap_ms))
}

/// Cheap dependency-free jitter derived from the wall clock. Good enough to
/// de-synchronise crash loops; not used for anything security-sensitive.
fn pseudo_jitter(cap: u64) -> u64 {
    if cap == 0 {
        return 0;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    nanos % cap
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn escalates_when_child_flaps() {
        let calls = Arc::new(AtomicU32::new(0));
        let c = calls.clone();
        let policy = RestartPolicy {
            max_restarts: 2,
            within: Duration::from_secs(10),
            base_backoff: Duration::from_millis(0),
            max_backoff: Duration::from_millis(0),
        };

        let result = supervise("flaky", policy, move |_gen| {
            let c = c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                anyhow::bail!("boom")
            }
        })
        .await;

        assert!(result.is_err());
        // initial run + max_restarts (2) more, then escalate
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn stops_on_normal_completion() {
        let policy = RestartPolicy::default();
        let result = supervise("clean", policy, move |_gen| async move { Ok(()) }).await;
        assert!(result.is_ok());
    }
}
