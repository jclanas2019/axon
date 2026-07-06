use std::collections::{HashMap, HashSet};

use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::{mpsc, oneshot, watch};
use tracing::info;
use uuid::Uuid;

use crate::event::AxonEvent;
use crate::principal::Principal;

/// Why a session terminated. Drives OTP-style failure propagation:
/// monitors fire on any exit; links only propagate on abnormal exits.
#[derive(Clone, Debug)]
pub enum ExitReason {
    Normal,
    Abnormal(String),
    NoProc,
}

impl ExitReason {
    fn as_str(&self) -> String {
        match self {
            ExitReason::Normal => "normal".to_string(),
            ExitReason::Abnormal(s) => s.clone(),
            ExitReason::NoProc => "noproc".to_string(),
        }
    }

    fn is_normal(&self) -> bool {
        matches!(self, ExitReason::Normal)
    }
}

/// Lock-free-read subscriber directory for the delivery fast-path.
///
/// This is the analogue of a Phoenix ETS table: publishers read it concurrently
/// and fan out on their own task, so many broadcasts proceed in parallel across
/// cores instead of serialising through a single registry actor. Writes
/// (connect/disconnect) are rare and take a brief write lock; a publish takes a
/// read lock only long enough to snapshot the matching sender handles (cheap
/// `mpsc::Sender` clones), then releases it and sends lock-free.
#[derive(Clone, Default)]
pub struct Directory {
    inner: Arc<RwLock<DirInner>>,
}

#[derive(Default)]
struct DirInner {
    subs: HashMap<String, Sub>,
    by_tenant: HashMap<String, HashSet<String>>,
    admins: HashSet<String>,
}

/// One subscribed session. `group` opts the session into a consumer group
/// (queue group): a scoped publish is delivered to exactly one live member of
/// each group instead of every member, so N worker replicas sharing a group
/// share the load rather than duplicating it.
struct Sub {
    mailbox: mpsc::Sender<AxonEvent>,
    principal: Principal,
    group: Option<String>,
    subset: Option<String>,
}

/// One grouped recipient (a service endpoint), carried to the mesh policy.
struct GroupMember {
    id: String,
    subset: Option<String>,
    mailbox: mpsc::Sender<AxonEvent>,
}

/// A consumer group's deliverable members, tagged with the service name so the
/// mesh can apply per-service routing/outlier policy.
struct GroupBucket {
    service: String,
    members: Vec<GroupMember>,
}

/// The result of scoping a publish: ungrouped recipients each get a copy;
/// each grouped bucket gets the event delivered to one member (load-balanced).
struct Fanout {
    broadcast: Vec<mpsc::Sender<AxonEvent>>,
    groups: Vec<GroupBucket>,
}

impl Directory {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, DirInner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, DirInner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    fn insert(&self, id: String, mailbox: mpsc::Sender<AxonEvent>, principal: Principal) {
        let mut g = self.write();
        g.by_tenant
            .entry(principal.tenant.clone())
            .or_default()
            .insert(id.clone());
        if principal.is_admin() {
            g.admins.insert(id.clone());
        }
        g.subs.insert(
            id,
            Sub {
                mailbox,
                principal,
                group: None,
                subset: None,
            },
        );
    }

    fn remove(&self, id: &str) {
        let mut g = self.write();
        if let Some(sub) = g.subs.remove(id) {
            if let Some(set) = g.by_tenant.get_mut(&sub.principal.tenant) {
                set.remove(id);
                if set.is_empty() {
                    g.by_tenant.remove(&sub.principal.tenant);
                }
            }
            g.admins.remove(id);
        }
    }

    /// Join (`Some`) or leave (`None`) a consumer group, with an optional mesh
    /// subset (version label). Idempotent.
    fn set_group(&self, id: &str, group: Option<String>, subset: Option<String>) {
        if let Some(sub) = self.write().subs.get_mut(id) {
            sub.subset = if group.is_some() { subset } else { None };
            sub.group = group;
        }
    }

    fn mailbox(&self, id: &str) -> Option<mpsc::Sender<AxonEvent>> {
        self.read().subs.get(id).map(|s| s.mailbox.clone())
    }

    /// Scope a publish to its recipients: same-tenant peers plus any admin
    /// sessions (an admin sender reaches everyone), excluding the sender.
    /// Ungrouped recipients are returned for broadcast; grouped recipients are
    /// bucketed by (tenant, group) — one member is chosen per group by the mesh.
    fn fanout(&self, sender_id: &str, sender: &Principal) -> Fanout {
        let g = self.read();
        let mut ids: HashSet<&String> = HashSet::new();
        if sender.is_admin() {
            ids.extend(g.subs.keys());
        } else {
            if let Some(set) = g.by_tenant.get(&sender.tenant) {
                ids.extend(set.iter());
            }
            ids.extend(g.admins.iter());
        }

        let mut broadcast = Vec::new();
        let mut buckets: HashMap<(&str, &str), Vec<GroupMember>> = HashMap::new();
        for id in ids {
            if id.as_str() == sender_id {
                continue;
            }
            if let Some(sub) = g.subs.get(id) {
                match &sub.group {
                    None => broadcast.push(sub.mailbox.clone()),
                    Some(group) => buckets
                        .entry((sub.principal.tenant.as_str(), group.as_str()))
                        .or_default()
                        .push(GroupMember {
                            id: id.clone(),
                            subset: sub.subset.clone(),
                            mailbox: sub.mailbox.clone(),
                        }),
                }
            }
        }
        Fanout {
            broadcast,
            groups: buckets
                .into_iter()
                .map(|((_tenant, service), members)| GroupBucket {
                    service: service.to_string(),
                    members,
                })
                .collect(),
        }
    }

    fn all(&self) -> Vec<mpsc::Sender<AxonEvent>> {
        self.read().subs.values().map(|s| s.mailbox.clone()).collect()
    }
}

/// Commands accepted by the registry actor.
#[derive(Debug)]
pub enum RegistryCmd {
    Register {
        session_id: String,
        mailbox: mpsc::Sender<AxonEvent>,
        principal: Principal,
    },
    Deregister {
        session_id: String,
        reason: ExitReason,
    },
    /// Directed send to a single named session (OTP-style `Pid ! Msg`).
    RouteTo {
        target: String,
        event: AxonEvent,
    },
    /// Non-invasive watch: `watcher` gets a `session.down` when `target` exits.
    /// Routed to the target's shard; carries the watcher's principal for authz.
    Monitor {
        watcher: String,
        watcher_principal: Principal,
        target: String,
        mon_ref: String,
    },
    Demonitor {
        watcher: String,
        mon_ref: String,
    },
    /// Bidirectional link initiated by `a` towards `b`. Routed to `b`'s shard,
    /// which authorizes and stores both directions (instructing `a`'s shard).
    Link {
        a: String,
        a_principal: Principal,
        b: String,
    },
    /// Internal: store a one-directional link edge `from -> to` (no authz).
    LinkStore {
        from: String,
        to: String,
    },
    Unlink {
        a: String,
        b: String,
    },
    /// Convert incoming exit signals into `session.exit` messages instead of
    /// dying — the analogue of `process_flag(trap_exit, true)`.
    TrapExit {
        session_id: String,
        on: bool,
    },
    /// Internal: a linked peer on another shard has exited; apply exit semantics
    /// (trap or cascade) to the local session.
    PeerExit {
        session_id: String,
        reason: ExitReason,
        from: String,
    },
    Sessions {
        reply: oneshot::Sender<Vec<String>>,
    },
}

/// Cloneable handle to the registry actor. Resolves the current incarnation via
/// a `watch`, so it survives supervisor restarts (registered-name indirection).
#[derive(Clone)]
pub struct RegistryHandle {
    current: watch::Receiver<mpsc::Sender<RegistryCmd>>,
}

impl RegistryHandle {
    fn sender(&self) -> mpsc::Sender<RegistryCmd> {
        self.current.borrow().clone()
    }

    pub async fn register(
        &self,
        session_id: String,
        mailbox: mpsc::Sender<AxonEvent>,
        principal: Principal,
    ) {
        let _ = self
            .sender()
            .send(RegistryCmd::Register {
                session_id,
                mailbox,
                principal,
            })
            .await;
    }

    pub async fn deregister(&self, session_id: String, reason: ExitReason) {
        let _ = self
            .sender()
            .send(RegistryCmd::Deregister { session_id, reason })
            .await;
    }

    pub async fn route_to(&self, target: String, event: AxonEvent) {
        let _ = self.sender().send(RegistryCmd::RouteTo { target, event }).await;
    }

    /// Non-blocking directed send, for cross-shard delivery from inside a shard's
    /// critical section (drops on a full channel rather than awaiting).
    pub fn try_route(&self, target: String, event: AxonEvent) {
        let _ = self.sender().try_send(RegistryCmd::RouteTo { target, event });
    }

    pub fn try_peer_exit(&self, session_id: String, reason: ExitReason, from: String) {
        let _ = self.sender().try_send(RegistryCmd::PeerExit {
            session_id,
            reason,
            from,
        });
    }

    pub fn try_link_store(&self, from: String, to: String) {
        let _ = self.sender().try_send(RegistryCmd::LinkStore { from, to });
    }

    /// Establish a monitor and return its reference.
    pub async fn monitor(
        &self,
        watcher: String,
        watcher_principal: Principal,
        target: String,
    ) -> String {
        let mon_ref = Uuid::new_v4().to_string();
        let _ = self
            .sender()
            .send(RegistryCmd::Monitor {
                watcher,
                watcher_principal,
                target,
                mon_ref: mon_ref.clone(),
            })
            .await;
        mon_ref
    }

    pub async fn demonitor(&self, watcher: String, mon_ref: String) {
        let _ = self
            .sender()
            .send(RegistryCmd::Demonitor { watcher, mon_ref })
            .await;
    }

    pub async fn link(&self, a: String, a_principal: Principal, b: String) {
        let _ = self
            .sender()
            .send(RegistryCmd::Link { a, a_principal, b })
            .await;
    }

    pub async fn unlink(&self, a: String, b: String) {
        let _ = self.sender().send(RegistryCmd::Unlink { a, b }).await;
    }

    pub async fn trap_exit(&self, session_id: String, on: bool) {
        let _ = self
            .sender()
            .send(RegistryCmd::TrapExit { session_id, on })
            .await;
    }

    pub async fn sessions(&self) -> Vec<String> {
        let (reply, rx) = oneshot::channel();
        if self.sender().send(RegistryCmd::Sessions { reply }).await.is_ok() {
            rx.await.unwrap_or_default()
        } else {
            Vec::new()
        }
    }
}

/// Mutable registry state, separated so its OTP semantics are unit-testable
/// without spinning up the actor loop or any sockets.
struct RegistryState {
    sessions: HashMap<String, mpsc::Sender<AxonEvent>>,
    /// session_id -> authenticated identity, for authorization decisions
    principals: HashMap<String, Principal>,
    /// target -> [(mon_ref, watcher)]
    monitors: HashMap<String, Vec<(String, String)>>,
    /// undirected adjacency of linked sessions
    links: HashMap<String, HashSet<String>>,
    traps_exit: HashSet<String>,
    /// shared subscriber directory (delivery fast-path); this actor removes
    /// sessions from it on exit so publishers stop reaching dead mailboxes
    directory: Directory,
    /// handles to every shard (including this one), for cross-shard delivery
    peers: Arc<Vec<RegistryHandle>>,
    /// this shard's index
    index: usize,
}

impl RegistryState {
    fn new(directory: Directory, peers: Arc<Vec<RegistryHandle>>, index: usize) -> Self {
        Self {
            sessions: HashMap::new(),
            principals: HashMap::new(),
            monitors: HashMap::new(),
            links: HashMap::new(),
            traps_exit: HashSet::new(),
            directory,
            peers,
            index,
        }
    }

    fn register(
        &mut self,
        session_id: String,
        mailbox: mpsc::Sender<AxonEvent>,
        principal: Principal,
    ) {
        info!(%session_id, tenant = %principal.tenant, "session registered");
        self.principals.insert(session_id.clone(), principal);
        self.sessions.insert(session_id, mailbox);
    }

    /// Deliver an event to `target` wherever it lives: local mailbox if owned by
    /// this shard, otherwise routed to the owning shard. Absent targets drop.
    fn deliver(&self, target: &str, event: AxonEvent) {
        if let Some(mailbox) = self.sessions.get(target) {
            let _ = mailbox.try_send(event);
            return;
        }
        match shard_of(target) {
            Some(shard) if shard != self.index && shard < self.peers.len() => {
                self.peers[shard].try_route(target.to_string(), event);
            }
            _ => {} // genuinely absent
        }
    }

    /// Notify a session that an operation was denied by authorization.
    fn deny(&self, session_id: &str, op: &str, reason: &str) {
        self.deliver(
            session_id,
            AxonEvent::new(
                "sys.denied",
                "registry",
                serde_json::json!({ "op": op, "reason": reason }),
            ),
        );
    }

    fn route_to(&self, target: &str, event: AxonEvent) {
        self.deliver(target, event);
    }

    fn add_monitor(
        &mut self,
        watcher: String,
        watcher_principal: Principal,
        target: String,
        mon_ref: String,
    ) {
        // This runs on the target's shard, so the target's principal is local.
        match self.principals.get(&target) {
            Some(tp) => {
                if !watcher_principal.may_reach(tp) {
                    self.deny(&watcher, "monitor", "target is outside your tenant");
                    return;
                }
                self.monitors
                    .entry(target)
                    .or_default()
                    .push((mon_ref, watcher));
            }
            None => {
                // Monitoring a dead/absent process fires DOWN immediately.
                self.deliver(&watcher, down_event(&mon_ref, &target, &ExitReason::NoProc));
            }
        }
    }

    fn remove_monitor(&mut self, watcher: &str, mon_ref: &str) {
        for list in self.monitors.values_mut() {
            list.retain(|(r, w)| !(r == mon_ref && w == watcher));
        }
    }

    /// Runs on `b`'s shard: authorize using `a`'s carried principal and `b`'s
    /// local principal, then store both link directions (instructing `a`'s shard
    /// if it is a different shard).
    fn link_authorize(&mut self, a: String, a_principal: Principal, b: String) {
        if a == b {
            return;
        }
        match self.principals.get(&b) {
            Some(bp) => {
                if !a_principal.may_reach(bp) {
                    self.deny(&a, "link", "target is outside your tenant");
                    return;
                }
                self.links.entry(b.clone()).or_default().insert(a.clone());
                // Store the reverse edge on `a`'s shard (locally if `a` is here
                // or has no encoded shard, otherwise via that shard).
                match shard_of(&a) {
                    Some(shard) if shard != self.index && shard < self.peers.len() => {
                        self.peers[shard].try_link_store(a, b);
                    }
                    _ => {
                        self.links.entry(a).or_default().insert(b);
                    }
                }
            }
            None => self.deny(&a, "link", "target not found"),
        }
    }

    /// Internal: store a one-directional link edge (already authorized).
    fn link_store(&mut self, from: String, to: String) {
        self.links.entry(from).or_default().insert(to);
    }

    fn unlink(&mut self, a: &str, b: &str) {
        if let Some(set) = self.links.get_mut(a) {
            set.remove(b);
        }
        if let Some(set) = self.links.get_mut(b) {
            set.remove(a);
        }
    }

    fn set_trap_exit(&mut self, session_id: String, on: bool) {
        if on {
            self.traps_exit.insert(session_id);
        } else {
            self.traps_exit.remove(&session_id);
        }
    }

    /// Handle a session exit, cascading abnormal exits through the link graph
    /// and firing every relevant monitor along the way. Idempotent: a session
    /// already removed is a no-op.
    fn on_exit(&mut self, start: String, reason: ExitReason) {
        let mut queue: Vec<(String, ExitReason)> = vec![(start, reason)];
        let mut visited: HashSet<String> = HashSet::new();

        while let Some((dead, reason)) = queue.pop() {
            if !visited.insert(dead.clone()) {
                continue;
            }

            let mailbox = self.sessions.remove(&dead);
            self.principals.remove(&dead);
            self.traps_exit.remove(&dead);
            self.directory.remove(&dead);

            // Fire monitors watching `dead` (watcher may live on another shard).
            if let Some(mons) = self.monitors.remove(&dead) {
                for (mon_ref, watcher) in mons {
                    self.deliver(&watcher, down_event(&mon_ref, &dead, &reason));
                }
            }
            // Drop any monitors that `dead` itself had installed (local view).
            for list in self.monitors.values_mut() {
                list.retain(|(_r, w)| w != &dead);
            }

            // Propagate along links.
            if let Some(peers) = self.links.remove(&dead) {
                for peer in peers {
                    if let Some(set) = self.links.get_mut(&peer) {
                        set.remove(&dead);
                    }
                    if reason.is_normal() {
                        continue; // normal exits do not disturb linked peers
                    }
                    let peer_local = self.sessions.contains_key(&peer);
                    if peer_local {
                        // Inform the peer; kill it too unless it traps exits.
                        self.deliver(&peer, exit_event(&dead, &reason));
                        if !self.traps_exit.contains(&peer) {
                            queue.push((peer, reason.clone()));
                        }
                    } else {
                        // Peer is on another shard: hand off the exit signal.
                        match shard_of(&peer) {
                            Some(shard) if shard < self.peers.len() && shard != self.index => {
                                self.peers[shard].try_peer_exit(
                                    peer,
                                    reason.clone(),
                                    dead.clone(),
                                );
                            }
                            _ => {} // peer already gone
                        }
                    }
                }
            }

            // Dropping the mailbox sender tears down the session actor.
            drop(mailbox);
        }
    }

    /// A linked peer on another shard exited; apply exit semantics locally.
    fn peer_exit(&mut self, session_id: String, reason: ExitReason, from: String) {
        if let Some(set) = self.links.get_mut(&session_id) {
            set.remove(&from);
        }
        if reason.is_normal() || !self.sessions.contains_key(&session_id) {
            return;
        }
        if self.traps_exit.contains(&session_id) {
            self.deliver(&session_id, exit_event(&from, &reason));
        } else {
            self.deliver(&session_id, exit_event(&from, &reason));
            self.on_exit(session_id, reason);
        }
    }

    fn session_ids(&self) -> Vec<String> {
        self.sessions.keys().cloned().collect()
    }
}

fn down_event(mon_ref: &str, target: &str, reason: &ExitReason) -> AxonEvent {
    AxonEvent::new(
        "session.down",
        "registry",
        serde_json::json!({ "ref": mon_ref, "session_id": target, "reason": reason.as_str() }),
    )
}

fn exit_event(from: &str, reason: &ExitReason) -> AxonEvent {
    AxonEvent::new(
        "session.exit",
        "registry",
        serde_json::json!({ "from": from, "reason": reason.as_str() }),
    )
}

/// Drives the registry actor loop. Cheaply cloneable for supervisor restarts.
///
/// The `RegistryState` lives in a shared owner, not inside `run`, so a restart
/// rebuilds only the command channel — sessions, links and monitors (and the
/// mailbox senders they hold) survive the restart. This is the fix for the
/// "a registry restart drops every session" outage.
#[derive(Clone)]
pub struct RegistryDriver {
    updates: watch::Sender<mpsc::Sender<RegistryCmd>>,
    bootstrap: Arc<Mutex<Option<mpsc::Receiver<RegistryCmd>>>>,
    state: Arc<Mutex<RegistryState>>,
    capacity: usize,
}

impl RegistryDriver {
    pub async fn run(self, generation: u32) -> anyhow::Result<()> {
        let mut rx = match lock(&self.bootstrap).take() {
            Some(rx) => rx,
            None => {
                let (tx, rx) = mpsc::channel::<RegistryCmd>(self.capacity);
                self.updates.send_replace(tx);
                rx
            }
        };

        info!(generation, "registry started");

        // Each command is applied under a short, await-free critical section.
        while let Some(cmd) = rx.recv().await {
            let mut state = lock(&self.state);
            match cmd {
                RegistryCmd::Register {
                    session_id,
                    mailbox,
                    principal,
                } => state.register(session_id, mailbox, principal),
                RegistryCmd::Deregister { session_id, reason } => {
                    info!(%session_id, reason = %reason.as_str(), "session exit");
                    state.on_exit(session_id, reason);
                }
                RegistryCmd::RouteTo { target, event } => state.route_to(&target, event),
                RegistryCmd::Monitor {
                    watcher,
                    watcher_principal,
                    target,
                    mon_ref,
                } => state.add_monitor(watcher, watcher_principal, target, mon_ref),
                RegistryCmd::Demonitor { watcher, mon_ref } => {
                    state.remove_monitor(&watcher, &mon_ref)
                }
                RegistryCmd::Link { a, a_principal, b } => {
                    state.link_authorize(a, a_principal, b)
                }
                RegistryCmd::LinkStore { from, to } => state.link_store(from, to),
                RegistryCmd::Unlink { a, b } => state.unlink(&a, &b),
                RegistryCmd::TrapExit { session_id, on } => state.set_trap_exit(session_id, on),
                RegistryCmd::PeerExit {
                    session_id,
                    reason,
                    from,
                } => state.peer_exit(session_id, reason, from),
                RegistryCmd::Sessions { reply } => {
                    let _ = reply.send(state.session_ids());
                }
            }
        }

        info!(generation, "registry command channel closed; stopping");
        Ok(())
    }
}

/// Lock a mutex, recovering from poisoning so a panic while applying one command
/// cannot permanently wedge the registry.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Build a sharded registry cluster: a [`Router`] plus one driver per shard.
///
/// Sessions are partitioned by tenant across `shard_count` shards. Each shard is
/// an independent, individually-supervised registry actor with its own state, so
/// contention and blast radius are bounded to a subset of tenants. A session id
/// encodes its owning shard (`"{shard}~{uuid}"`) so any holder of an id can route
/// to it in O(1) without a global directory — the way a BEAM pid encodes its
/// node. Cross-shard monitors/links are resolved by routed delivery and a
/// `PeerExit` hand-off for exit cascades.
pub fn registry_cluster(
    shard_count: usize,
    capacity: usize,
    metrics: Arc<crate::metrics::Metrics>,
) -> (Router, Vec<RegistryDriver>) {
    let shard_count = shard_count.max(1);

    // Phase 1: channels + handles (needed before drivers, which reference peers).
    let mut handles = Vec::with_capacity(shard_count);
    let mut inits = Vec::with_capacity(shard_count);
    for _ in 0..shard_count {
        let (tx0, rx0) = mpsc::channel::<RegistryCmd>(capacity);
        let (updates, current) = watch::channel(tx0);
        handles.push(RegistryHandle { current });
        inits.push((updates, Arc::new(Mutex::new(Some(rx0)))));
    }
    let peers = Arc::new(handles);
    let directory = Directory::default();

    // Phase 2: drivers, each with state referencing all peers + its index.
    let mut drivers = Vec::with_capacity(shard_count);
    for (index, (updates, bootstrap)) in inits.into_iter().enumerate() {
        let state = RegistryState::new(directory.clone(), peers.clone(), index);
        drivers.push(RegistryDriver {
            updates,
            bootstrap,
            state: Arc::new(Mutex::new(state)),
            capacity,
        });
    }

    (
        Router {
            shards: peers,
            directory,
            metrics,
            transport: std::sync::Arc::new(crate::transport::LocalTransport),
            mesh: Arc::new(crate::mesh::Mesh::default()),
        },
        drivers,
    )
}

/// Like [`registry_cluster`], but with a cluster transport for cross-node
/// delivery. `registry_cluster` uses a no-op `LocalTransport`.
pub fn registry_cluster_with_transport(
    shard_count: usize,
    capacity: usize,
    metrics: Arc<crate::metrics::Metrics>,
    transport: std::sync::Arc<dyn crate::transport::ClusterTransport>,
) -> (Router, Vec<RegistryDriver>) {
    let (mut router, drivers) = registry_cluster(shard_count, capacity, metrics);
    router.transport = transport;
    (router, drivers)
}

/// Routes registry operations to the owning shard, and serves the delivery
/// fast-path (publish/self-route) from a shared, concurrently-read directory.
/// Cloneable and cheap.
#[derive(Clone)]
pub struct Router {
    shards: Arc<Vec<RegistryHandle>>,
    directory: Directory,
    metrics: Arc<crate::metrics::Metrics>,
    /// cross-node transport; `LocalTransport` (no-op) on a single node
    transport: Arc<dyn crate::transport::ClusterTransport>,
    /// service-mesh traffic policy (subset routing, outlier detection, retries)
    mesh: Arc<crate::mesh::Mesh>,
}

impl Router {
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Attach a cross-node transport (e.g. NATS). Call before publishing.
    pub fn set_transport(&mut self, transport: Arc<dyn crate::transport::ClusterTransport>) {
        self.transport = transport;
    }

    fn shard_for_tenant(&self, tenant: &str) -> usize {
        shard_of_tenant(tenant, self.shards.len())
    }

    /// Register a session, generating a shard-encoded id from its tenant. The
    /// mailbox lands in the shared directory synchronously (so a `route_to` to
    /// self, e.g. the welcome frame, is immediately deliverable) and the owning
    /// shard actor is told so it can track the principal for authorization.
    pub async fn register(
        &self,
        mailbox: mpsc::Sender<AxonEvent>,
        principal: Principal,
    ) -> String {
        let shard = self.shard_for_tenant(&principal.tenant);
        let session_id = format!("{shard}~{}", Uuid::new_v4());
        self.directory
            .insert(session_id.clone(), mailbox.clone(), principal.clone());
        self.shards[shard]
            .register(session_id.clone(), mailbox, principal)
            .await;
        session_id
    }

    pub async fn deregister(&self, session_id: String, reason: ExitReason) {
        if let Some(shard) = shard_of(&session_id) {
            if let Some(handle) = self.shards.get(shard) {
                handle.deregister(session_id, reason).await;
            }
        }
    }

    /// Fan-out on the caller's task, reading the shared directory. Ungrouped
    /// recipients each get a copy; for each consumer group the event is
    /// delivered to a single live member, chosen round-robin and skipping any
    /// member whose mailbox is full or gone (load-aware failover). The event is
    /// also forwarded to other cluster nodes (a no-op on a single node).
    pub async fn publish(
        &self,
        event: AxonEvent,
        sender_id: Option<String>,
        sender_principal: Option<Principal>,
    ) {
        // Observability: count dead-lettered messages as they flow through.
        if event.topic == "worker.dead_letter" || event.topic.ends_with(".dead_letter") {
            self.metrics.dead_letter();
        }
        let (sid, sp) = match (sender_id, sender_principal) {
            (Some(sid), Some(sp)) => (sid, sp),
            _ => {
                // Trusted system broadcast: every mailbox, no group semantics.
                for mailbox in self.directory.all() {
                    let _ = mailbox.try_send(event.clone());
                }
                return;
            }
        };

        self.local_fanout(&sid, &sp, &event);
        // Forward to the rest of the cluster. Remote nodes deliver locally via
        // `inject_remote`, which does not forward again — no loops.
        self.transport.forward(&sp.tenant, &event);
    }

    /// Deliver an event received from another cluster node to local sessions in
    /// `tenant`. Never forwards (loop prevention is structural).
    pub async fn inject_remote(&self, tenant: &str, event: AxonEvent) {
        // A synthetic sender scoped to the tenant; its id matches no local
        // session, so the "exclude sender" step is a no-op.
        let sender = Principal::new("cluster", tenant, [crate::principal::Scope::Publish]);
        self.local_fanout("cluster~remote", &sender, &event);
    }

    /// Shared local delivery used by both `publish` and `inject_remote`.
    fn local_fanout(&self, sender_id: &str, sender: &Principal, event: &AxonEvent) {
        let fanout = self.directory.fanout(sender_id, sender);
        for mailbox in fanout.broadcast {
            match mailbox.try_send(event.clone()) {
                Ok(()) => self.metrics.message_out(),
                Err(mpsc::error::TrySendError::Full(_)) => self.metrics.mailbox_dropped(),
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
        for bucket in fanout.groups {
            if bucket.members.is_empty() {
                continue;
            }
            // Mesh policy decides the ordered endpoints to try: weighted subset
            // routing, ejected endpoints skipped, capped at the retry budget.
            let endpoints: Vec<crate::mesh::Endpoint> = bucket
                .members
                .iter()
                .map(|m| crate::mesh::Endpoint::new(m.id.clone(), m.subset.clone()))
                .collect();
            let mut delivered = false;
            for idx in self.mesh.plan(&bucket.service, &endpoints) {
                let member = &bucket.members[idx];
                match member.mailbox.try_send(event.clone()) {
                    Ok(()) => {
                        self.metrics.message_out();
                        self.mesh.record_success(&member.id);
                        delivered = true;
                        break;
                    }
                    // Saturated or dead member: record the failure (feeds outlier
                    // detection) and fail over to the next planned endpoint.
                    Err(_) => {
                        if self.mesh.record_failure(&member.id) {
                            self.metrics.mesh_ejected();
                        }
                    }
                }
            }
            if !delivered {
                self.metrics.mailbox_dropped();
            }
        }
    }

    /// Configure weighted subset routing for a service (consumer group), e.g.
    /// `mesh_set_route("triage", vec![("v1".into(), 90), ("v2".into(), 10)])`.
    /// Empty weights clear the route.
    pub fn mesh_set_route(&self, service: &str, weights: Vec<(String, u32)>) {
        self.mesh.set_route(service, weights);
    }

    /// Join (`Some`) or leave (`None`) a consumer group for load-balanced
    /// delivery. Affects only how this session receives.
    pub async fn set_group(
        &self,
        session_id: &str,
        group: Option<String>,
        subset: Option<String>,
    ) {
        self.directory.set_group(session_id, group, subset);
    }

    /// Directed send to a single session, served from the directory.
    pub async fn route_to(&self, target: String, event: AxonEvent) {
        if let Some(mailbox) = self.directory.mailbox(&target) {
            let _ = mailbox.try_send(event);
        }
    }

    pub async fn monitor(
        &self,
        watcher: String,
        watcher_principal: Principal,
        target: String,
    ) -> String {
        match shard_of(&target).and_then(|s| self.shards.get(s)) {
            Some(handle) => handle.monitor(watcher, watcher_principal, target).await,
            None => Uuid::new_v4().to_string(),
        }
    }

    pub async fn demonitor(&self, watcher: String, mon_ref: String) {
        for shard in self.shards.iter() {
            shard.demonitor(watcher.clone(), mon_ref.clone()).await;
        }
    }

    pub async fn link(&self, a: String, a_principal: Principal, b: String) {
        if let Some(shard) = shard_of(&b).and_then(|s| self.shards.get(s)) {
            shard.link(a, a_principal, b).await;
        }
    }

    pub async fn unlink(&self, a: String, b: String) {
        for shard in self.shards.iter() {
            shard.unlink(a.clone(), b.clone()).await;
        }
    }

    pub async fn trap_exit(&self, session_id: String, on: bool) {
        if let Some(shard) = shard_of(&session_id) {
            if let Some(handle) = self.shards.get(shard) {
                handle.trap_exit(session_id, on).await;
            }
        }
    }

    pub async fn sessions(&self) -> Vec<String> {
        let mut all = Vec::new();
        for shard in self.shards.iter() {
            all.extend(shard.sessions().await);
        }
        all
    }
}

/// Parse the owning shard index encoded in a session id (`"{shard}~{uuid}"`).
fn shard_of(session_id: &str) -> Option<usize> {
    session_id.split_once('~')?.0.parse().ok()
}

/// Map a tenant to a shard by a stable (seed-fixed) hash.
fn shard_of_tenant(tenant: &str, shard_count: usize) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    tenant.hash(&mut hasher);
    (hasher.finish() % shard_count as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::principal::Scope;
    use std::time::Duration;

    fn metrics() -> Arc<crate::metrics::Metrics> {
        Arc::new(crate::metrics::Metrics::default())
    }

    /// A single-shard registry, for unit-testing shard-local semantics with
    /// plain (unprefixed) session ids.
    fn single_shard() -> (RegistryHandle, RegistryDriver) {
        let (router, mut drivers) = registry_cluster(1, 1024, metrics());
        (router.shards[0].clone(), drivers.pop().unwrap())
    }

    fn spawn_registry() -> RegistryHandle {
        let (handle, driver) = single_shard();
        tokio::spawn(driver.run(0));
        handle
    }

    /// Spawn an `n`-shard cluster and return the per-shard handles.
    fn spawn_cluster(n: usize) -> Vec<RegistryHandle> {
        let (router, drivers) = registry_cluster(n, 1024, metrics());
        for d in drivers {
            tokio::spawn(d.run(0));
        }
        (0..n).map(|i| router.shards[i].clone()).collect()
    }

    /// Spawn an `n`-shard cluster and return the full router (delivery path).
    fn spawn_router(n: usize) -> Router {
        let (router, drivers) = registry_cluster(n, 1024, metrics());
        for d in drivers {
            tokio::spawn(d.run(0));
        }
        router
    }

    /// Test principal in `tenant` with full action scopes.
    fn tp(tenant: &str) -> Principal {
        Principal::new("test", tenant, [Scope::Publish, Scope::Control])
    }

    async fn recv(rx: &mut mpsc::Receiver<AxonEvent>) -> Option<AxonEvent> {
        tokio::time::timeout(Duration::from_millis(200), rx.recv())
            .await
            .ok()
            .flatten()
    }

    #[tokio::test]
    async fn publish_excludes_sender_and_reaches_others() {
        let router = spawn_router(4);
        let (a_tx, mut a_rx) = mpsc::channel::<AxonEvent>(8);
        let (b_tx, mut b_rx) = mpsc::channel::<AxonEvent>(8);
        let a = router.register(a_tx, tp("acme")).await;
        let _b = router.register(b_tx, tp("acme")).await;

        router
            .publish(
                AxonEvent::new("chat.created", &a, serde_json::json!({})),
                Some(a.clone()),
                Some(tp("acme")),
            )
            .await;

        assert_eq!(recv(&mut b_rx).await.unwrap().topic, "chat.created");
        assert!(recv(&mut a_rx).await.is_none(), "sender must not get its own event");
    }

    #[tokio::test]
    async fn publish_is_scoped_to_tenant() {
        let router = spawn_router(4);
        let (a_tx, mut a_rx) = mpsc::channel(8);
        let (b_tx, mut b_rx) = mpsc::channel(8);
        let (c_tx, mut c_rx) = mpsc::channel(8);
        let ap = Principal::new("a", "acme", [Scope::Publish]);
        let a = router.register(a_tx, ap.clone()).await;
        let _b = router
            .register(b_tx, Principal::new("b", "acme", [Scope::Publish]))
            .await;
        let _c = router
            .register(c_tx, Principal::new("c", "other", [Scope::Publish]))
            .await;

        router
            .publish(
                AxonEvent::new("chat", &a, serde_json::json!({})),
                Some(a.clone()),
                Some(ap),
            )
            .await;

        assert!(recv(&mut a_rx).await.is_none(), "sender excluded");
        assert_eq!(recv(&mut b_rx).await.unwrap().topic, "chat");
        assert!(recv(&mut c_rx).await.is_none(), "cross-tenant peer excluded");
    }

    #[tokio::test]
    async fn admin_publish_crosses_tenants() {
        let router = spawn_router(4);
        let (ops_tx, _ops_rx) = mpsc::channel(8);
        let (c_tx, mut c_rx) = mpsc::channel(8);
        let ops_p = Principal::new("ops", "svc", [Scope::Admin]);
        let ops = router.register(ops_tx, ops_p.clone()).await;
        let _c = router
            .register(c_tx, Principal::new("c", "other", [Scope::Publish]))
            .await;

        router
            .publish(
                AxonEvent::new("broadcast", &ops, serde_json::json!({})),
                Some(ops),
                Some(ops_p),
            )
            .await;
        assert_eq!(recv(&mut c_rx).await.unwrap().topic, "broadcast");
    }

    #[tokio::test]
    async fn admin_receives_across_tenants() {
        let router = spawn_router(4);
        let (w_tx, mut w_rx) = mpsc::channel(8);
        let (a_tx, _a_rx) = mpsc::channel(8);
        let _w = router
            .register(w_tx, Principal::new("worker", "svc", [Scope::Admin]))
            .await;
        let ap = Principal::new("a", "acme", [Scope::Publish]);
        let a = router.register(a_tx, ap.clone()).await;

        router
            .publish(AxonEvent::new("chat", &a, serde_json::json!({})), Some(a), Some(ap))
            .await;
        assert_eq!(recv(&mut w_rx).await.unwrap().topic, "chat");
    }

    #[tokio::test]
    async fn parallel_publishers_all_deliver() {
        // Many publishers fan out concurrently through the shared directory;
        // every message must reach the single subscriber.
        let router = spawn_router(4);
        let (rx_tx, mut rx) = mpsc::channel::<AxonEvent>(256);
        let _sub = router.register(rx_tx, tp("acme")).await;

        let mut senders = Vec::new();
        for _ in 0..16 {
            let (tx, _r) = mpsc::channel(4);
            senders.push(router.register(tx, tp("acme")).await);
        }

        let mut tasks = Vec::new();
        for id in senders {
            let r = router.clone();
            tasks.push(tokio::spawn(async move {
                r.publish(
                    AxonEvent::new("ping", &id, serde_json::json!({})),
                    Some(id),
                    Some(tp("acme")),
                )
                .await;
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        let mut count = 0;
        while recv(&mut rx).await.is_some() {
            count += 1;
        }
        assert_eq!(count, 16, "subscriber must receive one event per publisher");
    }

    #[tokio::test]
    async fn consumer_group_load_balances_across_members() {
        // Three workers share a group; 30 publishes must be delivered exactly
        // once each and spread across the members (competing consumers).
        let router = spawn_router(4);
        let (p_tx, _p_rx) = mpsc::channel(8);
        let publisher = router.register(p_tx, tp("acme")).await;

        let mut rxs = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = mpsc::channel::<AxonEvent>(64);
            let id = router.register(tx, tp("acme")).await;
            router.set_group(&id, Some("workers".into()), None).await;
            rxs.push(rx);
        }

        for _ in 0..30 {
            router
                .publish(
                    AxonEvent::new("job", &publisher, serde_json::json!({})),
                    Some(publisher.clone()),
                    Some(tp("acme")),
                )
                .await;
        }

        let mut total = 0;
        let mut per_member = Vec::new();
        for mut rx in rxs {
            let mut n = 0;
            while recv(&mut rx).await.is_some() {
                n += 1;
            }
            per_member.push(n);
            total += n;
        }
        assert_eq!(total, 30, "each job delivered exactly once");
        assert!(
            per_member.iter().all(|&n| n > 0),
            "every member should get a share, got {per_member:?}"
        );
    }

    #[tokio::test]
    async fn ungrouped_subscriber_still_gets_everything() {
        // A logger (no group) sees every event while group members share.
        let router = spawn_router(2);
        let (p_tx, _p_rx) = mpsc::channel(8);
        let publisher = router.register(p_tx, tp("acme")).await;

        let (log_tx, mut log_rx) = mpsc::channel::<AxonEvent>(64);
        let _logger = router.register(log_tx, tp("acme")).await; // ungrouped

        let (w1, mut _r1) = mpsc::channel::<AxonEvent>(64);
        let (w2, mut _r2) = mpsc::channel::<AxonEvent>(64);
        let id1 = router.register(w1, tp("acme")).await;
        let id2 = router.register(w2, tp("acme")).await;
        router.set_group(&id1, Some("g".into()), None).await;
        router.set_group(&id2, Some("g".into()), None).await;

        for _ in 0..10 {
            router
                .publish(
                    AxonEvent::new("evt", &publisher, serde_json::json!({})),
                    Some(publisher.clone()),
                    Some(tp("acme")),
                )
                .await;
        }

        let mut logged = 0;
        while recv(&mut log_rx).await.is_some() {
            logged += 1;
        }
        assert_eq!(logged, 10, "ungrouped logger sees all events");
    }

    #[tokio::test]
    async fn consumer_group_fails_over_from_full_member() {
        // If the round-robin member's mailbox is full, delivery fails over to a
        // live member — the job is not dropped.
        let router = spawn_router(1);
        let (p_tx, _p_rx) = mpsc::channel(8);
        let publisher = router.register(p_tx, tp("acme")).await;

        // Capacity-1 member, pre-filled so it is always Full.
        let (full_tx, _full_rx) = mpsc::channel::<AxonEvent>(1);
        full_tx
            .try_send(AxonEvent::new("filler", "x", serde_json::json!({})))
            .unwrap();
        let full_id = router.register(full_tx, tp("acme")).await;
        router.set_group(&full_id, Some("g".into()), None).await;

        let (live_tx, mut live_rx) = mpsc::channel::<AxonEvent>(64);
        let live_id = router.register(live_tx, tp("acme")).await;
        router.set_group(&live_id, Some("g".into()), None).await;

        for _ in 0..6 {
            router
                .publish(
                    AxonEvent::new("job", &publisher, serde_json::json!({})),
                    Some(publisher.clone()),
                    Some(tp("acme")),
                )
                .await;
        }

        let mut got = 0;
        while recv(&mut live_rx).await.is_some() {
            got += 1;
        }
        assert_eq!(got, 6, "all jobs failed over to the live member");
    }

    #[tokio::test]
    async fn cross_node_publish_delivers_on_the_other_node() {
        use crate::transport::ClusterTransport;
        use tokio::sync::mpsc::unbounded_channel;

        // A linked transport: forwarding on node A enqueues to node B's inbound,
        // standing in for the network (NATS) without needing a broker.
        struct Linked {
            out: tokio::sync::mpsc::UnboundedSender<(String, AxonEvent)>,
        }
        impl ClusterTransport for Linked {
            fn forward(&self, tenant: &str, event: &AxonEvent) {
                let _ = self.out.send((tenant.to_string(), event.clone()));
            }
        }

        let (tx_to_b, mut rx_b) = unbounded_channel::<(String, AxonEvent)>();
        let (tx_to_a, mut _rx_a) = unbounded_channel::<(String, AxonEvent)>();

        let (router_a, drivers_a) =
            registry_cluster_with_transport(2, 1024, metrics(), Arc::new(Linked { out: tx_to_b }));
        let (router_b, drivers_b) =
            registry_cluster_with_transport(2, 1024, metrics(), Arc::new(Linked { out: tx_to_a }));
        for d in drivers_a {
            tokio::spawn(d.run(0));
        }
        for d in drivers_b {
            tokio::spawn(d.run(0));
        }

        // Inbound glue: drain node B's queue into node B's local delivery.
        let rb = router_b.clone();
        tokio::spawn(async move {
            while let Some((tenant, event)) = rx_b.recv().await {
                rb.inject_remote(&tenant, event).await;
            }
        });

        // A subscriber lives on node B; the publisher lives on node A.
        let (sub_tx, mut sub_rx) = mpsc::channel::<AxonEvent>(8);
        let _sub = router_b.register(sub_tx, tp("acme")).await;
        let (a_tx, _a_rx) = mpsc::channel::<AxonEvent>(8);
        let publisher = router_a.register(a_tx, tp("acme")).await;

        router_a
            .publish(
                AxonEvent::new("cross.node", &publisher, serde_json::json!({})),
                Some(publisher.clone()),
                Some(tp("acme")),
            )
            .await;

        // Delivered across the "network" to node B's subscriber.
        let got = recv(&mut sub_rx).await.expect("subscriber on node B receives");
        assert_eq!(got.topic, "cross.node");
        // Loop prevention: the injected event is not re-forwarded, so B's queue
        // produces exactly one delivery (no echo storm).
        assert!(recv(&mut sub_rx).await.is_none(), "no duplicate / no loop");
    }

    #[tokio::test]
    async fn cross_node_delivery_respects_tenant_scope() {
        use crate::transport::ClusterTransport;
        use tokio::sync::mpsc::unbounded_channel;

        struct Sink {
            out: tokio::sync::mpsc::UnboundedSender<(String, AxonEvent)>,
        }
        impl ClusterTransport for Sink {
            fn forward(&self, tenant: &str, event: &AxonEvent) {
                let _ = self.out.send((tenant.to_string(), event.clone()));
            }
        }

        let (tx, mut rx) = unbounded_channel::<(String, AxonEvent)>();
        let (router_a, da) =
            registry_cluster_with_transport(2, 1024, metrics(), Arc::new(Sink { out: tx }));
        let (router_b, db) = registry_cluster(2, 1024, metrics());
        for d in da {
            tokio::spawn(d.run(0));
        }
        for d in db {
            tokio::spawn(d.run(0));
        }
        let rb = router_b.clone();
        tokio::spawn(async move {
            while let Some((tenant, event)) = rx.recv().await {
                rb.inject_remote(&tenant, event).await;
            }
        });

        // Node B has a subscriber in a *different* tenant.
        let (other_tx, mut other_rx) = mpsc::channel::<AxonEvent>(8);
        let _other = router_b
            .register(other_tx, tp("beta"))
            .await;
        let (a_tx, _a_rx) = mpsc::channel::<AxonEvent>(8);
        let publisher = router_a.register(a_tx, tp("acme")).await;

        router_a
            .publish(
                AxonEvent::new("scoped", &publisher, serde_json::json!({})),
                Some(publisher.clone()),
                Some(tp("acme")),
            )
            .await;

        // The acme event must not reach the beta subscriber on node B.
        assert!(
            recv(&mut other_rx).await.is_none(),
            "cross-tenant isolation holds across nodes"
        );
    }

    #[tokio::test]
    async fn mesh_weighted_subset_routing() {
        // Two workers form service "svc": one on subset v1, one on v2. A
        // 80/20 route must split traffic across the subsets accordingly.
        let router = spawn_router(4);
        let (p_tx, _p_rx) = mpsc::channel(8);
        let publisher = router.register(p_tx, tp("acme")).await;

        let (v1_tx, mut v1_rx) = mpsc::channel::<AxonEvent>(256);
        let (v2_tx, mut v2_rx) = mpsc::channel::<AxonEvent>(256);
        let v1 = router.register(v1_tx, tp("acme")).await;
        let v2 = router.register(v2_tx, tp("acme")).await;
        router.set_group(&v1, Some("svc".into()), Some("v1".into())).await;
        router.set_group(&v2, Some("svc".into()), Some("v2".into())).await;
        router.mesh_set_route("svc", vec![("v1".into(), 80), ("v2".into(), 20)]);

        for _ in 0..100 {
            router
                .publish(
                    AxonEvent::new("job", &publisher, serde_json::json!({})),
                    Some(publisher.clone()),
                    Some(tp("acme")),
                )
                .await;
        }

        let mut c1 = 0;
        while recv(&mut v1_rx).await.is_some() {
            c1 += 1;
        }
        let mut c2 = 0;
        while recv(&mut v2_rx).await.is_some() {
            c2 += 1;
        }
        assert_eq!(c1 + c2, 100, "every job delivered exactly once");
        assert!((70..=90).contains(&c1), "v1 share was {c1}/100 (want ~80)");
    }

    #[tokio::test]
    async fn monitor_across_tenants_is_denied() {
        let handle = spawn_registry();
        let (w_tx, mut w_rx) = mpsc::channel(8);
        let (t_tx, _t_rx) = mpsc::channel(8);
        let w = Principal::new("w", "acme", [Scope::Control]);
        handle.register("w".into(), w_tx, w.clone()).await;
        handle
            .register("t".into(), t_tx, Principal::new("t", "other", [Scope::Publish]))
            .await;

        handle.monitor("w".into(), w, "t".into()).await;

        let ev = recv(&mut w_rx).await.expect("watcher should be notified");
        assert_eq!(ev.topic, "sys.denied");
        assert_eq!(ev.payload["op"], "monitor");
    }

    #[tokio::test]
    async fn monitor_receives_down_on_target_exit() {
        let handle = spawn_registry();
        let (w_tx, mut w_rx) = mpsc::channel::<AxonEvent>(8);
        let (t_tx, _t_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("watcher".into(), w_tx, tp("t")).await;
        handle.register("target".into(), t_tx, tp("t")).await;

        let mon_ref = handle.monitor("watcher".into(), tp("t"), "target".into()).await;
        handle.deregister("target".into(), ExitReason::Abnormal("kaboom".into())).await;

        let down = recv(&mut w_rx).await.expect("watcher should get DOWN");
        assert_eq!(down.topic, "session.down");
        assert_eq!(down.payload["ref"], serde_json::json!(mon_ref));
        assert_eq!(down.payload["reason"], serde_json::json!("kaboom"));
    }

    #[tokio::test]
    async fn monitoring_absent_target_fires_noproc_immediately() {
        let handle = spawn_registry();
        let (w_tx, mut w_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("watcher".into(), w_tx, tp("t")).await;

        handle.monitor("watcher".into(), tp("t"), "ghost".into()).await;
        let down = recv(&mut w_rx).await.expect("immediate DOWN");
        assert_eq!(down.payload["reason"], serde_json::json!("noproc"));
    }

    #[tokio::test]
    async fn abnormal_exit_propagates_through_link() {
        let handle = spawn_registry();
        let (a_tx, _a_rx) = mpsc::channel::<AxonEvent>(8);
        let (b_tx, mut b_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("a".into(), a_tx, tp("t")).await;
        handle.register("b".into(), b_tx, tp("t")).await;
        handle.link("a".into(), tp("t"), "b".into()).await;

        let (obs_tx, mut obs_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("obs".into(), obs_tx, tp("t")).await;
        handle.monitor("obs".into(), tp("t"), "b".into()).await;

        handle.deregister("a".into(), ExitReason::Abnormal("crash".into())).await;

        let exit = recv(&mut b_rx).await.expect("b gets EXIT");
        assert_eq!(exit.topic, "session.exit");
        let down = recv(&mut obs_rx).await.expect("obs sees b DOWN");
        assert_eq!(down.payload["session_id"], serde_json::json!("b"));
        assert_eq!(down.payload["reason"], serde_json::json!("crash"));
    }

    #[tokio::test]
    async fn trap_exit_converts_link_death_into_a_message() {
        let handle = spawn_registry();
        let (a_tx, _a_rx) = mpsc::channel::<AxonEvent>(8);
        let (b_tx, mut b_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("a".into(), a_tx, tp("t")).await;
        handle.register("b".into(), b_tx, tp("t")).await;
        handle.link("a".into(), tp("t"), "b".into()).await;
        handle.trap_exit("b".into(), true).await;

        handle.deregister("a".into(), ExitReason::Abnormal("crash".into())).await;

        let exit = recv(&mut b_rx).await.expect("b gets EXIT message");
        assert_eq!(exit.topic, "session.exit");
        assert_eq!(exit.payload["from"], serde_json::json!("a"));
        assert!(handle.sessions().await.contains(&"b".to_string()), "b must survive");
    }

    #[tokio::test]
    async fn normal_exit_does_not_disturb_links() {
        let handle = spawn_registry();
        let (a_tx, _a_rx) = mpsc::channel::<AxonEvent>(8);
        let (b_tx, mut b_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("a".into(), a_tx, tp("t")).await;
        handle.register("b".into(), b_tx, tp("t")).await;
        handle.link("a".into(), tp("t"), "b".into()).await;

        handle.deregister("a".into(), ExitReason::Normal).await;

        assert!(recv(&mut b_rx).await.is_none(), "normal exit must not notify links");
        assert!(handle.sessions().await.contains(&"b".to_string()));
    }

    #[tokio::test]
    async fn state_survives_a_registry_restart() {
        let (handle, driver) = single_shard();
        let g0 = tokio::spawn(driver.clone().run(0));

        let (a_tx, mut a_rx) = mpsc::channel::<AxonEvent>(8);
        handle.register("a".into(), a_tx, tp("t")).await;

        loop {
            if handle.sessions().await.contains(&"a".to_string()) {
                break;
            }
            tokio::task::yield_now().await;
        }

        g0.abort();
        let _g1 = tokio::spawn(driver.clone().run(1));

        loop {
            match tokio::time::timeout(Duration::from_millis(50), handle.sessions()).await {
                Ok(ids) if ids.contains(&"a".to_string()) => break,
                _ => tokio::task::yield_now().await,
            }
        }

        // The session survived the restart and is still reachable via the actor.
        handle
            .route_to(
                "a".into(),
                AxonEvent::new("after.restart", "sys", serde_json::json!({})),
            )
            .await;
        assert_eq!(recv(&mut a_rx).await.unwrap().topic, "after.restart");
    }

    // ---- sharding ----

    #[test]
    fn session_id_encodes_its_shard() {
        assert_eq!(shard_of("3~abc"), Some(3));
        assert_eq!(shard_of("0~x"), Some(0));
        assert_eq!(shard_of("no-prefix"), None);
    }

    #[tokio::test]
    async fn router_places_a_tenant_on_a_deterministic_shard() {
        let (router, drivers) = registry_cluster(4, 1024, metrics());
        for d in drivers {
            tokio::spawn(d.run(0));
        }
        let (tx, _rx) = mpsc::channel(8);
        let id = router.register(tx, Principal::new("u", "acme", [Scope::Publish])).await;
        let expected = shard_of_tenant("acme", 4);
        assert_eq!(shard_of(&id), Some(expected));
        // The owning shard sees it; the others do not.
        assert!(router.sessions().await.contains(&id));
    }

    #[tokio::test]
    async fn cross_shard_monitor_fires_down() {
        // Two shards; worker on shard 0 (admin) monitors a target on shard 1.
        let shards = spawn_cluster(2);
        let (w_tx, mut w_rx) = mpsc::channel::<AxonEvent>(8);
        let (t_tx, _t_rx) = mpsc::channel::<AxonEvent>(8);
        let admin = Principal::new("worker", "svc", [Scope::Admin]);
        shards[0].register("0~worker".into(), w_tx, admin.clone()).await;
        shards[1]
            .register("1~target".into(), t_tx, Principal::new("t", "acme", [Scope::Publish]))
            .await;

        // Monitor is stored on the target's shard (1); watcher lives on shard 0.
        shards[1].monitor("0~worker".into(), admin, "1~target".into()).await;
        shards[1]
            .deregister("1~target".into(), ExitReason::Abnormal("boom".into()))
            .await;

        let down = recv(&mut w_rx).await.expect("worker gets DOWN across shards");
        assert_eq!(down.topic, "session.down");
        assert_eq!(down.payload["session_id"], serde_json::json!("1~target"));
    }

    #[tokio::test]
    async fn cross_shard_link_propagates_exit() {
        let shards = spawn_cluster(2);
        let (w_tx, mut w_rx) = mpsc::channel::<AxonEvent>(8);
        let (t_tx, _t_rx) = mpsc::channel::<AxonEvent>(8);
        let admin = Principal::new("worker", "svc", [Scope::Admin]);
        shards[0].register("0~worker".into(), w_tx, admin.clone()).await;
        shards[1]
            .register("1~target".into(), t_tx, Principal::new("t", "acme", [Scope::Publish]))
            .await;

        // Link routed to b's shard (1), which stores both directions.
        shards[1].link("0~worker".into(), admin, "1~target".into()).await;
        shards[1]
            .deregister("1~target".into(), ExitReason::Abnormal("boom".into()))
            .await;

        let exit = recv(&mut w_rx).await.expect("worker gets EXIT across shards");
        assert_eq!(exit.topic, "session.exit");
        assert_eq!(exit.payload["from"], serde_json::json!("1~target"));
    }
}
