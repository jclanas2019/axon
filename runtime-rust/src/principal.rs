//! Identity and authorization for a connection.
//!
//! A [`Principal`] is attached to every session at connect time. Authentication
//! ("who are you") resolves a credential to a principal; authorization ("what
//! may you do") is decided from the principal's `tenant` and `scopes` at the
//! points where a session can affect others: cross-session publish (fan-out is
//! scoped to a tenant) and the `sys.*` control plane (monitor/link/trap_exit).

use std::collections::HashSet;

/// A capability a principal may hold. `Admin` is a superset: it implies every
/// action scope and the ability to cross tenant boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Scope {
    /// May broadcast to other sessions (fan-out publish).
    Publish,
    /// May use the control plane: monitor/link/trap_exit.
    Control,
    /// Cross-tenant superuser (workers/operators).
    Admin,
}

impl Scope {
    pub fn parse(s: &str) -> Option<Scope> {
        match s.trim().to_ascii_lowercase().as_str() {
            "publish" => Some(Scope::Publish),
            "control" => Some(Scope::Control),
            "admin" => Some(Scope::Admin),
            _ => None,
        }
    }
}

/// The authenticated identity of a connection.
#[derive(Clone, Debug)]
pub struct Principal {
    pub id: String,
    pub tenant: String,
    pub scopes: HashSet<Scope>,
}

impl Principal {
    pub fn new(
        id: impl Into<String>,
        tenant: impl Into<String>,
        scopes: impl IntoIterator<Item = Scope>,
    ) -> Self {
        Self {
            id: id.into(),
            tenant: tenant.into(),
            scopes: scopes.into_iter().collect(),
        }
    }

    pub fn is_admin(&self) -> bool {
        self.scopes.contains(&Scope::Admin)
    }

    /// Whether this principal holds `scope` (admin implies all).
    pub fn can(&self, scope: Scope) -> bool {
        self.is_admin() || self.scopes.contains(&scope)
    }

    /// Whether this principal may reach `other` for delivery/control: same
    /// tenant, or either side is an admin (a cross-tenant worker/operator).
    pub fn may_reach(&self, other: &Principal) -> bool {
        self.tenant == other.tenant || self.is_admin() || other.is_admin()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admin_implies_all_scopes() {
        let p = Principal::new("root", "t", [Scope::Admin]);
        assert!(p.can(Scope::Publish));
        assert!(p.can(Scope::Control));
    }

    #[test]
    fn scope_gating_is_specific() {
        let p = Principal::new("p", "t", [Scope::Publish]);
        assert!(p.can(Scope::Publish));
        assert!(!p.can(Scope::Control));
    }

    #[test]
    fn tenant_isolation_and_admin_crossing() {
        let a = Principal::new("a", "acme", [Scope::Publish]);
        let b = Principal::new("b", "acme", [Scope::Publish]);
        let c = Principal::new("c", "other", [Scope::Publish]);
        let worker = Principal::new("w", "svc", [Scope::Admin]);
        assert!(a.may_reach(&b)); // same tenant
        assert!(!a.may_reach(&c)); // different tenant
        assert!(a.may_reach(&worker)); // recipient is admin
        assert!(worker.may_reach(&c)); // sender is admin
    }
}
