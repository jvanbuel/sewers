//! Role-based access control with [Casbin](https://casbin.org): which user
//! may do what to which DAG or asset.
//!
//! Policy rules live in the metadata store (so every API process enforces
//! the same ones) and are loaded into an in-memory enforcer, reloaded when
//! they change. Three roles are built in and always present:
//!
//! | Role | May |
//! |---|---|
//! | `viewer` | read everything |
//! | `operator` | read, and trigger, pause, backfill, cancel, clear, mark and report materializations, on everything |
//! | `admin` | anything, including pushing DAGs and managing users and policies |
//!
//! Objects are `dag/<name>`, `asset/<key>` and `all` (the whole system,
//! e.g. for managing users); rules may end in `*` to match a prefix
//! (`dag/team_a_*`), or be `*` alone for everything. Actions are the
//! [`Action`] names (`read`, `trigger`, …) or `*`.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use casbin::{CoreApi, DefaultModel, Enforcer, MemoryAdapter, MgmtApi};
use sewers_core::PolicyRule;

use crate::auth::{Action, Resource};

/// RBAC with prefix-matched objects.
pub const MODEL: &str = r#"
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[role_definition]
g = _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub) && keyMatch(r.obj, p.obj) && (p.act == "*" || r.act == p.act)
"#;

/// The built-in roles' permissions.
pub const BUILT_IN: &[[&str; 3]] = &[
    ["viewer", "*", "read"],
    ["operator", "*", "read"],
    ["operator", "*", "materialize"],
    ["operator", "*", "pause"],
    ["operator", "*", "trigger"],
    ["operator", "*", "backfill"],
    ["operator", "*", "cancel"],
    ["operator", "*", "clear"],
    ["operator", "*", "mark"],
    ["admin", "*", "*"],
];

impl Action {
    /// The action's name in policy rules.
    pub fn name(self) -> &'static str {
        match self {
            Action::Read => "read",
            Action::Materialize => "materialize",
            Action::Pause => "pause",
            Action::Trigger => "trigger",
            Action::Backfill => "backfill",
            Action::Cancel => "cancel",
            Action::Clear => "clear",
            Action::Mark => "mark",
            Action::Push => "push",
            Action::Admin => "admin",
        }
    }

    /// Every action, for listing what a caller may do.
    pub const ALL: [Action; 10] = [
        Action::Read,
        Action::Materialize,
        Action::Pause,
        Action::Trigger,
        Action::Backfill,
        Action::Cancel,
        Action::Clear,
        Action::Mark,
        Action::Push,
        Action::Admin,
    ];
}

impl Resource {
    /// The resource's name in policy rules.
    pub fn object(&self) -> String {
        match self {
            Resource::All => "all".into(),
            Resource::Dag(name) => format!("dag/{name}"),
            Resource::Asset(key) => format!("asset/{key}"),
        }
    }
}

/// The enforcer for the current rules, and the users that exist.
pub struct Rbac {
    /// `None` until the first load: everything is refused.
    current: RwLock<Option<Arc<Snapshot>>>,
}

struct Snapshot {
    enforcer: Enforcer,
    users: HashSet<String>,
    /// `g` rules: (member, role).
    groups: Vec<(String, String)>,
    /// Every subject some rule names.
    named: HashSet<String>,
}

async fn enforcer(rules: &[PolicyRule]) -> Result<Enforcer, casbin::Error> {
    let model = DefaultModel::from_str(MODEL).await?;
    let mut e = Enforcer::new(model, MemoryAdapter::default()).await?;
    let mut policies: Vec<Vec<String>> = BUILT_IN
        .iter()
        .map(|r| r.iter().map(|v| (*v).to_owned()).collect())
        .collect();
    policies.extend(
        rules
            .iter()
            .filter(|r| r.ptype == "p")
            .map(|r| r.values.clone()),
    );
    e.add_policies(policies).await?;
    let groups: Vec<Vec<String>> = rules
        .iter()
        .filter(|r| r.ptype == "g")
        .map(|r| r.values.clone())
        .collect();
    if !groups.is_empty() {
        e.add_grouping_policies(groups).await?;
    }
    Ok(e)
}

impl Default for Rbac {
    fn default() -> Self {
        Self::new()
    }
}

impl Rbac {
    /// Refuses everything until the first [`Rbac::load`].
    pub fn new() -> Self {
        Self {
            current: RwLock::new(None),
        }
    }

    /// Replaces the rules (the built-in ones are always added) and the set
    /// of existing users.
    pub async fn load(
        &self,
        rules: &[PolicyRule],
        users: HashSet<String>,
    ) -> Result<(), casbin::Error> {
        let snapshot = Snapshot {
            enforcer: enforcer(rules).await?,
            users,
            groups: rules
                .iter()
                .filter(|r| r.ptype == "g")
                .map(|r| (r.values[0].clone(), r.values[1].clone()))
                .collect(),
            named: rules
                .iter()
                .flat_map(|r| match r.ptype.as_str() {
                    "g" => r.values.iter().take(2).cloned().collect::<Vec<_>>(),
                    _ => r.values.first().cloned().into_iter().collect(),
                })
                .collect(),
        };
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(snapshot));
        Ok(())
    }

    fn snapshot(&self) -> Option<Arc<Snapshot>> {
        self.current
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether `user` may perform `action` on `resource`.
    pub fn allows(&self, user: &str, action: Action, resource: &Resource) -> bool {
        let Some(snapshot) = self.snapshot() else {
            return false;
        };
        snapshot
            .enforcer
            .enforce((user, resource.object().as_str(), action.name()))
            .unwrap_or_else(|e| {
                tracing::error!("access check failed: {e}");
                false
            })
    }

    /// Whether any of `subjects` may perform `action` on `resource`.
    pub fn allows_any(&self, subjects: &[String], action: Action, resource: &Resource) -> bool {
        subjects.iter().any(|s| self.allows(s, action, resource))
    }

    /// The roles any of `subjects` has, directly or through other roles.
    pub fn roles_of(&self, subjects: &[String]) -> Vec<String> {
        let mut roles: Vec<String> = Vec::new();
        for role in subjects.iter().flat_map(|s| self.roles(s)) {
            if !roles.contains(&role) {
                roles.push(role);
            }
        }
        roles
    }

    /// Whether some rule names `subject` (as a member or a rule's subject).
    pub fn names(&self, subject: &str) -> bool {
        self.snapshot().is_some_and(|s| s.named.contains(subject))
    }

    /// The roles `user` has, directly or through other roles.
    pub fn roles(&self, user: &str) -> Vec<String> {
        let Some(snapshot) = self.snapshot() else {
            return Vec::new();
        };
        let mut roles: Vec<String> = Vec::new();
        let mut todo = vec![user.to_owned()];
        while let Some(member) = todo.pop() {
            for (m, role) in &snapshot.groups {
                if *m == member && !roles.contains(role) {
                    roles.push(role.clone());
                    todo.push(role.clone());
                }
            }
        }
        roles
    }

    /// Whether `user` still exists (deleted users' sessions end).
    pub fn has_user(&self, user: &str) -> bool {
        self.snapshot().is_some_and(|s| s.users.contains(user))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(ptype: &str, values: &[&str]) -> PolicyRule {
        PolicyRule {
            ptype: ptype.into(),
            values: values.iter().map(|v| (*v).to_owned()).collect(),
        }
    }

    async fn rbac(rules: &[PolicyRule]) -> Rbac {
        let r = Rbac::new();
        let users = ["alice", "bob", "carol", "dave"]
            .iter()
            .map(|u| (*u).to_owned())
            .collect();
        r.load(rules, users).await.unwrap();
        r
    }

    fn dag(name: &str) -> Resource {
        Resource::Dag(name.into())
    }

    #[tokio::test]
    async fn built_in_roles() {
        let r = rbac(&[
            rule("g", &["alice", "viewer"]),
            rule("g", &["bob", "operator"]),
            rule("g", &["carol", "admin"]),
        ])
        .await;
        assert!(r.allows("alice", Action::Read, &dag("etl")));
        assert!(r.allows(
            "alice",
            Action::Read,
            &Resource::Asset("lake/orders".into())
        ));
        assert!(!r.allows("alice", Action::Trigger, &dag("etl")));
        for action in [
            Action::Trigger,
            Action::Pause,
            Action::Backfill,
            Action::Cancel,
            Action::Clear,
            Action::Mark,
            Action::Materialize,
        ] {
            assert!(r.allows("bob", action, &dag("etl")), "{action:?}");
        }
        assert!(!r.allows("bob", Action::Admin, &Resource::All));
        assert!(r.allows("carol", Action::Admin, &Resource::All));
        assert!(r.allows("carol", Action::Trigger, &dag("etl")));
        // No role, no access.
        assert!(!r.allows("dave", Action::Read, &dag("etl")));
        assert_eq!(r.roles("bob"), ["operator"]);
    }

    #[tokio::test]
    async fn custom_roles_match_by_prefix() {
        let r = rbac(&[
            rule("p", &["team-a", "dag/team_a_*", "read"]),
            rule("p", &["team-a", "dag/team_a_*", "trigger"]),
            rule("p", &["team-a", "asset/lake/team_a/*", "*"]),
            rule("g", &["alice", "team-a"]),
            // Roles can include roles.
            rule("g", &["team-a-lead", "team-a"]),
            rule("p", &["team-a-lead", "dag/team_a_*", "pause"]),
            rule("g", &["bob", "team-a-lead"]),
            // Users can have their own rules too.
            rule("p", &["carol", "dag/etl", "read"]),
        ])
        .await;
        assert!(r.allows("alice", Action::Read, &dag("team_a_orders")));
        assert!(r.allows("alice", Action::Trigger, &dag("team_a_orders")));
        assert!(!r.allows("alice", Action::Pause, &dag("team_a_orders")));
        assert!(!r.allows("alice", Action::Read, &dag("team_b_orders")));
        assert!(r.allows(
            "alice",
            Action::Materialize,
            &Resource::Asset("lake/team_a/x".into())
        ));
        assert!(r.allows("bob", Action::Pause, &dag("team_a_orders")));
        assert!(r.allows("bob", Action::Trigger, &dag("team_a_orders")));
        assert!(r.allows("carol", Action::Read, &dag("etl")));
        assert!(!r.allows("carol", Action::Read, &dag("etl2")));
        let mut roles = r.roles("bob");
        roles.sort();
        assert_eq!(roles, ["team-a", "team-a-lead"]);
    }

    #[tokio::test]
    async fn a_person_may_do_what_any_of_their_subjects_may() {
        let r = rbac(&[
            rule("g", &["group:kc/data-eng", "operator"]),
            rule("p", &["kc:alice", "dag/special", "pause"]),
            rule("p", &["group:kc/viewers", "dag/etl", "read"]),
        ])
        .await;
        let alice = ["kc:alice".to_owned(), "group:kc/data-eng".to_owned()];
        assert!(r.allows_any(&alice, Action::Trigger, &dag("etl")));
        assert!(r.allows_any(&alice, Action::Pause, &dag("special")));
        assert!(!r.allows_any(&alice, Action::Push, &dag("etl")));
        // Without the group, only their own rule.
        assert!(!r.allows_any(&alice[..1], Action::Trigger, &dag("etl")));
        assert!(r.allows_any(&alice[..1], Action::Pause, &dag("special")));
        assert_eq!(r.roles_of(&alice), ["operator"]);
        // Which subjects some rule names (the rest needn't be kept).
        assert!(r.names("group:kc/data-eng"));
        assert!(r.names("group:kc/viewers"));
        assert!(!r.names("group:kc/other"));
        // A person is no user: no user table entry needed, none implied.
        assert!(!r.has_user("kc:alice"));
    }

    #[tokio::test]
    async fn reloading_replaces_the_rules_and_users() {
        let r = rbac(&[rule("g", &["alice", "operator"])]).await;
        assert!(r.allows("alice", Action::Trigger, &dag("etl")));
        assert!(r.has_user("alice"));
        r.load(
            &[rule("g", &["alice", "viewer"])],
            ["alice".to_owned()].into(),
        )
        .await
        .unwrap();
        assert!(!r.allows("alice", Action::Trigger, &dag("etl")));
        assert!(r.allows("alice", Action::Read, &dag("etl")));
        r.load(&[], HashSet::new()).await.unwrap();
        assert!(!r.has_user("alice"));
        assert!(!r.allows("alice", Action::Read, &dag("etl")));
    }
}
