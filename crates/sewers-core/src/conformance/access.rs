//! Conformance cases for users and access policy rules.

use chrono::{TimeDelta, Utc};

use crate::store::{
    ChangeKind, MetadataStore, PolicyRule, SessionRevocation, StoreError, User, token_hash,
};

use super::{all_changes, kinds};

/// Runs every access case, each against a fresh store from `fresh`.
pub async fn run_all<S, F, Fut>(mut fresh: F)
where
    S: MetadataStore,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = S>,
{
    creates_and_finds_users(fresh().await).await;
    deleting_a_user_removes_their_rules(fresh().await).await;
    adds_and_removes_policy_rules(fresh().await).await;
    keeps_session_revocations_until_they_expire(fresh().await).await;
    keeps_one_session_secret(fresh().await).await;
    keeps_identity_keys(fresh().await).await;
}

fn user(name: &str, token: &str) -> User {
    User {
        name: name.into(),
        token_hash: token_hash(token),
        created_at: chrono::Utc::now(),
    }
}

fn rule(ptype: &str, values: &[&str]) -> PolicyRule {
    PolicyRule {
        ptype: ptype.into(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    }
}

async fn creates_and_finds_users(store: impl MetadataStore) {
    let head = store.change_head().await.unwrap();
    store.create_user(&user("bob", "t-bob")).await.unwrap();
    store.create_user(&user("alice", "t-alice")).await.unwrap();
    let found = store
        .user_by_token_hash(&token_hash("t-alice"))
        .await
        .unwrap()
        .expect("alice");
    assert_eq!(found.name, "alice");
    assert_eq!(found.token_hash, token_hash("t-alice"));
    assert_eq!(
        store.user_by_token_hash(&token_hash("nope")).await.unwrap(),
        None
    );
    assert_eq!(
        store
            .list_users()
            .await
            .unwrap()
            .iter()
            .map(|u| u.name.as_str())
            .collect::<Vec<_>>(),
        ["alice", "bob"]
    );
    // Names and tokens are unique.
    assert!(matches!(
        store.create_user(&user("alice", "t-other")).await,
        Err(StoreError::DuplicateUser(ref n)) if n == "alice"
    ));
    assert!(matches!(
        store.create_user(&user("carol", "t-alice")).await,
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(store.list_users().await.unwrap().len(), 2);
    assert_eq!(
        kinds(&all_changes(&store, head.as_ref()).await),
        [ChangeKind::AccessChanged, ChangeKind::AccessChanged]
    );
}

async fn deleting_a_user_removes_their_rules(store: impl MetadataStore) {
    store.create_user(&user("alice", "t-alice")).await.unwrap();
    store.create_user(&user("bob", "t-bob")).await.unwrap();
    for r in [
        rule("g", &["alice", "operator"]),
        rule("p", &["alice", "dag/etl", "trigger"]),
        rule("g", &["bob", "viewer"]),
    ] {
        assert!(store.add_policy_rule(&r).await.unwrap());
    }
    assert!(store.delete_user("alice").await.unwrap());
    assert!(!store.delete_user("alice").await.unwrap());
    assert_eq!(
        store
            .user_by_token_hash(&token_hash("t-alice"))
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store.policy_rules().await.unwrap(),
        [rule("g", &["bob", "viewer"])]
    );
}

async fn adds_and_removes_policy_rules(store: impl MetadataStore) {
    let head = store.change_head().await.unwrap();
    let team = rule("p", &["team-a", "dag/team_a_*", "trigger"]);
    let member = rule("g", &["alice", "team-a"]);
    assert!(store.add_policy_rule(&team).await.unwrap());
    assert!(store.add_policy_rule(&member).await.unwrap());
    // Adding it again changes nothing.
    assert!(!store.add_policy_rule(&team).await.unwrap());
    // Sorted by type, then values.
    assert_eq!(
        store.policy_rules().await.unwrap(),
        [member.clone(), team.clone()]
    );
    assert!(store.remove_policy_rule(&team).await.unwrap());
    assert!(!store.remove_policy_rule(&team).await.unwrap());
    assert_eq!(store.policy_rules().await.unwrap(), [member]);
    // Only actual changes are recorded.
    assert_eq!(
        kinds(&all_changes(&store, head.as_ref()).await),
        [
            ChangeKind::AccessChanged,
            ChangeKind::AccessChanged,
            ChangeKind::AccessChanged
        ]
    );
    // Rules need a type and values.
    assert!(matches!(
        store.add_policy_rule(&rule("x", &["a"])).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.add_policy_rule(&rule("p", &[])).await,
        Err(StoreError::Invalid(_))
    ));
}

async fn keeps_session_revocations_until_they_expire(store: impl MetadataStore) {
    // Stores keep microseconds.
    let now = Utc::now();
    let now = now - TimeDelta::nanoseconds(i64::from(now.timestamp_subsec_nanos() % 1000));
    let hour = TimeDelta::hours(1);
    assert!(store.session_revocations().await.unwrap().is_empty());
    store
        .revoke_sessions("kc sub alice", now, now + hour)
        .await
        .unwrap();
    store
        .revoke_sessions("kc sid s-1", now - hour, now + hour)
        .await
        .unwrap();
    // Gone already: not kept.
    store
        .revoke_sessions("kc sub old", now - hour * 3, now - hour)
        .await
        .unwrap();
    let revoked = |key: &str, at, until| SessionRevocation {
        key: key.into(),
        at,
        until,
    };
    assert_eq!(
        store.session_revocations().await.unwrap(),
        [
            revoked("kc sid s-1", now - hour, now + hour),
            revoked("kc sub alice", now, now + hour),
        ]
    );
    // Signing out again: the later time, and the later expiry, win.
    store
        .revoke_sessions("kc sub alice", now + hour, now + hour * 2)
        .await
        .unwrap();
    store
        .revoke_sessions("kc sub alice", now - hour, now)
        .await
        .unwrap();
    assert_eq!(
        store.session_revocations().await.unwrap()[1],
        revoked("kc sub alice", now + hour, now + hour * 2)
    );
}

async fn keeps_one_session_secret(store: impl MetadataStore) {
    // The first caller's candidate becomes the secret; later ones get it.
    let first = store.session_secret([1; 32]).await.unwrap();
    assert_eq!(first, [1; 32]);
    assert_eq!(store.session_secret([2; 32]).await.unwrap(), [1; 32]);
}

fn identity_key(kid: &str, minutes_ago: i64) -> crate::identity::IdentityKey {
    crate::identity::IdentityKey {
        kid: kid.into(),
        created_at: Utc::now() - TimeDelta::minutes(minutes_ago),
        private_der: kid.as_bytes().to_vec(),
        public_jwk: serde_json::json!({ "kty": "RSA", "kid": kid }),
    }
}

async fn keeps_identity_keys(store: impl MetadataStore) {
    use crate::identity::KeyAddition::{IfNone, Rotate};
    let kids = |keys: Vec<crate::identity::IdentityKey>| {
        keys.into_iter().map(|k| k.kid).collect::<Vec<_>>()
    };
    assert_eq!(
        kids(store.identity_keys().await.unwrap()),
        Vec::<String>::new()
    );
    // The first scheduler's key wins; later ones get it.
    let first = store
        .add_identity_key(identity_key("a", 30), IfNone)
        .await
        .unwrap();
    assert_eq!(kids(first.clone()), ["a"]);
    assert_eq!(first[0].private_der, b"a");
    assert_eq!(
        kids(
            store
                .add_identity_key(identity_key("b", 20), IfNone)
                .await
                .unwrap()
        ),
        ["a"]
    );
    // Rotating adds a key that signs from now on (the newest, first),
    // keeps the one before it for the tokens it signed, and drops older
    // ones.
    assert_eq!(
        kids(
            store
                .add_identity_key(identity_key("c", 10), Rotate)
                .await
                .unwrap()
        ),
        ["c", "a"]
    );
    assert_eq!(
        kids(
            store
                .add_identity_key(identity_key("d", 0), Rotate)
                .await
                .unwrap()
        ),
        ["d", "c"]
    );
    let keys = store.identity_keys().await.unwrap();
    assert_eq!(kids(keys.clone()), ["d", "c"]);
    assert_eq!(keys[0].private_der, b"d");
    assert_eq!(keys[0].public_jwk["kid"], "d");
    // Added again by an IfNone, nothing changes.
    assert_eq!(
        kids(
            store
                .add_identity_key(identity_key("e", 0), IfNone)
                .await
                .unwrap()
        ),
        ["d", "c"]
    );
    // A key held in a KMS: only its public part. Published again (by
    // another scheduler), it's still one key.
    let mut kms = identity_key("kms", 0);
    kms.private_der.clear();
    for _ in 0..2 {
        assert_eq!(
            kids(store.add_identity_key(kms.clone(), Rotate).await.unwrap()),
            ["kms", "d"]
        );
    }
    let keys = store.identity_keys().await.unwrap();
    assert!(keys[0].is_held_elsewhere());
    assert_eq!(keys[0].public_jwk["kid"], "kms");
    assert!(!keys[1].is_held_elsewhere());
}
