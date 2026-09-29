//! OpenID Connect: the authorization code flow with PKCE, and the ID
//! token's checks (signature against the provider's JWKS, issuer,
//! audience, expiry, nonce).

use std::time::{Duration, Instant};

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::Identity;
use super::config::OidcConfig;

/// What discovery says about the provider.
#[derive(Debug, Clone, Deserialize)]
struct Metadata {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    #[serde(default)]
    userinfo_endpoint: Option<String>,
    jwks_uri: String,
    #[serde(default)]
    token_endpoint_auth_methods_supported: Option<Vec<String>>,
    #[serde(default)]
    end_session_endpoint: Option<String>,
}

/// Keys are fetched again for an unknown `kid` (the provider rotated
/// them), but not more often than this.
const JWKS_REFRESH: Duration = Duration::from_secs(60);

pub(super) struct Oidc {
    config: OidcConfig,
    secret: String,
    http: reqwest::Client,
    meta: tokio::sync::Mutex<Option<Metadata>>,
    jwks: tokio::sync::Mutex<Option<(JwkSet, Instant)>>,
}

#[derive(Deserialize)]
struct TokenResponse {
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    id_token: Option<String>,
}

impl Oidc {
    pub(super) fn new(config: OidcConfig, secret: String, http: reqwest::Client) -> Self {
        Self {
            config,
            secret,
            http,
            meta: tokio::sync::Mutex::new(None),
            jwks: tokio::sync::Mutex::new(None),
        }
    }

    /// Discovery, fetched once (again after a failure).
    async fn metadata(&self) -> Result<Metadata, String> {
        let mut meta = self.meta.lock().await;
        if let Some(m) = &*meta {
            return Ok(m.clone());
        }
        let issuer = self.config.issuer.trim_end_matches('/');
        let url = format!("{issuer}/.well-known/openid-configuration");
        let m: Metadata = self
            .http
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("cannot read the provider's configuration at {url}: {e}"))?
            .json()
            .await
            .map_err(|e| format!("the provider's configuration at {url}: {e}"))?;
        if m.issuer.trim_end_matches('/') != issuer {
            return Err(format!(
                "the provider says its issuer is {}, not {}",
                m.issuer, self.config.issuer
            ));
        }
        *meta = Some(m.clone());
        Ok(m)
    }

    pub(super) async fn authorize_url(
        &self,
        redirect_uri: &str,
        state: &str,
        nonce: &str,
        challenge: &str,
    ) -> Result<String, String> {
        let meta = self.metadata().await?;
        let scopes = self
            .config
            .scopes
            .clone()
            .unwrap_or_else(|| vec!["openid".into(), "profile".into(), "email".into()]);
        let mut url = url::Url::parse(&meta.authorization_endpoint)
            .map_err(|e| format!("authorization endpoint: {e}"))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("scope", &scopes.join(" "))
            .append_pair("state", state)
            .append_pair("nonce", nonce)
            .append_pair("code_challenge", challenge)
            .append_pair("code_challenge_method", "S256");
        Ok(url.into())
    }

    /// Exchanges `code` and checks what comes back: who signed in.
    pub(super) async fn identify(
        &self,
        code: &str,
        verifier: &str,
        nonce: &str,
        redirect_uri: &str,
    ) -> Result<Identity, String> {
        let meta = self.metadata().await?;
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri),
            ("code_verifier", verifier),
        ];
        // `client_secret_basic` is the default when the provider doesn't say.
        let basic = meta
            .token_endpoint_auth_methods_supported
            .as_ref()
            .is_none_or(|m| m.iter().any(|m| m == "client_secret_basic"));
        let mut req = self.http.post(&meta.token_endpoint);
        if basic {
            req = req.basic_auth(&self.config.client_id, Some(&self.secret));
        } else {
            form.push(("client_id", &self.config.client_id));
            form.push(("client_secret", &self.secret));
        }
        let res = req
            .header(reqwest::header::ACCEPT, "application/json")
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("cannot reach the provider's token endpoint: {e}"))?;
        if !res.status().is_success() {
            let status = res.status();
            let body = res.text().await.unwrap_or_default();
            return Err(format!(
                "the provider refused the code ({status}): {}",
                body.chars().take(200).collect::<String>()
            ));
        }
        let tokens: TokenResponse = res
            .json()
            .await
            .map_err(|e| format!("the provider's token response: {e}"))?;
        let id_token = tokens
            .id_token
            .ok_or("the provider sent no ID token (is `openid` among the scopes?)")?;
        let mut claims = self.verify(&meta, &id_token, nonce).await?;

        // Too many groups for the token (Entra): Graph has them.
        let groups = &self.config.groups_claim;
        let overage = !claims.contains_key(groups)
            && claims
                .get("_claim_names")
                .and_then(|n| n.get(groups))
                .is_some();
        if overage {
            match (self.config.graph(), &tokens.access_token) {
                (Some(graph), Some(access)) => match self.member_objects(&graph, access).await {
                    Ok(ids) => {
                        claims.insert(groups.clone(), ids);
                    }
                    Err(e) => tracing::warn!(
                        provider = %self.config.id,
                        "signed in without groups: they didn't fit the ID token, and {e}"
                    ),
                },
                _ => tracing::warn!(
                    provider = %self.config.id,
                    "signed in without groups: they didn't fit the ID token (set `graph_url` for Entra ID in a national cloud)"
                ),
            }
        }

        // Google Workspace groups: Cloud Identity has them.
        if !claims.contains_key(groups)
            && let Some(url) = self.config.cloud_identity()
            && let Some(access) = &tokens.access_token
        {
            let email = claims
                .get("email")
                .and_then(Value::as_str)
                .filter(|_| claims.get("email_verified") != Some(&Value::Bool(false)));
            match email {
                Some(email) => match self.direct_groups(&url, access, email).await {
                    Ok(ids) => {
                        claims.insert(groups.clone(), ids);
                    }
                    Err(e) => tracing::warn!(
                        provider = %self.config.id,
                        "signed in without groups: {e}"
                    ),
                },
                None => tracing::warn!(
                    provider = %self.config.id,
                    "signed in without groups: no verified email to look them up by"
                ),
            }
        }

        // What the ID token lacks, userinfo may have (e.g. groups).
        let wanted = [&self.config.username_claim, &self.config.groups_claim];
        if wanted.iter().any(|c| !claims.contains_key(c.as_str()))
            && let (Some(endpoint), Some(access)) = (&meta.userinfo_endpoint, &tokens.access_token)
        {
            let info: Map<String, Value> = self
                .http
                .get(endpoint)
                .bearer_auth(access)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| format!("cannot read userinfo: {e}"))?
                .json()
                .await
                .map_err(|e| format!("userinfo: {e}"))?;
            if info.get("sub") != claims.get("sub") {
                return Err("userinfo is about someone else (`sub` differs)".into());
            }
            for (k, v) in info {
                claims.entry(k).or_insert(v);
            }
        }
        let mut identity = identity(&self.config, &claims)?;
        if self.config.sign_out_at_provider {
            identity.id_token = Some(id_token);
        }
        Ok(identity)
    }

    /// The ids of the groups (and directory roles) of whom `access` is for,
    /// from Microsoft Graph (`User.Read` suffices).
    async fn member_objects(&self, graph: &str, access: &str) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Ids {
            value: Vec<String>,
        }
        let url = format!("{graph}/v1.0/me/getMemberObjects");
        let res = self
            .http
            .post(&url)
            .bearer_auth(access)
            .json(&serde_json::json!({ "securityEnabledOnly": false }))
            .send()
            .await
            .map_err(|e| format!("Graph can't be reached: {e}"))?;
        if !res.status().is_success() {
            let status = res.status();
            let body = res.text().await.unwrap_or_default();
            return Err(format!(
                "Graph refused ({status}; the ID token's access token needs `User.Read`): {}",
                body.chars().take(200).collect::<String>()
            ));
        }
        let ids: Ids = res
            .json()
            .await
            .map_err(|e| format!("Graph's answer: {e}"))?;
        Ok(ids.value.into())
    }

    /// The Google groups `email` is a direct member of (their emails), from
    /// Cloud Identity, read with their own access token. Nested groups
    /// need Google's premium editions, so aren't asked for.
    async fn direct_groups(&self, base: &str, access: &str, email: &str) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Key {
            id: String,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Membership {
            group_key: Key,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Page {
            #[serde(default)]
            memberships: Vec<Membership>,
            #[serde(default)]
            next_page_token: Option<String>,
        }
        let url = format!("{base}/v1/groups/-/memberships:searchDirectGroups");
        let query = format!(
            "member_key_id == '{}' && 'cloudidentity.googleapis.com/groups.discussion_forum' in labels",
            email.replace(['\\', '\''], "")
        );
        let mut ids = Vec::new();
        let mut token: Option<String> = None;
        // Enough for 10,000 groups.
        for _ in 0..50 {
            let mut page_url =
                url::Url::parse(&url).map_err(|e| format!("`cloud_identity_url`: {e}"))?;
            page_url
                .query_pairs_mut()
                .append_pair("query", &query)
                .append_pair("pageSize", "200");
            if let Some(t) = &token {
                page_url.query_pairs_mut().append_pair("pageToken", t);
            }
            let req = self.http.get(page_url).bearer_auth(access);
            let res = req
                .send()
                .await
                .map_err(|e| format!("Cloud Identity can't be reached: {e}"))?;
            if !res.status().is_success() {
                let status = res.status();
                let body = res.text().await.unwrap_or_default();
                return Err(format!(
                    "Cloud Identity refused ({status}; is its API enabled in the OAuth client's project?): {}",
                    body.chars().take(200).collect::<String>()
                ));
            }
            let page: Page = res
                .json()
                .await
                .map_err(|e| format!("Cloud Identity's answer: {e}"))?;
            ids.extend(page.memberships.into_iter().map(|m| m.group_key.id));
            token = page.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                return Ok(ids.into());
            }
        }
        Ok(ids.into())
    }

    /// Where to send someone to sign out here too: the provider's end
    /// session endpoint, with their ID token as a hint and `back` to return
    /// to. `None` if the provider has none.
    pub(super) async fn sign_out_url(
        &self,
        id_token: Option<&str>,
        back: &str,
    ) -> Result<Option<String>, String> {
        let meta = self.metadata().await?;
        let Some(endpoint) = meta.end_session_endpoint else {
            return Ok(None);
        };
        let mut url =
            url::Url::parse(&endpoint).map_err(|e| format!("end session endpoint: {e}"))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("client_id", &self.config.client_id)
                .append_pair("post_logout_redirect_uri", back);
            if let Some(hint) = id_token {
                q.append_pair("id_token_hint", hint);
            }
        }
        Ok(Some(url.into()))
    }

    pub(super) fn signs_out_at_provider(&self) -> bool {
        self.config.sign_out_at_provider
    }

    /// The ID token's claims, once its signature and claims check out.
    async fn verify(
        &self,
        meta: &Metadata,
        token: &str,
        nonce: &str,
    ) -> Result<Map<String, Value>, String> {
        let bad = |e: &dyn std::fmt::Display| format!("invalid ID token: {e}");
        let header = jsonwebtoken::decode_header(token).map_err(|e| bad(&e))?;
        if !asymmetric(header.alg) {
            return Err(bad(&format!(
                "{:?} signatures are not accepted",
                header.alg
            )));
        }
        let jwk = self.key(meta, header.kid.as_deref()).await?;
        let key = DecodingKey::from_jwk(&jwk).map_err(|e| bad(&e))?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&meta.issuer]);
        validation.set_audience(&[&self.config.client_id]);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.leeway = 60;
        let data = jsonwebtoken::decode::<Map<String, Value>>(token, &key, &validation)
            .map_err(|e| bad(&e))?;
        if data.claims.get("nonce").and_then(Value::as_str) != Some(nonce) {
            return Err("the ID token's nonce is not this sign-in's".into());
        }
        Ok(data.claims)
    }

    /// Whose sessions a back-channel logout token ends: its `sub` and
    /// `sid`, once it checks out (OpenID Connect Back-Channel Logout 1.0,
    /// 2.6).
    pub(super) async fn verify_logout(
        &self,
        token: &str,
    ) -> Result<(Option<String>, Option<String>), String> {
        const EVENT: &str = "http://schemas.openid.net/event/backchannel-logout";
        let meta = self.metadata().await?;
        let bad = |e: &dyn std::fmt::Display| format!("invalid logout token: {e}");
        let header = jsonwebtoken::decode_header(token).map_err(|e| bad(&e))?;
        if !asymmetric(header.alg) {
            return Err(bad(&format!(
                "{:?} signatures are not accepted",
                header.alg
            )));
        }
        let jwk = self.key(&meta, header.kid.as_deref()).await?;
        let key = DecodingKey::from_jwk(&jwk).map_err(|e| bad(&e))?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&meta.issuer]);
        validation.set_audience(&[&self.config.client_id]);
        // `exp` is required too, so a captured token can't be replayed later.
        validation.set_required_spec_claims(&["iss", "aud", "iat", "exp"]);
        validation.leeway = 60;
        let claims = jsonwebtoken::decode::<Map<String, Value>>(token, &key, &validation)
            .map_err(|e| bad(&e))?
            .claims;
        if !claims.get("iat").is_some_and(Value::is_number) {
            return Err(bad(&"no `iat`"));
        }
        if claims.contains_key("nonce") {
            return Err(bad(&"it has a nonce (an ID token?)"));
        }
        if !claims
            .get("events")
            .and_then(Value::as_object)
            .is_some_and(|e| e.get(EVENT).is_some_and(Value::is_object))
        {
            return Err(bad(&"not a logout event"));
        }
        let text = |c: &str| claims.get(c).and_then(Value::as_str).map(str::to_owned);
        let (sub, sid) = (text("sub"), text("sid"));
        if sub.is_none() && sid.is_none() {
            return Err(bad(&"it names neither `sub` nor `sid`"));
        }
        Ok((sub, sid))
    }

    /// The provider's key `kid` (the only one, without a `kid`).
    async fn key(
        &self,
        meta: &Metadata,
        kid: Option<&str>,
    ) -> Result<jsonwebtoken::jwk::Jwk, String> {
        let mut cache = self.jwks.lock().await;
        let find = |set: &JwkSet| match kid {
            Some(kid) => set.find(kid).cloned(),
            None if set.keys.len() == 1 => set.keys.first().cloned(),
            None => None,
        };
        if let Some((set, _)) = &*cache
            && let Some(key) = find(set)
        {
            return Ok(key);
        }
        if cache
            .as_ref()
            .is_some_and(|(_, at)| at.elapsed() < JWKS_REFRESH)
        {
            return Err(format!("invalid ID token: the provider has no key {kid:?}"));
        }
        let set: JwkSet = self
            .http
            .get(&meta.jwks_uri)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("cannot read the provider's keys: {e}"))?
            .json()
            .await
            .map_err(|e| format!("the provider's keys: {e}"))?;
        let key = find(&set);
        *cache = Some((set, Instant::now()));
        key.ok_or_else(|| format!("invalid ID token: the provider has no key {kid:?}"))
    }
}

/// Whether `alg` is signed with a key pair (never a shared secret, which
/// the client secret would be).
fn asymmetric(alg: Algorithm) -> bool {
    matches!(
        alg,
        Algorithm::RS256
            | Algorithm::RS384
            | Algorithm::RS512
            | Algorithm::PS256
            | Algorithm::PS384
            | Algorithm::PS512
            | Algorithm::ES256
            | Algorithm::ES384
            | Algorithm::EdDSA
    )
}

/// Who `claims` name, as `config` says to read them.
fn identity(config: &OidcConfig, claims: &Map<String, Value>) -> Result<Identity, String> {
    let claim = &config.username_claim;
    let username = match claims.get(claim) {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_owned(),
        Some(Value::Number(n)) => n.to_string(),
        _ => return Err(format!("the provider sent no `{claim}` to name you by")),
    };
    let email = claims.get("email").and_then(Value::as_str);
    // Only what the provider says it verified (some send it as a string);
    // silence isn't verification.
    let verified = matches!(claims.get("email_verified"), Some(Value::Bool(true)))
        || claims.get("email_verified").and_then(Value::as_str) == Some("true");
    let unverified = !verified;
    if claim == "email" && unverified {
        return Err("your email address is not verified at the provider".into());
    }
    if !config.allowed_domains.is_empty() {
        let Some(email) = email else {
            return Err("the provider sent no email to check the domain of".into());
        };
        if unverified {
            return Err("your email address is not verified at the provider".into());
        }
        let domain = email
            .rsplit_once('@')
            .map_or("", |(_, d)| d)
            .to_ascii_lowercase();
        let allowed = |d: &str| {
            config
                .allowed_domains
                .iter()
                .any(|a| a.eq_ignore_ascii_case(d))
        };
        if !allowed(&domain) {
            return Err(format!("the domain {domain} may not sign in here"));
        }
        // Google Workspace accounts name their domain.
        if let Some(hd) = claims.get("hd").and_then(Value::as_str)
            && !allowed(hd)
        {
            return Err(format!("the domain {hd} may not sign in here"));
        }
    }
    let groups = match claims.get(&config.groups_claim) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .collect(),
        Some(Value::String(s)) => vec![s.clone()],
        _ => Vec::new(),
    };
    let text = |c: &str| claims.get(c).and_then(Value::as_str).map(str::to_owned);
    Ok(Identity {
        username,
        groups,
        id_token: None,
        sub: text("sub"),
        sid: text("sid"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(extra: &str) -> OidcConfig {
        serde_yaml_ng::from_str(&format!(
            "{{ id: kc, issuer: 'https://i', client_id: c, client_secret: s{extra} }}"
        ))
        .unwrap()
    }

    fn claims(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn names_people_by_the_configured_claims() {
        let c = config(", username_claim: preferred_username, groups_claim: roles");
        let who = identity(
            &c,
            &claims(serde_json::json!({
                "preferred_username": "alice", "roles": ["reader", 7], "groups": ["x"]
            })),
        )
        .unwrap();
        assert_eq!(who.username, "alice");
        assert_eq!(who.groups, ["reader", "7"]);
        let err = identity(&c, &claims(serde_json::json!({ "email": "a@b" }))).unwrap_err();
        assert!(err.contains("preferred_username"), "{err}");
    }
}
