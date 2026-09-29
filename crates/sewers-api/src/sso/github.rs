//! GitHub (and GitHub Enterprise Server) OAuth apps: not OpenID Connect,
//! so who signed in comes from the REST API with the user's token: their
//! login, organizations and teams (`read:org`).

use serde::Deserialize;

use super::Identity;
use super::config::GithubConfig;

/// Pages of organizations or teams read at most (100 each).
const MAX_PAGES: usize = 10;

pub(super) struct Github {
    config: GithubConfig,
    secret: String,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct TokenResponse {
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    error_description: Option<String>,
}

#[derive(Deserialize)]
struct User {
    id: u64,
    login: String,
}

#[derive(Deserialize)]
struct Org {
    login: String,
}

#[derive(Deserialize)]
struct Team {
    slug: String,
    organization: Org,
}

impl Github {
    pub(super) fn new(config: GithubConfig, secret: String, http: reqwest::Client) -> Self {
        Self {
            config,
            secret,
            http,
        }
    }

    fn web(&self) -> &str {
        self.config.web_url.trim_end_matches('/')
    }

    fn api(&self) -> &str {
        self.config.api_url.trim_end_matches('/')
    }

    pub(super) fn authorize_url(
        &self,
        redirect_uri: &str,
        state: &str,
        challenge: &str,
    ) -> Result<String, String> {
        let mut url = url::Url::parse(&format!("{}/login/oauth/authorize", self.web()))
            .map_err(|e| format!("`web_url`: {e}"))?;
        url.query_pairs_mut()
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("scope", "read:user read:org")
            .append_pair("state", state)
            .append_pair("code_challenge", challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("allow_signup", "false");
        Ok(url.into())
    }

    pub(super) async fn identify(
        &self,
        code: &str,
        verifier: &str,
        redirect_uri: &str,
    ) -> Result<Identity, String> {
        let res: TokenResponse = self
            .http
            .post(format!("{}/login/oauth/access_token", self.web()))
            .header(reqwest::header::ACCEPT, "application/json")
            .form(&[
                ("client_id", self.config.client_id.as_str()),
                ("client_secret", &self.secret),
                ("code", code),
                ("redirect_uri", redirect_uri),
                ("code_verifier", verifier),
            ])
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("cannot reach GitHub: {e}"))?
            .json()
            .await
            .map_err(|e| format!("GitHub's token response: {e}"))?;
        let Some(token) = res.access_token else {
            return Err(format!(
                "GitHub refused the code: {} {}",
                res.error.unwrap_or_default(),
                res.error_description.unwrap_or_default()
            )
            .trim()
            .to_owned());
        };
        let user: User = self.get(&format!("{}/user", self.api()), &token).await?;
        let orgs: Vec<Org> = self
            .all(&format!("{}/user/orgs", self.api()), &token)
            .await?;
        let teams: Vec<Team> = self
            .all(&format!("{}/user/teams", self.api()), &token)
            .await?;
        if !self.config.allowed_orgs.is_empty()
            && !orgs.iter().any(|o| {
                self.config
                    .allowed_orgs
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(&o.login))
            })
        {
            return Err(format!(
                "only members of {} may sign in here (is the app allowed to see your membership?)",
                self.config.allowed_orgs.join(", ")
            ));
        }
        let mut groups: Vec<String> = orgs.into_iter().map(|o| o.login).collect();
        groups.extend(
            teams
                .into_iter()
                .map(|t| format!("{}/{}", t.organization.login, t.slug)),
        );
        let username = match self.config.username {
            super::config::GithubUsername::Id => user.id.to_string(),
            super::config::GithubUsername::Login => user.login,
        };
        Ok(Identity {
            username,
            groups,
            id_token: None,
            sub: None,
            sid: None,
        })
    }

    fn request(&self, url: &str, token: &str) -> reqwest::RequestBuilder {
        self.http
            .get(url)
            .bearer_auth(token)
            .header(reqwest::header::ACCEPT, "application/vnd.github+json")
            .header(reqwest::header::USER_AGENT, "sewers")
    }

    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        token: &str,
    ) -> Result<T, String> {
        self.request(url, token)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("GitHub {url}: {e}"))?
            .json()
            .await
            .map_err(|e| format!("GitHub {url}: {e}"))
    }

    /// Every page of a list, following `Link: <…>; rel="next"`.
    async fn all<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        token: &str,
    ) -> Result<Vec<T>, String> {
        let mut out = Vec::new();
        let mut next = Some(format!("{url}?per_page=100"));
        for _ in 0..MAX_PAGES {
            let Some(url) = next.take() else {
                break;
            };
            let res = self
                .request(&url, token)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|e| format!("GitHub {url}: {e}"))?;
            next = res
                .headers()
                .get(reqwest::header::LINK)
                .and_then(|l| l.to_str().ok())
                .and_then(next_link);
            let page: Vec<T> = res.json().await.map_err(|e| format!("GitHub {url}: {e}"))?;
            out.extend(page);
        }
        Ok(out)
    }
}

/// The `rel="next"` target of a `Link` header.
fn next_link(link: &str) -> Option<String> {
    link.split(',').find_map(|part| {
        let (target, params) = part.split_once(';')?;
        params
            .split(';')
            .any(|p| p.trim() == "rel=\"next\"")
            .then(|| {
                target
                    .trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>')
                    .to_owned()
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_the_next_link() {
        let link = "<https://api.github.com/user/orgs?page=2>; rel=\"next\", <https://api.github.com/user/orgs?page=5>; rel=\"last\"";
        assert_eq!(
            next_link(link).as_deref(),
            Some("https://api.github.com/user/orgs?page=2")
        );
        assert_eq!(next_link("<https://x?page=1>; rel=\"prev\""), None);
    }
}
