use std::env;
use std::fs;

/// Issuer phlo-api puts on the short-lived tokens it signs for proxied requests.
pub const PROXY_ISSUER: &str = "phlo-api";
/// Audience of those tokens.
pub const PROXY_AUDIENCE: &str = "phlo-catalog";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthMode {
    /// Open local development mode: accepts unauthenticated requests as the dev identity.
    Dev,
    /// Hardened mode: every request needs a verified token, and ingest needs a service token.
    Hardened,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    /// Required; there is no built-in default, so a missing URL fails at startup.
    pub database_url: Option<String>,
    pub auth_mode: AuthMode,
    /// OIDC JWKS endpoint for callers that reach the catalogue directly.
    pub jwks_url: Option<String>,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    /// Claim holding the caller's groups in OIDC tokens; groups count as roles.
    pub groups_claim: String,
    /// Shared key phlo-api signs proxied requests with (HS256, issuer `phlo-api`,
    /// audience `phlo-catalog`). phlo-api checks phlo RBAC first and names the
    /// catalogue action it allowed in the token.
    pub proxy_key: Option<String>,
    /// Service tokens allowed for `catalog.ingest` in hardened mode.
    pub ingest_tokens: Vec<String>,
    pub dev_subject: String,
    pub soft_delete_retention_days: i64,
    pub signal_history_limit: i64,
    pub release_version: String,
}

/// First set value among `names`; each `NAME_FILE` (a path to a file holding
/// the value, as Compose secrets provide) wins over `NAME`.
fn setting(names: &[&str]) -> Option<String> {
    for name in names {
        if let Ok(path) = env::var(format!("{name}_FILE")) {
            if !path.trim().is_empty() {
                if let Ok(contents) = fs::read_to_string(path.trim()) {
                    let value = contents.trim().to_string();
                    if !value.is_empty() {
                        return Some(value);
                    }
                }
            }
        }
        if let Ok(value) = env::var(name) {
            let value = value.trim().to_string();
            if !value.is_empty() {
                return Some(value);
            }
        }
    }
    None
}

/// The auth mode an explicit setting names, or, with none (or `auto`), the one
/// the lakehouse's own sign-in implies: hardened once phlo signs people in
/// (`PHLO_AUTHENTICATION_PROVIDER` names a provider other than `static`),
/// open development mode otherwise.
pub fn resolve_auth_mode(explicit: Option<&str>, sign_in_provider: Option<&str>) -> AuthMode {
    match explicit.map(|v| v.trim().to_lowercase()).as_deref() {
        Some("hardened" | "strict" | "enabled" | "true" | "1") => AuthMode::Hardened,
        Some("dev" | "development" | "open" | "disabled" | "false" | "0") => AuthMode::Dev,
        _ => match sign_in_provider.map(|v| v.trim().to_lowercase()).as_deref() {
            None | Some("" | "static" | "none" | "off") => AuthMode::Dev,
            Some(_) => AuthMode::Hardened,
        },
    }
}

impl Config {
    pub fn from_env() -> Self {
        let auth_mode = resolve_auth_mode(
            setting(&[
                "PHLO_CATALOG_AUTH_MODE",
                "CATALOG_AUTH_MODE",
                "PHLO_AUTH_MODE",
            ])
            .as_deref(),
            setting(&["PHLO_AUTHENTICATION_PROVIDER"]).as_deref(),
        );

        let ingest_tokens = setting(&["PHLO_CATALOG_INGEST_TOKENS", "CATALOG_INGEST_TOKENS"])
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();

        Self {
            host: setting(&["PHLO_CATALOG_HOST", "CATALOG_HOST"])
                .unwrap_or_else(|| "0.0.0.0".to_string()),
            port: setting(&["PHLO_CATALOG_PORT", "CATALOG_PORT"])
                .and_then(|v| v.parse().ok())
                .unwrap_or(8085),
            database_url: setting(&[
                "DATABASE_URL",
                "PHLO_CATALOG_DATABASE_URL",
                "CATALOG_DATABASE_URL",
            ]),
            auth_mode,
            jwks_url: setting(&["PHLO_JWKS_URL", "PHLO_AUTH_JWT_JWKS_URL", "JWKS_URL"]),
            jwt_issuer: setting(&["PHLO_JWT_ISSUER", "PHLO_AUTH_JWT_ISSUER", "JWT_ISSUER"]),
            jwt_audience: setting(&[
                "PHLO_JWT_AUDIENCE",
                "PHLO_AUTH_JWT_AUDIENCE",
                "JWT_AUDIENCE",
            ]),
            groups_claim: setting(&[
                "PHLO_CATALOG_GROUPS_CLAIM",
                "CATALOG_GROUPS_CLAIM",
                "PHLO_AUTH_JWT_GROUPS_CLAIM",
            ])
            .unwrap_or_else(|| "groups".to_string()),
            proxy_key: setting(&["PHLO_CATALOG_PROXY_KEY", "CATALOG_PROXY_KEY"]),
            ingest_tokens,
            dev_subject: setting(&["PHLO_DEV_SUBJECT", "CATALOG_DEV_SUBJECT"])
                .unwrap_or_else(|| "dev@local".to_string()),
            soft_delete_retention_days: setting(&[
                "PHLO_CATALOG_SOFT_DELETE_RETENTION_DAYS",
                "CATALOG_SOFT_DELETE_RETENTION_DAYS",
            ])
            .and_then(|v| v.parse().ok())
            .unwrap_or(90),
            signal_history_limit: setting(&[
                "PHLO_CATALOG_SIGNAL_HISTORY_LIMIT",
                "CATALOG_SIGNAL_HISTORY_LIMIT",
            ])
            .and_then(|v| v.parse().ok())
            .unwrap_or(50),
            release_version: setting(&["PHLO_CATALOG_VERSION"])
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string()),
        }
    }

    /// Checks the settings a `serve` needs, so a misconfigured service fails at
    /// startup instead of answering 401 to everyone.
    pub fn validate(&self) -> Result<(), String> {
        if self.database_url.is_none() {
            return Err(
                "DATABASE_URL (or DATABASE_URL_FILE) is not set; phlo-catalog has no default database"
                    .to_string(),
            );
        }
        if self.auth_mode == AuthMode::Hardened {
            if self.jwks_url.is_none() && self.proxy_key.is_none() {
                return Err(
                    "hardened mode needs PHLO_CATALOG_PROXY_KEY (requests through phlo-api) \
                     or PHLO_JWKS_URL (direct OIDC callers)"
                        .to_string(),
                );
            }
            if self.jwks_url.is_some() && (self.jwt_issuer.is_none() || self.jwt_audience.is_none())
            {
                return Err(
                    "hardened mode with PHLO_JWKS_URL also needs PHLO_JWT_ISSUER and PHLO_JWT_AUDIENCE"
                        .to_string(),
                );
            }
            if let Some(key) = &self.proxy_key {
                if key.len() < 32 {
                    return Err("PHLO_CATALOG_PROXY_KEY must be at least 32 characters".to_string());
                }
            }
        }
        Ok(())
    }

    pub fn dev_default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8085,
            database_url: None,
            auth_mode: AuthMode::Dev,
            jwks_url: None,
            jwt_issuer: None,
            jwt_audience: None,
            groups_claim: "groups".to_string(),
            proxy_key: None,
            ingest_tokens: Vec::new(),
            dev_subject: "dev@local".to_string(),
            soft_delete_retention_days: 90,
            signal_history_limit: 50,
            release_version: env!("CARGO_PKG_VERSION").to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_mode_follows_phlo_sign_in_unless_set() {
        assert_eq!(resolve_auth_mode(None, None), AuthMode::Dev);
        assert_eq!(resolve_auth_mode(None, Some("static")), AuthMode::Dev);
        assert_eq!(
            resolve_auth_mode(Some("auto"), Some("jwt")),
            AuthMode::Hardened
        );
        assert_eq!(resolve_auth_mode(None, Some("oidc")), AuthMode::Hardened);
        assert_eq!(resolve_auth_mode(Some("dev"), Some("jwt")), AuthMode::Dev);
        assert_eq!(
            resolve_auth_mode(Some("hardened"), None),
            AuthMode::Hardened
        );
    }

    #[test]
    fn missing_database_url_fails_validation() {
        let cfg = Config::dev_default();
        assert!(cfg.validate().unwrap_err().contains("DATABASE_URL"));
    }

    #[test]
    fn hardened_needs_a_way_to_verify_callers() {
        let mut cfg = Config::dev_default();
        cfg.database_url = Some("postgres://x".into());
        cfg.auth_mode = AuthMode::Hardened;
        assert!(cfg.validate().is_err());
        cfg.proxy_key = Some("short".into());
        assert!(cfg.validate().is_err());
        cfg.proxy_key = Some("k".repeat(32));
        assert!(cfg.validate().is_ok());
        cfg.jwks_url = Some("https://idp/jwks".into());
        assert!(cfg.validate().is_err());
        cfg.jwt_issuer = Some("https://idp".into());
        cfg.jwt_audience = Some("phlo".into());
        assert!(cfg.validate().is_ok());
    }
}
