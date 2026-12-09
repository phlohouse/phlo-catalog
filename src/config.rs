use std::env;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthMode {
    /// Open local development mode: accepts unauthenticated requests as the dev identity.
    Dev,
    /// Hardened mode: verifies caller JWT via JWKS and requires service tokens for ingest.
    Hardened,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub database_url: String,
    pub auth_mode: AuthMode,
    pub jwks_url: Option<String>,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    /// Static HMAC/HS256 secret (optional, primarily for local hardened testing).
    pub jwt_hs256_secret: Option<String>,
    /// Comma-separated service tokens allowed for `catalog.ingest` in hardened mode.
    pub ingest_tokens: Vec<String>,
    pub dev_subject: String,
    pub soft_delete_retention_days: i64,
    pub signal_history_limit: i64,
    pub release_version: String,
}

impl Config {
    pub fn from_env() -> Self {
        let auth_mode = match env::var("PHLO_CATALOG_AUTH_MODE")
            .or_else(|_| env::var("CATALOG_AUTH_MODE"))
            .or_else(|_| env::var("PHLO_AUTH_MODE"))
            .unwrap_or_else(|_| "dev".to_string())
            .to_lowercase()
            .as_str()
        {
            "hardened" | "strict" | "enabled" | "true" | "1" => AuthMode::Hardened,
            _ => AuthMode::Dev,
        };

        let ingest_tokens = env::var("PHLO_CATALOG_INGEST_TOKENS")
            .or_else(|_| env::var("CATALOG_INGEST_TOKENS"))
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();

        Self {
            host: env::var("PHLO_CATALOG_HOST")
                .or_else(|_| env::var("CATALOG_HOST"))
                .unwrap_or_else(|_| "0.0.0.0".to_string()),
            port: env::var("PHLO_CATALOG_PORT")
                .or_else(|_| env::var("CATALOG_PORT"))
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(8085),
            database_url: env::var("DATABASE_URL")
                .or_else(|_| env::var("PHLO_CATALOG_DATABASE_URL"))
                .or_else(|_| env::var("CATALOG_DATABASE_URL"))
                .unwrap_or_else(|_| "postgres://phlo:phlo@localhost:10000/phlo".to_string()),
            auth_mode,
            jwks_url: env::var("PHLO_JWKS_URL")
                .or_else(|_| env::var("JWKS_URL"))
                .ok()
                .filter(|s| !s.is_empty()),
            jwt_issuer: env::var("PHLO_JWT_ISSUER")
                .or_else(|_| env::var("JWT_ISSUER"))
                .ok()
                .filter(|s| !s.is_empty()),
            jwt_audience: env::var("PHLO_JWT_AUDIENCE")
                .or_else(|_| env::var("JWT_AUDIENCE"))
                .ok()
                .filter(|s| !s.is_empty()),
            jwt_hs256_secret: env::var("PHLO_JWT_HS256_SECRET")
                .or_else(|_| env::var("JWT_HS256_SECRET"))
                .ok()
                .filter(|s| !s.is_empty()),
            ingest_tokens,
            dev_subject: env::var("PHLO_DEV_SUBJECT")
                .or_else(|_| env::var("CATALOG_DEV_SUBJECT"))
                .unwrap_or_else(|_| "dev@local".to_string()),
            soft_delete_retention_days: env::var("PHLO_CATALOG_SOFT_DELETE_RETENTION_DAYS")
                .or_else(|_| env::var("CATALOG_SOFT_DELETE_RETENTION_DAYS"))
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(90),
            signal_history_limit: env::var("PHLO_CATALOG_SIGNAL_HISTORY_LIMIT")
                .or_else(|_| env::var("CATALOG_SIGNAL_HISTORY_LIMIT"))
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(50),
            release_version: env::var("PHLO_CATALOG_VERSION")
                .unwrap_or_else(|_| env!("CARGO_PKG_VERSION").to_string()),
        }
    }

    pub fn dev_default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8085,
            database_url: String::new(),
            auth_mode: AuthMode::Dev,
            jwks_url: None,
            jwt_issuer: None,
            jwt_audience: None,
            jwt_hs256_secret: None,
            ingest_tokens: Vec::new(),
            dev_subject: "dev@local".to_string(),
            soft_delete_retention_days: 90,
            signal_history_limit: 50,
            release_version: env!("CARGO_PKG_VERSION").to_string(),
        }
    }
}
