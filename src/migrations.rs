//! ADR 0072 compliant versioned, forward-only metadata schema migrations.
//!
//! Writes to the shared `phlo.metadata_schema_migrations` ledger under the
//! shared advisory lock key (`1126_0071`) so `phlo migrate database status`
//! and `phlo upgrade apply` see `phlo-catalog` identically to Python components.

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use thiserror::Error;

pub const COMPONENT_NAME: &str = "phlo-catalog";
pub const LEDGER_LOCK_KEY: i64 = 1126_0071;

const LEDGER_DDL: &str = r#"
CREATE SCHEMA IF NOT EXISTS phlo;
CREATE TABLE IF NOT EXISTS phlo.metadata_schema_migrations (
    component TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    name TEXT NOT NULL,
    checksum TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('applied', 'adopted')),
    applied_by TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (component, version)
);
"#;

#[derive(Debug, Clone, Copy)]
pub struct MigrationStep {
    pub version: i32,
    pub name: &'static str,
    pub sql: &'static str,
    pub offline: bool,
}

impl MigrationStep {
    pub fn checksum(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.sql.as_bytes());
        hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }
}

pub const STEPS: &[MigrationStep] = &[
    MigrationStep {
        version: 1,
        name: "initial_catalog",
        sql: include_str!("../migrations/001_initial_catalog.sql"),
        offline: false,
    },
    MigrationStep {
        version: 2,
        name: "column_human_tags",
        sql: include_str!("../migrations/002_column_human_tags.sql"),
        offline: false,
    },
];

#[derive(Debug, Error)]
pub enum MigrationError {
    #[error("database holds unknown {component} version {version} (max known: {max_known})")]
    UnknownVersion {
        component: &'static str,
        version: i32,
        max_known: i32,
    },
    #[error("checksum mismatch for {component} step {version} ({name}): db={recorded}, shipped={expected}")]
    ChecksumMismatch {
        component: &'static str,
        version: i32,
        name: &'static str,
        recorded: String,
        expected: String,
    },
    #[error("gap in recorded versions for {component}: expected step {expected}, found {found}")]
    VersionGap {
        component: &'static str,
        expected: i32,
        found: i32,
    },
    #[error(
        "{component} migration {version} ({name}) is offline and must run with writers stopped"
    )]
    OfflineRequired {
        component: &'static str,
        version: i32,
        name: &'static str,
    },
    #[error("sqlx error during migration: {0}")]
    Sqlx(#[from] sqlx::Error),
}

/// Ensures all online schema steps are applied, failing closed on any drift.
/// When `allow_offline` is true (e.g. `phlo-catalog migrate`), offline steps are also applied.
pub async fn ensure_current(
    pool: &PgPool,
    applied_by: &str,
    allow_offline: bool,
) -> Result<Vec<i32>, MigrationError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(LEDGER_LOCK_KEY)
        .execute(&mut *tx)
        .await?;

    sqlx::raw_sql(LEDGER_DDL).execute(&mut *tx).await?;

    let rows = sqlx::query(
        "SELECT version, checksum FROM phlo.metadata_schema_migrations WHERE component = $1 ORDER BY version ASC",
    )
    .bind(COMPONENT_NAME)
    .fetch_all(&mut *tx)
    .await?;

    let max_known = STEPS.iter().map(|s| s.version).max().unwrap_or(0);
    let mut recorded_max = 0;

    for (idx, row) in rows.iter().enumerate() {
        let version: i32 = row.get("version");
        let checksum: String = row.get("checksum");
        let expected_version = (idx as i32) + 1;

        if version > max_known {
            return Err(MigrationError::UnknownVersion {
                component: COMPONENT_NAME,
                version,
                max_known,
            });
        }
        if version != expected_version {
            return Err(MigrationError::VersionGap {
                component: COMPONENT_NAME,
                expected: expected_version,
                found: version,
            });
        }

        let step = &STEPS[idx];
        let expected_checksum = step.checksum();
        if checksum != expected_checksum {
            return Err(MigrationError::ChecksumMismatch {
                component: COMPONENT_NAME,
                version,
                name: step.name,
                recorded: checksum,
                expected: expected_checksum,
            });
        }
        recorded_max = version;
    }

    let mut applied = Vec::new();
    for step in STEPS.iter().filter(|s| s.version > recorded_max) {
        if step.offline && !allow_offline {
            return Err(MigrationError::OfflineRequired {
                component: COMPONENT_NAME,
                version: step.version,
                name: step.name,
            });
        }

        sqlx::raw_sql(step.sql).execute(&mut *tx).await?;

        sqlx::query(
            r#"
            INSERT INTO phlo.metadata_schema_migrations
                (component, version, name, checksum, mode, applied_by)
            VALUES ($1, $2, $3, $4, 'applied', $5)
            "#,
        )
        .bind(COMPONENT_NAME)
        .bind(step.version)
        .bind(step.name)
        .bind(step.checksum())
        .bind(applied_by)
        .execute(&mut *tx)
        .await?;

        applied.push(step.version);
    }

    tx.commit().await?;
    Ok(applied)
}
