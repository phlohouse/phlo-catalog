use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::EnvFilter;

use phlo_catalog::build_app;
use phlo_catalog::config::Config;
use phlo_catalog::export::{build_yaml_export, render_yaml_export};
use phlo_catalog::migrations;
use phlo_catalog::store::postgres::PostgresStore;
use phlo_catalog::store::CatalogStore;

#[derive(Debug, Parser)]
#[command(
    name = "phlo-catalog",
    version,
    about = "Lightweight data catalogue for phlo lakehouses"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the HTTP catalogue service (default).
    Serve,
    /// Apply pending ADR 0072 schema migrations (including offline steps) and exit.
    Migrate,
    /// Purge soft-deleted assets older than the configured retention period and exit.
    Purge,
    /// Export human-owned catalogue metadata (descriptions, owners, tags, terms) as YAML to stdout.
    ExportYaml,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("phlo_catalog=info,tower_http=info")),
        )
        .json()
        .init();

    let cli = Cli::parse();
    let config = Config::from_env();
    if let Err(problem) = config.validate() {
        eprintln!("phlo-catalog: {problem}");
        std::process::exit(2);
    }
    let database_url = config.database_url.clone().unwrap_or_default();

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&database_url)
        .await?;

    match cli.command.unwrap_or(Command::Serve) {
        Command::Migrate => {
            let applied = migrations::ensure_current(&pool, &config.release_version, true).await?;
            tracing::info!(?applied, "phlo-catalog migrations current");
        }
        Command::Purge => {
            let store = PostgresStore::new(pool, config.signal_history_limit);
            let purged = store
                .purge_soft_deleted(config.soft_delete_retention_days)
                .await?;
            tracing::info!(
                purged,
                retention_days = config.soft_delete_retention_days,
                "purge complete"
            );
        }
        Command::ExportYaml => {
            let store = PostgresStore::new(pool, config.signal_history_limit);
            let assets = store.list_all_asset_details().await?;
            let tags = store.list_tags().await?;
            let terms = store.list_terms().await?;
            let yaml = render_yaml_export(&build_yaml_export(&assets, &tags, &terms));
            print!("{yaml}");
        }
        Command::Serve => {
            let applied = migrations::ensure_current(&pool, &config.release_version, false).await?;
            if !applied.is_empty() {
                tracing::info!(?applied, "applied online catalog migrations");
            }

            let store: Arc<dyn CatalogStore> =
                Arc::new(PostgresStore::new(pool, config.signal_history_limit));

            // Background daily purge of expired soft-deleted assets.
            let purge_store = Arc::clone(&store);
            let retention_days = config.soft_delete_retention_days;
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(60 * 60 * 24));
                interval.tick().await; // skip immediate tick at startup
                loop {
                    interval.tick().await;
                    match purge_store.purge_soft_deleted(retention_days).await {
                        Ok(n) if n > 0 => {
                            tracing::info!(
                                purged = n,
                                retention_days,
                                "purged expired soft-deleted assets"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to purge expired soft-deleted assets");
                        }
                    }
                }
            });

            let app = build_app(store, &config);
            let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
            let listener = tokio::net::TcpListener::bind(addr).await?;
            tracing::info!(%addr, auth_mode = ?config.auth_mode, "phlo-catalog listening");

            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
        }
    }

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutting down phlo-catalog");
}
