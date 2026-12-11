pub mod api;
pub mod auth;
pub mod config;
pub mod error;
pub mod export;
pub mod merge;
pub mod migrations;
pub mod models;
pub mod openlineage;
pub mod store;

use std::sync::Arc;

use axum::Router;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::trace::TraceLayer;

use crate::api::AppState;
use crate::auth::Authenticator;
use crate::config::Config;
use crate::store::CatalogStore;

pub fn build_app(store: Arc<dyn CatalogStore>, config: &Config) -> Router {
    let state = AppState {
        store,
        auth: Authenticator::from_config(config),
        release_version: config.release_version.clone(),
        soft_delete_retention_days: config.soft_delete_retention_days,
    };

    api::router(state)
        .layer(RequestBodyLimitLayer::new(16 * 1024 * 1024))
        .layer(TraceLayer::new_for_http())
}
