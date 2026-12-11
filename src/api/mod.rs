pub mod assets;
pub mod export;
pub mod ingest;
pub mod metadata;

use std::sync::Arc;

use axum::extract::State;
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::auth::Authenticator;
use crate::error::ApiResult;
use crate::store::CatalogStore;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn CatalogStore>,
    pub auth: Authenticator,
    pub release_version: String,
    pub soft_delete_retention_days: i64,
}

pub fn router(state: AppState) -> Router {
    let catalog_routes = Router::new()
        // Assets & search
        .route("/assets", get(assets::search_assets))
        .route("/assets/by-urn", get(assets::get_asset_by_urn))
        .route(
            "/assets/{id}",
            get(assets::get_asset).patch(assets::patch_asset),
        )
        .route("/assets/{id}/lineage", get(assets::get_lineage))
        .route(
            "/edges",
            post(assets::add_manual_edge).delete(assets::delete_edge),
        )
        // Metadata entities (terms, tags, owners, changes)
        .route(
            "/terms",
            get(metadata::list_terms).post(metadata::create_term),
        )
        .route("/terms/tree", get(metadata::get_term_tree))
        .route(
            "/terms/{id}",
            patch(metadata::patch_term).delete(metadata::delete_term),
        )
        .route("/terms/{id}/assets", get(metadata::list_term_assets))
        .route("/tags", get(metadata::list_tags).post(metadata::create_tag))
        .route(
            "/tags/{id}",
            patch(metadata::patch_tag).delete(metadata::delete_tag),
        )
        .route(
            "/owners",
            get(metadata::list_owners)
                .post(metadata::upsert_owner)
                .patch(metadata::upsert_owner)
                .delete(metadata::delete_owner),
        )
        .route("/changes", get(metadata::list_changes))
        // Ingestion & bootstrap sync
        .route("/events", post(ingest::ingest_events))
        .route("/sync", post(ingest::bootstrap_sync))
        .route("/lineage", post(ingest::ingest_openlineage))
        // Exports (OpenMetadata, DataHub, human-metadata YAML)
        .route("/export/openmetadata", get(export::export_openmetadata))
        .route("/export/datahub", get(export::export_datahub))
        .route("/export/yaml", get(export::export_yaml));

    Router::new()
        .route("/healthz", get(healthz))
        .nest("/api/v1/catalog", catalog_routes)
        .with_state(state)
}

async fn healthz(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    state.store.health_check().await?;
    Ok(Json(json!({
        "status": "ok",
        "service": "phlo-catalog",
        "version": state.release_version,
    })))
}
