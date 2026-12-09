use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde_json::Value;

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::ApiResult;
use crate::export::{
    build_datahub_export, build_openmetadata_export, build_yaml_export, render_yaml_export,
};

pub async fn export_openmetadata(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let assets = state.store.list_all_asset_details().await?;
    let tags = state.store.list_tags().await?;
    let terms = state.store.list_terms().await?;
    let lineage = state.store.list_all_lineage_edges().await?;
    Ok(Json(build_openmetadata_export(
        &assets, &tags, &terms, &lineage,
    )))
}

pub async fn export_datahub(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let assets = state.store.list_all_asset_details().await?;
    let lineage = state.store.list_all_lineage_edges().await?;
    Ok(Json(build_datahub_export(&assets, &lineage)))
}

pub async fn export_yaml(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<impl IntoResponse> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let assets = state.store.list_all_asset_details().await?;
    let tags = state.store.list_tags().await?;
    let terms = state.store.list_terms().await?;
    let yaml = render_yaml_export(&build_yaml_export(&assets, &tags, &terms));
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
        yaml,
    ))
}
