use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use uuid::Uuid;

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::{ApiError, ApiResult};
use crate::models::{
    AssetDetail, DeleteEdgeQuery, LineageDirection, LineageGraph, LineageRecordedPayload,
    LineageSource, ManualEdgeRequest, PatchAssetRequest, SearchFilter, SearchResponse,
};

#[derive(Debug, Deserialize)]
pub struct SearchParams {
    pub q: Option<String>,
    /// Comma-separated `key:value` facet filters (e.g. `kind:table,engine:trino`).
    pub facets: Option<String>,
    pub kind: Option<String>,
    pub namespace: Option<String>,
    pub engine: Option<String>,
    pub owner: Option<String>,
    pub tag: Option<String>,
    pub term: Option<String>,
    pub classification: Option<String>,
    pub quality_status: Option<String>,
    pub freshness: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl SearchParams {
    fn into_filter(self) -> SearchFilter {
        let mut filter = SearchFilter {
            q: self.q,
            kind: self.kind,
            namespace: self.namespace,
            engine: self.engine,
            owner: self.owner,
            tag: self.tag,
            term: self.term,
            classification: self.classification,
            quality_status: self.quality_status,
            freshness: self.freshness,
            limit: self.limit.unwrap_or(50),
            offset: self.offset.unwrap_or(0),
        };

        if let Some(raw_facets) = self.facets {
            for pair in raw_facets.split(',') {
                if let Some((k, v)) = pair.split_once(':') {
                    let v = v.trim();
                    if v.is_empty() {
                        continue;
                    }
                    match k.trim() {
                        "kind" => filter.kind = Some(v.to_string()),
                        "namespace" => filter.namespace = Some(v.to_string()),
                        "engine" => filter.engine = Some(v.to_string()),
                        "owner" => filter.owner = Some(v.to_string()),
                        "tag" => filter.tag = Some(v.to_string()),
                        "term" => filter.term = Some(v.to_string()),
                        "classification" => filter.classification = Some(v.to_string()),
                        "quality_status" | "quality" => filter.quality_status = Some(v.to_string()),
                        "freshness" => filter.freshness = Some(v.to_string()),
                        _ => {}
                    }
                }
            }
        }
        filter
    }
}

pub async fn search_assets(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> ApiResult<Json<SearchResponse>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let res = state.store.search_assets(&params.into_filter()).await?;
    Ok(Json(res))
}

#[derive(Debug, Deserialize)]
pub struct ByUrnParams {
    pub urn: String,
}

pub async fn get_asset_by_urn(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<ByUrnParams>,
) -> ApiResult<Json<AssetDetail>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let asset = state
        .store
        .get_asset_by_urn(&params.urn)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("asset not found: {}", params.urn)))?;
    Ok(Json(asset))
}

pub async fn get_asset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<AssetDetail>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let asset = state
        .store
        .get_asset(id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("asset not found: {id}")))?;
    Ok(Json(asset))
}

pub async fn patch_asset(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(body): Json<PatchAssetRequest>,
) -> ApiResult<Json<AssetDetail>> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let updated = state.store.patch_asset(id, &body, &caller.subject).await?;
    Ok(Json(updated))
}

#[derive(Debug, Deserialize)]
pub struct LineageParams {
    pub direction: Option<String>,
    pub depth: Option<i32>,
    pub columns: Option<bool>,
}

pub async fn get_lineage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(params): Query<LineageParams>,
) -> ApiResult<Json<LineageGraph>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let direction = match params.direction.as_deref() {
        Some("up") => LineageDirection::Up,
        Some("down") => LineageDirection::Down,
        Some("both") | None => LineageDirection::Both,
        Some(other) => {
            return Err(ApiError::BadRequest(format!(
                "invalid lineage direction '{other}', expected up|down|both"
            )))
        }
    };
    let graph = state
        .store
        .get_lineage(
            id,
            direction,
            params.depth.unwrap_or(3),
            params.columns.unwrap_or(false),
        )
        .await?;
    Ok(Json(graph))
}

/// Adds a manual lineage edge between two catalogued assets.
pub async fn add_manual_edge(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ManualEdgeRequest>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let urn_of = |id: Uuid| {
        let store = state.store.clone();
        async move {
            store
                .get_asset(id)
                .await?
                .map(|a| a.urn)
                .ok_or_else(|| ApiError::NotFound(format!("asset not found: {id}")))
        }
    };
    if req.upstream_id == req.downstream_id {
        return Err(ApiError::BadRequest(
            "an asset cannot be its own upstream".to_string(),
        ));
    }
    let upstream_urn = urn_of(req.upstream_id).await?;
    let downstream_urn = urn_of(req.downstream_id).await?;
    state
        .store
        .record_lineage(
            &LineageRecordedPayload {
                upstream_urn: upstream_urn.clone(),
                downstream_urn: downstream_urn.clone(),
                source: LineageSource::Manual,
                column_map: req.column_map,
                run_id: None,
            },
            &caller.subject,
        )
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "upstream_urn": upstream_urn,
            "downstream_urn": downstream_urn,
            "source": "manual",
        })),
    ))
}

/// Removes one lineage edge. Edges phlo pushed come back on the next push of
/// the downstream asset unless the producer stops reporting them.
pub async fn delete_edge(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DeleteEdgeQuery>,
) -> ApiResult<StatusCode> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    if state
        .store
        .delete_lineage(q.upstream_id, q.downstream_id, q.source, &caller.subject)
        .await?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound("lineage edge not found".to_string()))
    }
}
