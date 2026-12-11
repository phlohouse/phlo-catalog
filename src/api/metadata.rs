use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use uuid::Uuid;

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::{ApiError, ApiResult};
use crate::models::{
    AssetSummary, ChangeRecord, CreateTagRequest, CreateTermRequest, Owner, OwnerRole,
    PatchTagRequest, PatchTermRequest, Tag, Term, TermTreeNode, UpsertOwnerRequest,
};

pub async fn list_tags(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<Tag>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    Ok(Json(state.store.list_tags().await?))
}

pub async fn create_tag(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateTagRequest>,
) -> ApiResult<(StatusCode, Json<Tag>)> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let tag = state.store.create_tag(&req, &caller.subject).await?;
    Ok((StatusCode::CREATED, Json(tag)))
}

pub async fn patch_tag(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(req): Json<PatchTagRequest>,
) -> ApiResult<Json<Tag>> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let tag = state.store.patch_tag(id, &req, &caller.subject).await?;
    Ok(Json(tag))
}

pub async fn list_terms(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<Term>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    Ok(Json(state.store.list_terms().await?))
}

pub async fn get_term_tree(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<TermTreeNode>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let terms = state.store.list_terms().await?;
    let counts = state.store.list_term_asset_counts().await?;
    Ok(Json(build_term_tree(&terms, &counts)))
}

pub async fn list_term_assets(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<Vec<AssetSummary>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    Ok(Json(state.store.list_assets_for_term(id).await?))
}

fn build_term_tree(terms: &[Term], counts: &HashMap<Uuid, i64>) -> Vec<TermTreeNode> {
    let mut children_by_parent: HashMap<Option<Uuid>, Vec<&Term>> = HashMap::new();
    let known_ids: std::collections::HashSet<Uuid> = terms.iter().map(|t| t.id).collect();

    for t in terms {
        let parent = t.parent_id.filter(|pid| known_ids.contains(pid));
        children_by_parent.entry(parent).or_default().push(t);
    }

    fn build_nodes(
        parent: Option<Uuid>,
        children_by_parent: &HashMap<Option<Uuid>, Vec<&Term>>,
        counts: &HashMap<Uuid, i64>,
        depth: usize,
    ) -> Vec<TermTreeNode> {
        if depth > 16 {
            return Vec::new();
        }
        let Some(list) = children_by_parent.get(&parent) else {
            return Vec::new();
        };
        list.iter()
            .map(|t| TermTreeNode {
                term: (*t).clone(),
                asset_count: *counts.get(&t.id).unwrap_or(&0),
                children: build_nodes(Some(t.id), children_by_parent, counts, depth + 1),
            })
            .collect()
    }

    build_nodes(None, &children_by_parent, counts, 0)
}

pub async fn create_term(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateTermRequest>,
) -> ApiResult<(StatusCode, Json<Term>)> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let term = state.store.create_term(&req, &caller.subject).await?;
    Ok((StatusCode::CREATED, Json(term)))
}

pub async fn patch_term(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(req): Json<PatchTermRequest>,
) -> ApiResult<Json<Term>> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let term = state.store.patch_term(id, &req, &caller.subject).await?;
    Ok(Json(term))
}

#[derive(Debug, Deserialize)]
pub struct OwnerQuery {
    pub asset_id: Option<Uuid>,
}

pub async fn list_owners(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<OwnerQuery>,
) -> ApiResult<Json<Vec<Owner>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    Ok(Json(state.store.list_owners(q.asset_id).await?))
}

pub async fn upsert_owner(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<UpsertOwnerRequest>,
) -> ApiResult<Json<Owner>> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let owner = state.store.upsert_owner(&req, &caller.subject).await?;
    Ok(Json(owner))
}

#[derive(Debug, Deserialize)]
pub struct DeleteOwnerQuery {
    pub asset_id: Uuid,
    pub principal: String,
    #[serde(default = "default_owner_role")]
    pub role: OwnerRole,
}

fn default_owner_role() -> OwnerRole {
    OwnerRole::Owner
}

pub async fn delete_owner(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<DeleteOwnerQuery>,
) -> ApiResult<StatusCode> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    let removed = state
        .store
        .delete_owner(q.asset_id, &q.principal, q.role, &caller.subject)
        .await?;
    if !removed {
        return Err(ApiError::NotFound(format!(
            "owner assignment not found for principal '{}'",
            q.principal
        )));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
pub struct ChangesQuery {
    pub urn: Option<String>,
    pub asset_id: Option<Uuid>,
    pub since: Option<DateTime<Utc>>,
    pub limit: Option<i64>,
}

pub async fn list_changes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ChangesQuery>,
) -> ApiResult<Json<Vec<ChangeRecord>>> {
    state.auth.authorize(&headers, CatalogAction::Read).await?;
    let changes = state
        .store
        .list_changes(
            q.urn.as_deref(),
            q.asset_id,
            q.since,
            q.limit.unwrap_or(100),
        )
        .await?;
    Ok(Json(changes))
}

pub async fn delete_tag(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    if state.store.delete_tag(id, &caller.subject).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!("tag not found: {id}")))
    }
}

pub async fn delete_term(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<StatusCode> {
    let caller = state.auth.authorize(&headers, CatalogAction::Edit).await?;
    if state.store.delete_term(id, &caller.subject).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!("term not found: {id}")))
    }
}
