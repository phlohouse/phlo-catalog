use std::collections::HashSet;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde_json::{json, Value};

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::ApiResult;
use crate::models::{BootstrapSyncRequest, CatalogEvent, EventsRequest, IngestResult};
use crate::openlineage::{map_run_event, OpenLineageRunEvent};

pub async fn ingest_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<EventsRequest>,
) -> ApiResult<(StatusCode, Json<IngestResult>)> {
    let caller = state
        .auth
        .authorize(&headers, CatalogAction::Ingest)
        .await?;
    let events = match req {
        EventsRequest::Single(ev) => vec![*ev],
        EventsRequest::Batch { events } => events,
    };

    let mut result = IngestResult {
        accepted: events.len(),
        upserted_assets: 0,
        restored_assets: 0,
        deleted_assets: 0,
        recorded_lineage: 0,
        recorded_signals: 0,
    };

    for event in events {
        match event {
            CatalogEvent::AssetUpserted(payload) => {
                let outcome = state.store.upsert_asset(&payload, &caller.subject).await?;
                result.upserted_assets += 1;
                if outcome.restored {
                    result.restored_assets += 1;
                }
            }
            CatalogEvent::LineageRecorded(payload) => {
                state
                    .store
                    .record_lineage(&payload, &caller.subject)
                    .await?;
                result.recorded_lineage += 1;
            }
            CatalogEvent::AssetDeleted(payload) => {
                if state
                    .store
                    .soft_delete_asset(&payload.urn, &caller.subject)
                    .await?
                {
                    result.deleted_assets += 1;
                }
            }
            CatalogEvent::SignalRecorded(payload) => {
                state.store.record_signal(&payload, &caller.subject).await?;
                result.recorded_signals += 1;
            }
        }
    }

    Ok((StatusCode::ACCEPTED, Json(result)))
}

/// Idempotent full-graph sync used by `phlo catalog sync` on first start and after restores.
pub async fn bootstrap_sync(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BootstrapSyncRequest>,
) -> ApiResult<Json<IngestResult>> {
    let caller = state
        .auth
        .authorize(&headers, CatalogAction::Ingest)
        .await?;

    let mut result = IngestResult {
        accepted: req.assets.len() + req.lineage.len() + req.signals.len(),
        upserted_assets: 0,
        restored_assets: 0,
        deleted_assets: 0,
        recorded_lineage: 0,
        recorded_signals: 0,
    };

    let mut seen_urns = HashSet::with_capacity(req.assets.len());
    for asset in &req.assets {
        seen_urns.insert(asset.urn.clone());
        let outcome = state.store.upsert_asset(asset, &caller.subject).await?;
        result.upserted_assets += 1;
        if outcome.restored {
            result.restored_assets += 1;
        }
    }

    for edge in &req.lineage {
        state.store.record_lineage(edge, &caller.subject).await?;
        result.recorded_lineage += 1;
    }

    for sig in &req.signals {
        state.store.record_signal(sig, &caller.subject).await?;
        result.recorded_signals += 1;
    }

    if req.prune_missing {
        let prefix = req.prune_prefix.as_deref().unwrap_or("phlo:");
        for urn in state.store.list_active_urns_with_prefix(prefix).await? {
            if !seen_urns.contains(&urn)
                && state.store.soft_delete_asset(&urn, &caller.subject).await?
            {
                result.deleted_assets += 1;
            }
        }
    }

    Ok(Json(result))
}

/// Canonical OpenLineage v2 RunEvent ingest endpoint (`POST /api/v1/catalog/lineage`).
pub async fn ingest_openlineage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(event): Json<OpenLineageRunEvent>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let caller = state
        .auth
        .authorize(&headers, CatalogAction::Ingest)
        .await?;
    let mapped = map_run_event(&event);

    let mut upserted_assets = 0usize;
    for asset in &mapped.assets {
        state.store.upsert_asset(asset, &caller.subject).await?;
        upserted_assets += 1;
    }

    let mut edges_recorded = 0usize;
    for edge in &mapped.edges {
        state.store.record_lineage(edge, &caller.subject).await?;
        edges_recorded += 1;
    }

    let mut signals_recorded = 0usize;
    for sig in &mapped.signals {
        state.store.record_signal(sig, &caller.subject).await?;
        signals_recorded += 1;
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "accepted": true,
            "upserted_assets": upserted_assets,
            "edges_recorded": edges_recorded,
            "signals_recorded": signals_recorded,
        })),
    ))
}
