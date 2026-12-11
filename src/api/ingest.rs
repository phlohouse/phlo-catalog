use std::collections::HashSet;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde_json::{json, Value};

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::ApiResult;
use crate::models::{
    AssetKind, AssetUpsertedPayload, BootstrapSyncRequest, CatalogEvent, EventsRequest,
    IngestError, IngestResult,
};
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
        ..Default::default()
    };
    // Each event stands alone: one that cannot be applied is reported and the
    // rest of the batch still lands.
    for (index, event) in events.into_iter().enumerate() {
        if let Err(err) = apply_event(&state, &caller.subject, event, &mut result).await {
            result.errors.push(IngestError {
                index,
                message: err.to_string(),
            });
        }
    }

    let status = if result.errors.is_empty() {
        StatusCode::ACCEPTED
    } else {
        StatusCode::MULTI_STATUS
    };
    Ok((status, Json(result)))
}

async fn apply_event(
    state: &AppState,
    who: &str,
    event: CatalogEvent,
    result: &mut IngestResult,
) -> ApiResult<()> {
    match event {
        CatalogEvent::AssetUpserted(payload) => {
            let outcome = state.store.upsert_asset(&payload, who).await?;
            result.upserted_assets += 1;
            if outcome.restored {
                result.restored_assets += 1;
            }
        }
        CatalogEvent::LineageRecorded(payload) => {
            ensure_asset(state, &payload.upstream_urn, who, result).await?;
            ensure_asset(state, &payload.downstream_urn, who, result).await?;
            state.store.record_lineage(&payload, who).await?;
            result.recorded_lineage += 1;
        }
        CatalogEvent::LineageReplaced(payload) => {
            ensure_asset(state, &payload.downstream_urn, who, result).await?;
            for up in &payload.upstreams {
                ensure_asset(state, &up.urn, who, result).await?;
            }
            result.removed_lineage += state.store.replace_lineage(&payload, who).await?;
            result.recorded_lineage += payload.upstreams.len();
        }
        CatalogEvent::AssetDeleted(payload) => {
            if state.store.soft_delete_asset(&payload.urn, who).await? {
                result.deleted_assets += 1;
            }
        }
        CatalogEvent::SignalRecorded(payload) => {
            state.store.record_signal(&payload, who).await?;
            result.recorded_signals += 1;
        }
    }
    Ok(())
}

/// Creates a stand-in for an asset that lineage names before any push did (a
/// source URL, a file, an asset outside phlo), so the edge is not lost. A later
/// push of the real asset fills it in; a soft-deleted asset is left alone.
async fn ensure_asset(
    state: &AppState,
    urn: &str,
    who: &str,
    result: &mut IngestResult,
) -> ApiResult<()> {
    if state.store.urn_known(urn).await? {
        return Ok(());
    }
    let tail = urn.rsplit(':').next().unwrap_or(urn);
    let name = tail
        .rsplit(['/', '.'])
        .find(|part| !part.is_empty())
        .unwrap_or(tail);
    let placeholder = AssetUpsertedPayload {
        urn: urn.to_string(),
        kind: AssetKind::Source,
        name: name.to_string(),
        ..Default::default()
    };
    state.store.upsert_asset(&placeholder, who).await?;
    result.placeholder_assets += 1;
    Ok(())
}

/// Idempotent full-graph sync used by `phlo catalog sync` on first start and after restores.
pub async fn bootstrap_sync(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<BootstrapSyncRequest>,
) -> ApiResult<(StatusCode, Json<IngestResult>)> {
    let caller = state
        .auth
        .authorize(&headers, CatalogAction::Ingest)
        .await?;
    let who = caller.subject.as_str();

    let mut result = IngestResult {
        accepted: req.assets.len() + req.lineage.len() + req.signals.len(),
        ..Default::default()
    };

    let mut seen_urns = HashSet::with_capacity(req.assets.len());
    let mut index = 0usize;
    let mut events: Vec<CatalogEvent> = Vec::new();
    for asset in req.assets {
        seen_urns.insert(asset.urn.clone());
        events.push(CatalogEvent::AssetUpserted(asset));
    }
    events.extend(req.lineage.into_iter().map(CatalogEvent::LineageRecorded));
    events.extend(req.signals.into_iter().map(CatalogEvent::SignalRecorded));
    for event in events {
        if let Err(err) = apply_event(&state, who, event, &mut result).await {
            result.errors.push(IngestError {
                index,
                message: err.to_string(),
            });
        }
        index += 1;
    }

    if req.prune_missing {
        let prefix = req.prune_prefix.as_deref().unwrap_or("phlo:");
        for urn in state.store.list_active_urns_with_prefix(prefix).await? {
            if !seen_urns.contains(&urn) && state.store.soft_delete_asset(&urn, who).await? {
                result.deleted_assets += 1;
            }
        }
    }

    let status = if result.errors.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::MULTI_STATUS
    };
    Ok((status, Json(result)))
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
