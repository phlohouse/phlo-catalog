use std::collections::HashSet;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::api::AppState;
use crate::auth::CatalogAction;
use crate::error::ApiResult;
use crate::models::{
    AssetKind, AssetUpsertedPayload, BootstrapSyncRequest, CatalogEvent, EventsRequest,
    IngestResult, LineageRecordedPayload, LineageSource,
};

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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageDataset {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageRun {
    pub run_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageEvent {
    #[serde(default)]
    pub run: Option<OpenLineageRun>,
    #[serde(default)]
    pub inputs: Vec<OpenLineageDataset>,
    #[serde(default)]
    pub outputs: Vec<OpenLineageDataset>,
}

/// Canonical OpenLineage run-event ingest endpoint (`POST /api/v1/catalog/lineage`).
pub async fn ingest_openlineage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(event): Json<OpenLineageEvent>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let caller = state
        .auth
        .authorize(&headers, CatalogAction::Ingest)
        .await?;
    let run_id = event.run.and_then(|r| r.run_id);

    let mut input_urns = Vec::with_capacity(event.inputs.len());
    for ds in &event.inputs {
        let urn = format!("ext:{}:{}", ds.namespace, ds.name);
        state
            .store
            .upsert_asset(
                &AssetUpsertedPayload {
                    urn: urn.clone(),
                    kind: AssetKind::Table,
                    name: ds.name.clone(),
                    namespace: ds.namespace.clone(),
                    engine: "openlineage".to_string(),
                    store: String::new(),
                    description: None,
                    schema_version: None,
                    metadata: json!({}),
                    columns: Vec::new(),
                },
                &caller.subject,
            )
            .await?;
        input_urns.push(urn);
    }

    let mut output_urns = Vec::with_capacity(event.outputs.len());
    for ds in &event.outputs {
        let urn = format!("ext:{}:{}", ds.namespace, ds.name);
        state
            .store
            .upsert_asset(
                &AssetUpsertedPayload {
                    urn: urn.clone(),
                    kind: AssetKind::Table,
                    name: ds.name.clone(),
                    namespace: ds.namespace.clone(),
                    engine: "openlineage".to_string(),
                    store: String::new(),
                    description: None,
                    schema_version: None,
                    metadata: json!({}),
                    columns: Vec::new(),
                },
                &caller.subject,
            )
            .await?;
        output_urns.push(urn);
    }

    let mut recorded = 0usize;
    for up in &input_urns {
        for down in &output_urns {
            if up != down {
                state
                    .store
                    .record_lineage(
                        &LineageRecordedPayload {
                            upstream_urn: up.clone(),
                            downstream_urn: down.clone(),
                            source: LineageSource::Openlineage,
                            column_map: None,
                            run_id: run_id.clone(),
                        },
                        &caller.subject,
                    )
                    .await?;
                recorded += 1;
            }
        }
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "accepted": true, "edges_recorded": recorded })),
    ))
}
