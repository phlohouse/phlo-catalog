//! Live PostgreSQL integration test proving standalone operation.
//!
//! Run with:
//!   DATABASE_URL=postgres://... cargo test --test postgres_integration -- --ignored --nocapture

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::Row;
use tower::ServiceExt;

use phlo_catalog::build_app;
use phlo_catalog::config::Config;
use phlo_catalog::migrations;
use phlo_catalog::store::postgres::PostgresStore;

mod scenarios;

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };

    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, json)
}

#[tokio::test]
#[ignore = "requires live PostgreSQL via DATABASE_URL"]
async fn standalone_postgres_end_to_end() {
    let db_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set for postgres_integration test");

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to Postgres");

    // 1. Fresh ADR 0072 migration + idempotent second run
    let first = migrations::ensure_current(&pool, "0.1.0-test", false)
        .await
        .expect("initial migration failed");
    let all_steps: Vec<i32> = migrations::STEPS.iter().map(|s| s.version).collect();
    assert_eq!(first, all_steps);

    let second = migrations::ensure_current(&pool, "0.1.0-test", false)
        .await
        .expect("idempotent migration check failed");
    assert!(second.is_empty());

    // Verify pg_trgm extension and ledger row exist in Postgres
    let ledger_count: i64 = sqlx::query(
        "SELECT count(*) AS cnt FROM phlo.metadata_schema_migrations WHERE component = 'phlo-catalog'",
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .get("cnt");
    assert_eq!(ledger_count, phlo_catalog::migrations::STEPS.len() as i64);

    let store = Arc::new(PostgresStore::new(pool.clone(), 50));
    let app = build_app(store, &Config::dev_default());

    // 2. Health check against real Postgres
    let (status, health) = send_json(&app, Method::GET, "/healthz", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["status"], "ok");

    // 3. Standalone OpenLineage ingest (zero Phlo concepts)
    let (status, ol) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/lineage",
        Some(json!({
            "run": { "runId": "ol-run-42" },
            "inputs": [{ "namespace": "s3://raw-bucket", "name": "events/2026/orders.parquet" }],
            "outputs": [{ "namespace": "warehouse", "name": "analytics.orders" }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(ol["edges_recorded"], 1);

    // 4. Push rich standalone asset + column schema + signals
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "events": [
                {
                    "event_type": "catalog.asset.upserted",
                    "data": {
                        "urn": "ext:warehouse:analytics.orders",
                        "kind": "table",
                        "name": "orders",
                        "namespace": "analytics",
                        "engine": "postgres",
                        "store": "postgres",
                        "description": "Technical warehouse orders table",
                        "schema_version": "v1",
                        "columns": [
                            { "name": "order_id", "data_type": "bigint", "nullable": false },
                            { "name": "customer_email", "data_type": "text", "classification": "pii", "masked_by": "mask_email" },
                            { "name": "net_amount", "data_type": "numeric", "nullable": false }
                        ]
                    }
                },
                {
                    "event_type": "catalog.signal.recorded",
                    "data": {
                        "urn": "ext:warehouse:analytics.orders",
                        "kind": "quality",
                        "status": "passing",
                        "payload": { "checks": 8 }
                    }
                },
                {
                    "event_type": "catalog.signal.recorded",
                    "data": {
                        "urn": "ext:warehouse:analytics.orders",
                        "kind": "freshness",
                        "status": "fresh",
                        "payload": { "age_seconds": 30 }
                    }
                }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, asset) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=ext:warehouse:analytics.orders",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let asset_id = asset["id"].as_str().unwrap().to_string();
    assert_eq!(asset["description_source"], "technical");

    // 5. Add human metadata (description, glossary term, tag, owner, column annotation)
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/terms",
        Some(json!({ "name": "GrossMerchandiseValue", "definition": "Total order value" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/owners",
        Some(json!({ "asset_id": asset_id, "principal": "data-eng", "principal_type": "group", "role": "owner" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{asset_id}"),
        Some(json!({
            "description": "Canonical customer orders table for BI",
            "tag_names": ["certified"],
            "term_names": ["GrossMerchandiseValue"],
            "columns": [
                { "name": "net_amount", "description": "Order total excluding VAT" }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["description_source"], "human");

    // 6. Soft-delete and resurrect -> verify Postgres preserves ID, owners, tags, terms, and column annotation
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.deleted",
            "data": { "urn": "ext:warehouse:analytics.orders" }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{asset_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, res) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": "ext:warehouse:analytics.orders",
                "kind": "table",
                "name": "orders",
                "namespace": "analytics",
                "engine": "postgres",
                "store": "postgres",
                "description": "Updated technical description",
                "schema_version": "v2",
                "columns": [
                    { "name": "order_id", "data_type": "bigint", "nullable": false },
                    { "name": "net_amount", "data_type": "numeric", "nullable": false }
                ]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(res["restored_assets"], 1);

    let (status, restored) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{asset_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        restored["description"],
        "Canonical customer orders table for BI"
    );
    assert_eq!(restored["owners"][0]["principal"], "data-eng");
    assert_eq!(restored["tags"][0]["name"], "certified");
    assert_eq!(restored["terms"][0]["name"], "GrossMerchandiseValue");
    assert_eq!(
        restored["columns"][1]["description"],
        "Order total excluding VAT"
    );

    // 7. Real Postgres tsvector full-text search + all facets (owner, tag, term, classification, signals)
    let (status, fts) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets?q=canonical&facets=kind:table,engine:postgres,quality:passing,freshness:fresh,tag:certified",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fts["total"], 1);
    assert_eq!(fts["items"][0]["id"], asset_id);
    assert_eq!(fts["facets"]["owner"][0]["value"], "data-eng");
    assert_eq!(fts["facets"]["tag"][0]["value"], "certified");
    assert_eq!(fts["facets"]["term"][0]["value"], "GrossMerchandiseValue");

    // 7b. DELETE /owners removes the owner assignment
    let (status, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/catalog/owners?asset_id={asset_id}&principal=data-eng&role=owner"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, owners_after) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/owners?asset_id={asset_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(owners_after.as_array().unwrap().is_empty());

    // 8. Real Postgres pg_trgm fuzzy search with typo ("ordrs" -> matches "orders")
    let (status, fuzzy) =
        send_json(&app, Method::GET, "/api/v1/catalog/assets?q=ordrs", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fuzzy["total"], 1);
    assert_eq!(fuzzy["items"][0]["id"], asset_id);

    // 9. Real Postgres recursive CTE lineage query (upstream from OpenLineage event)
    let (status, lineage) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{asset_id}/lineage?direction=up&depth=3"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(lineage["edges"].as_array().unwrap().len(), 1);
    assert_eq!(
        lineage["edges"][0]["upstream_urn"],
        "ext:s3://raw-bucket:events/2026/orders.parquet"
    );

    // Push, lineage and human-metadata rules, against real Postgres.
    let run = uuid::Uuid::now_v7().simple().to_string();
    scenarios::push_and_edit_rules(&app, &run).await;
}
