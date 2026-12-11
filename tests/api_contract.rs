use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::Serialize;
use serde_json::{json, Value};
use tower::ServiceExt;

use phlo_catalog::build_app;
use phlo_catalog::config::{AuthMode, Config};
use phlo_catalog::migrations;
use phlo_catalog::store::memory::MemoryStore;

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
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

#[derive(Serialize)]
struct TestClaims {
    sub: String,
    actions: Vec<String>,
    iss: String,
    aud: String,
    exp: usize,
}

/// Mints a token the way phlo-api signs a proxied request.
fn mint_hs256(secret: &str, sub: &str, actions: &[&str]) -> String {
    mint_with_issuer(secret, sub, actions, "phlo-api")
}

fn mint_with_issuer(secret: &str, sub: &str, actions: &[&str], iss: &str) -> String {
    let claims = TestClaims {
        sub: sub.to_string(),
        actions: actions.iter().map(|r| (*r).to_string()).collect(),
        iss: iss.to_string(),
        aud: "phlo-catalog".to_string(),
        exp: 4_102_444_800, // year 2100
    };
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap()
}

#[tokio::test]
async fn golden_path_ingest_edit_resurrect_search_and_lineage() {
    let store = Arc::new(MemoryStore::new());
    let app = build_app(store, &Config::dev_default());

    // 1. Health check
    let (status, health) = send_json(&app, Method::GET, "/healthz", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["status"], "ok");

    // 2. Push upstream & downstream assets + lineage + signals
    let events = json!({
        "events": [
            {
                "event_type": "catalog.asset.upserted",
                "data": {
                    "urn": "ext:s3:lakehouse/raw/orders.parquet",
                    "kind": "file",
                    "name": "orders_raw",
                    "namespace": "raw",
                    "engine": "dlt",
                    "store": "s3",
                    "description": "Raw orders parquet export",
                    "columns": [
                        { "name": "order_id", "data_type": "bigint", "nullable": false },
                        { "name": "customer_email", "data_type": "varchar", "classification": "pii", "masked_by": "hash_email" }
                    ]
                }
            },
            {
                "event_type": "catalog.asset.upserted",
                "data": {
                    "urn": "phlo:acme:gold.orders",
                    "kind": "table",
                    "name": "orders",
                    "namespace": "gold",
                    "engine": "trino",
                    "store": "iceberg",
                    "description": "Technical dbt description for orders",
                    "schema_version": "v1",
                    "columns": [
                        { "name": "order_id", "data_type": "bigint", "nullable": false, "description": "Primary key" },
                        { "name": "total_cents", "data_type": "bigint", "nullable": false }
                    ]
                }
            },
            {
                "event_type": "catalog.lineage.recorded",
                "data": {
                    "upstream_urn": "ext:s3:lakehouse/raw/orders.parquet",
                    "downstream_urn": "phlo:acme:gold.orders",
                    "source": "phlo",
                    "column_map": { "order_id": ["order_id"] },
                    "run_id": "run-001"
                }
            },
            {
                "event_type": "catalog.signal.recorded",
                "data": {
                    "urn": "phlo:acme:gold.orders",
                    "kind": "quality",
                    "status": "passing",
                    "payload": { "checks_passed": 12 }
                }
            },
            {
                "event_type": "catalog.signal.recorded",
                "data": {
                    "urn": "phlo:acme:gold.orders",
                    "kind": "freshness",
                    "status": "fresh",
                    "payload": { "lag_seconds": 45 }
                }
            }
        ]
    });

    let (status, res) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(events),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(res["upserted_assets"], 2);
    assert_eq!(res["recorded_lineage"], 1);
    assert_eq!(res["recorded_signals"], 2);

    // 3. Lookup by URN containing slashes (ext:s3:...)
    let (status, raw_asset) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=ext:s3:lakehouse/raw/orders.parquet",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(raw_asset["columns"][1]["masked_by"], "hash_email");
    assert_eq!(raw_asset["columns"][1]["classification"], "pii");

    // 4. Lookup gold.orders by URN and verify technical description resolution
    let (status, gold) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=phlo:acme:gold.orders",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let gold_id = gold["id"].as_str().unwrap().to_string();
    assert_eq!(gold["description"], "Technical dbt description for orders");
    assert_eq!(gold["description_source"], "technical");
    assert!(gold["human_description"].is_null());

    // 5. Add glossary term, owner, and human description override (asset + column)
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/terms",
        Some(json!({ "name": "Revenue", "definition": "Recognised customer revenue" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/owners",
        Some(json!({ "asset_id": gold_id, "principal": "finance-team", "principal_type": "group", "role": "owner" })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{gold_id}"),
        Some(json!({
            "description": "Curated orders ledger used by finance",
            "docs": "# Orders\nCanonical revenue source.",
            "tag_names": ["tier-1"],
            "term_names": ["Revenue"],
            "columns": [
                { "name": "total_cents", "description": "Gross order value in minor currency units" }
            ]
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        patched["description"],
        "Curated orders ledger used by finance"
    );
    assert_eq!(patched["description_source"], "human");
    assert_eq!(
        patched["technical_description"],
        "Technical dbt description for orders"
    );

    // 6. Re-materialize push updates technical description and drops total_cents temporarily,
    //    but NEVER overwrites human annotations.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": "phlo:acme:gold.orders",
                "kind": "table",
                "name": "orders",
                "namespace": "gold",
                "engine": "trino",
                "store": "iceberg",
                "description": "Updated dbt v2 technical description",
                "schema_version": "v2",
                "columns": [
                    { "name": "order_id", "data_type": "bigint", "nullable": false }
                ]
            }
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (status, after_push) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{gold_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        after_push["description"],
        "Curated orders ledger used by finance"
    );
    assert_eq!(after_push["description_source"], "human");
    assert_eq!(
        after_push["technical_description"],
        "Updated dbt v2 technical description"
    );
    assert_eq!(after_push["columns"].as_array().unwrap().len(), 1);

    // 7. Soft-delete asset -> 404, then re-materialize -> resurrects same ID, owners, tags, terms, and column annotation!
    let (status, del_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.deleted",
            "data": { "urn": "phlo:acme:gold.orders" }
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(del_res["deleted_assets"], 1);

    let (status, _) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{gold_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, res_res) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": "phlo:acme:gold.orders",
                "kind": "table",
                "name": "orders",
                "namespace": "gold",
                "engine": "trino",
                "store": "iceberg",
                "description": "Updated dbt v3 technical description",
                "schema_version": "v3",
                "columns": [
                    { "name": "order_id", "data_type": "bigint", "nullable": false },
                    { "name": "total_cents", "data_type": "bigint", "nullable": false }
                ]
            }
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(res_res["restored_assets"], 1);

    let (status, restored) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{gold_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restored["id"], gold_id);
    assert_eq!(
        restored["description"],
        "Curated orders ledger used by finance"
    );
    assert_eq!(restored["owners"][0]["principal"], "finance-team");
    assert_eq!(restored["tags"][0]["name"], "tier-1");
    assert_eq!(restored["terms"][0]["name"], "Revenue");
    let total_col = restored["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "total_cents")
        .unwrap();
    assert_eq!(
        total_col["description"],
        "Gross order value in minor currency units"
    );
    assert_eq!(total_col["description_source"], "human");

    // 8. Change history records the restore
    let (status, changes) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/changes?urn=phlo:acme:gold.orders",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(changes
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["action"] == "restored"));

    // 9. Search with facets finds the asset
    let (status, search) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets?q=finance&facets=kind:table,quality:passing,freshness:fresh",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(search["total"], 1);
    assert_eq!(search["items"][0]["id"], gold_id);

    // 10. Lineage traversal with column map
    let (status, lineage) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{gold_id}/lineage?direction=up&depth=2&columns=true"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(lineage["edges"].as_array().unwrap().len(), 1);
    assert_eq!(lineage["edges"][0]["column_map"]["order_id"][0], "order_id");
}

#[tokio::test]
async fn hardened_auth_rbac_and_ingest_tokens() {
    let secret = "super-secret-test-key-of-32-chars-or-more";
    let mut cfg = Config::dev_default();
    cfg.auth_mode = AuthMode::Hardened;
    cfg.proxy_key = Some(secret.to_string());
    cfg.ingest_tokens = vec!["ingest-tok-123".to_string()];

    let store = Arc::new(MemoryStore::new());
    let app = build_app(store, &cfg);

    // Unauthenticated read -> 401
    let (status, _) = send_json(&app, Method::GET, "/api/v1/catalog/assets", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Proxy headers are NEVER trusted without a valid JWT -> 401
    let req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/catalog/assets")
        .header("x-phlo-user", "admin@acme.io")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Unauthenticated ingest -> 401
    let upsert_body = json!({
        "event_type": "catalog.asset.upserted",
        "data": { "urn": "phlo:acme:gold.users", "kind": "table", "name": "users" }
    });
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(upsert_body.clone()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Valid service ingest token -> 202
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(upsert_body),
        Some("ingest-tok-123"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // The service token also reads (phlo catalogue export-yaml), but never edits.
    let (status, _) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets",
        None,
        Some("ingest-tok-123"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/tags",
        Some(json!({ "name": "x", "category": "general" })),
        Some("ingest-tok-123"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Viewer JWT -> 200 on read, 403 on edit
    let viewer_jwt = mint_hs256(secret, "viewer@acme.io", &["catalog.read"]);
    let (status, asset) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=phlo:acme:gold.users",
        None,
        Some(&viewer_jwt),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let asset_id = asset["id"].as_str().unwrap();

    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{asset_id}"),
        Some(json!({ "description": "Viewer attempt" })),
        Some(&viewer_jwt),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Developer JWT -> 200 on edit, Change.who == JWT sub
    let dev_jwt = mint_hs256(secret, "alice@acme.io", &["catalog.read", "catalog.edit"]);
    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{asset_id}"),
        Some(json!({ "description": "Core user directory" })),
        Some(&dev_jwt),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, changes) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/changes?urn=phlo:acme:gold.users",
        None,
        Some(&viewer_jwt),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(changes[0]["who"], "alice@acme.io");

    // A token signed with the key but not issued by phlo-api -> 401
    let forged = mint_with_issuer(secret, "mallory", &["catalog.admin"], "someone-else");
    let (status, _) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets",
        None,
        Some(&forged),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn dev_mode_records_the_proxy_signed_subject() {
    let secret = "super-secret-test-key-of-32-chars-or-more";
    let mut cfg = Config::dev_default();
    cfg.proxy_key = Some(secret.to_string());
    let app = build_app(Arc::new(MemoryStore::new()), &cfg);

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "event_type": "catalog.asset.upserted",
            "data": { "urn": "phlo:acme:gold.users", "kind": "table", "name": "users" }
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (_, asset) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=phlo:acme:gold.users",
        None,
        None,
    )
    .await;
    let id = asset["id"].as_str().unwrap();
    let token = mint_hs256(secret, "bob@acme.io", &["catalog.edit"]);
    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{id}"),
        Some(json!({ "description": "Directory" })),
        Some(&token),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, changes) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/changes?urn=phlo:acme:gold.users",
        None,
        None,
    )
    .await;
    assert_eq!(changes[0]["who"], "bob@acme.io");
}

#[tokio::test]
async fn bootstrap_sync_is_idempotent_and_prunes_missing() {
    let store = Arc::new(MemoryStore::new());
    let app = build_app(store, &Config::dev_default());

    let sync1 = json!({
        "assets": [
            { "urn": "phlo:acme:bronze.a", "kind": "table", "name": "a", "namespace": "bronze" },
            { "urn": "phlo:acme:bronze.b", "kind": "table", "name": "b", "namespace": "bronze" }
        ],
        "lineage": [
            { "upstream_urn": "phlo:acme:bronze.a", "downstream_urn": "phlo:acme:bronze.b" }
        ],
        "prune_missing": true
    });

    let (status, res1) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/sync",
        Some(sync1.clone()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res1["upserted_assets"], 2);

    // Running identical sync again is idempotent (same IDs, 0 deletions).
    let (status, res2) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/sync",
        Some(sync1),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res2["deleted_assets"], 0);

    // Sync without bronze.b prunes it
    let sync2 = json!({
        "assets": [
            { "urn": "phlo:acme:bronze.a", "kind": "table", "name": "a", "namespace": "bronze" }
        ],
        "prune_missing": true
    });
    let (status, res3) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/sync",
        Some(sync2),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res3["deleted_assets"], 1);
}

#[test]
fn migration_steps_have_stable_checksums() {
    assert!(!migrations::STEPS.is_empty());
    for (idx, step) in migrations::STEPS.iter().enumerate() {
        assert_eq!(step.version, (idx as i32) + 1);
        assert!(!step.sql.trim().is_empty());
        assert_eq!(step.checksum().len(), 64);
    }
}

mod scenarios;

#[tokio::test]
async fn push_and_edit_rules_in_memory() {
    let app = build_app(Arc::new(MemoryStore::new()), &Config::dev_default());
    scenarios::push_and_edit_rules(&app, "mem").await;
}
