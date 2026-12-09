use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use phlo_catalog::build_app;
use phlo_catalog::config::Config;
use phlo_catalog::store::memory::MemoryStore;

async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, String) {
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
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let (status, text) = send(app, method, uri, body).await;
    let val = if text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::Null)
    };
    (status, val)
}

#[tokio::test]
async fn openlineage_conformance_spark_and_dbt_facets() {
    let store = Arc::new(MemoryStore::new());
    let app = build_app(store, &Config::dev_default());

    // Recorded Spark OpenLineage v2 COMPLETE RunEvent with schema, documentation, dataSource, and columnLineage facets.
    let spark_event = json!({
        "eventType": "COMPLETE",
        "eventTime": "2026-12-09T20:00:00Z",
        "producer": "https://github.com/OpenLineage/OpenLineage/tree/1.20.0/integration/spark",
        "run": { "runId": "0193a2c0-7f00-7000-8000-000000000001" },
        "job": { "namespace": "prod.spark", "name": "build_gold_orders" },
        "inputs": [
            {
                "namespace": "s3://lakehouse-raw",
                "name": "orders/2026/orders.parquet",
                "facets": {
                    "dataSource": { "name": "s3-raw", "uri": "s3://lakehouse-raw" },
                    "schema": {
                        "fields": [
                            { "name": "id", "type": "LONG", "description": "Raw order identifier" },
                            { "name": "amount", "type": "DECIMAL(18,2)" }
                        ]
                    }
                }
            }
        ],
        "outputs": [
            {
                "namespace": "trino://warehouse",
                "name": "gold.orders",
                "facets": {
                    "documentation": { "description": "Curated Spark orders table" },
                    "dataSource": { "name": "iceberg-prod", "uri": "trino://warehouse" },
                    "schema": {
                        "fields": [
                            { "name": "order_id", "type": "BIGINT", "description": "Primary key" },
                            { "name": "gross_amount", "type": "DECIMAL(18,2)" }
                        ]
                    },
                    "columnLineage": {
                        "fields": {
                            "order_id": {
                                "inputFields": [
                                    { "namespace": "s3://lakehouse-raw", "name": "orders/2026/orders.parquet", "field": "id" }
                                ]
                            },
                            "gross_amount": {
                                "inputFields": [
                                    { "namespace": "s3://lakehouse-raw", "name": "orders/2026/orders.parquet", "field": "amount" }
                                ]
                            }
                        }
                    }
                }
            }
        ]
    });

    let (status, res) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/lineage",
        Some(spark_event),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(res["upserted_assets"], 2);
    assert_eq!(res["edges_recorded"], 1);
    assert_eq!(res["signals_recorded"], 1);

    // Input s3:// dataset becomes a File asset with schema columns
    let (status, raw) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=ext:s3://lakehouse-raw:orders/2026/orders.parquet",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(raw["kind"], "file");
    assert_eq!(raw["engine"], "spark");
    assert_eq!(raw["store"], "s3-raw");
    assert_eq!(raw["columns"].as_array().unwrap().len(), 2);

    // Output dataset has documentation description, schema, and `last_run` signal
    let (status, gold) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=ext:trino://warehouse:gold.orders",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let gold_id = gold["id"].as_str().unwrap();
    assert_eq!(gold["description"], "Curated Spark orders table");
    assert_eq!(gold["description_source"], "technical");
    assert_eq!(gold["store"], "iceberg-prod");
    assert_eq!(gold["signals"][0]["kind"], "last_run");
    assert_eq!(gold["signals"][0]["status"], "success");

    // Column-level lineage was extracted from OpenLineage columnLineage facet
    let (status, lin) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{gold_id}/lineage?direction=up&depth=2&columns=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(lin["edges"][0]["column_map"]["order_id"][0], "id");
    assert_eq!(lin["edges"][0]["column_map"]["gross_amount"][0], "amount");
}

#[tokio::test]
async fn glossary_tree_and_all_exporters() {
    let store = Arc::new(MemoryStore::new());
    let app = build_app(store, &Config::dev_default());

    // Create parent & child glossary terms
    let (status, finance) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/terms",
        Some(json!({ "name": "Finance", "definition": "Financial domain metrics" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let finance_id = finance["id"].as_str().unwrap().to_string();

    let (status, arr) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/terms",
        Some(json!({ "name": "ARR", "definition": "Annual recurring revenue", "parent_id": finance_id, "synonyms": ["Annualized Revenue"] })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let arr_id = arr["id"].as_str().unwrap().to_string();

    // Upsert two assets + lineage
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({
            "events": [
                {
                    "event_type": "catalog.asset.upserted",
                    "data": {
                        "urn": "phlo:acme:silver.subscriptions",
                        "kind": "table",
                        "name": "subscriptions",
                        "namespace": "silver",
                        "engine": "trino",
                        "columns": [{ "name": "mrr_cents", "data_type": "bigint" }]
                    }
                },
                {
                    "event_type": "catalog.asset.upserted",
                    "data": {
                        "urn": "phlo:acme:gold.arr_monthly",
                        "kind": "table",
                        "name": "arr_monthly",
                        "namespace": "gold",
                        "engine": "trino",
                        "description": "Technical ARR rollup",
                        "columns": [{ "name": "arr_cents", "data_type": "bigint", "classification": "confidential" }]
                    }
                },
                {
                    "event_type": "catalog.lineage.recorded",
                    "data": {
                        "upstream_urn": "phlo:acme:silver.subscriptions",
                        "downstream_urn": "phlo:acme:gold.arr_monthly",
                        "column_map": { "arr_cents": ["mrr_cents"] }
                    }
                }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let (_, gold) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/assets/by-urn?urn=phlo:acme:gold.arr_monthly",
        None,
    )
    .await;
    let gold_id = gold["id"].as_str().unwrap();

    // Attach human metadata (description, owner, tag, glossary term, column description)
    send_json(
        &app,
        Method::POST,
        "/api/v1/catalog/owners",
        Some(json!({ "asset_id": gold_id, "principal": "revops", "principal_type": "group", "role": "owner" })),
    )
    .await;
    send_json(
        &app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{gold_id}"),
        Some(json!({
            "description": "Board-reported ARR table",
            "tag_names": ["certified"],
            "term_names": ["ARR"],
            "columns": [{ "name": "arr_cents", "description": "Annualized recurring revenue in cents" }]
        })),
    )
    .await;

    // 1. Glossary tree & linked assets
    let (status, tree) = send_json(&app, Method::GET, "/api/v1/catalog/terms/tree", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(tree.as_array().unwrap().len(), 1);
    assert_eq!(tree[0]["term"]["name"], "Finance");
    assert_eq!(tree[0]["children"][0]["term"]["name"], "ARR");
    assert_eq!(tree[0]["children"][0]["asset_count"], 1);

    let (status, linked) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/catalog/terms/{arr_id}/assets"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(linked.as_array().unwrap().len(), 1);
    assert_eq!(linked[0]["urn"], "phlo:acme:gold.arr_monthly");

    // 2. OpenMetadata export
    let (status, om) = send_json(
        &app,
        Method::GET,
        "/api/v1/catalog/export/openmetadata",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(om["format"], "openmetadata");
    assert_eq!(om["counts"]["tables"], 2);
    assert_eq!(om["counts"]["glossaryTerms"], 2);
    assert_eq!(om["counts"]["tags"], 1);
    assert_eq!(om["counts"]["lineageEdges"], 1);

    // 3. DataHub MCP export
    let (status, dh) = send_json(&app, Method::GET, "/api/v1/catalog/export/datahub", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dh["format"], "datahub");
    assert_eq!(dh["counts"]["datasets"], 2);
    assert_eq!(dh["counts"]["lineageEdges"], 1);
    let mcps = dh["mcps"].as_array().unwrap();
    assert!(mcps
        .iter()
        .any(|m| m["aspectName"] == "editableDatasetProperties"));
    assert!(mcps.iter().any(|m| m["aspectName"] == "upstreamLineage"));

    // 4. YAML human-metadata export
    let (status, yaml) = send(&app, Method::GET, "/api/v1/catalog/export/yaml", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(yaml.contains("version: 1"));
    assert!(yaml.contains("phlo:acme:gold.arr_monthly"));
    assert!(yaml.contains("Board-reported ARR table"));
    assert!(yaml.contains("Annualized recurring revenue in cents"));
    // Un-annotated silver table should not clutter human-metadata YAML export
    assert!(!yaml.contains("phlo:acme:silver.subscriptions"));
}
