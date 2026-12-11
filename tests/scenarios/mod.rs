//! Push, lineage and human-metadata behaviour run against every store.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder().method(method).uri(uri);
    let req = match body {
        Some(b) => builder
            .header("content-type", "application/json")
            .body(Body::from(b.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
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

async fn push(app: &axum::Router, events: Value) -> (StatusCode, Value) {
    call(
        app,
        Method::POST,
        "/api/v1/catalog/events",
        Some(json!({ "events": events })),
    )
    .await
}

async fn asset(app: &axum::Router, urn: &str) -> Value {
    let (status, body) = call(
        app,
        Method::GET,
        &format!("/api/v1/catalog/assets/by-urn?urn={urn}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{urn}: {body}");
    body
}

async fn changes(app: &axum::Router, urn: &str) -> Vec<Value> {
    let (_, body) = call(
        app,
        Method::GET,
        &format!("/api/v1/catalog/changes?urn={urn}"),
        None,
    )
    .await;
    body.as_array().cloned().unwrap_or_default()
}

async fn upstream_urns(app: &axum::Router, id: &str) -> Vec<String> {
    let (_, graph) = call(
        app,
        Method::GET,
        &format!("/api/v1/catalog/assets/{id}/lineage?direction=up&depth=1"),
        None,
    )
    .await;
    let mut urns: Vec<String> = graph["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["upstream_urn"].as_str().unwrap().to_string())
        .collect();
    urns.sort();
    urns
}

pub async fn push_and_edit_rules(app: &axum::Router, prefix: &str) {
    let model = format!("phlo:{prefix}:silver.orders");
    let src_a = format!("phlo:{prefix}:bronze.orders");
    let src_b = format!("phlo:{prefix}:bronze.customers");

    // A push with columns, then one without: the columns stay.
    let (status, _) = push(
        app,
        json!([{
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": model, "kind": "model", "name": "orders", "namespace": "silver",
                "engine": "dbt", "description": "Orders model",
                "columns": [
                    { "name": "id", "data_type": "bigint" },
                    { "name": "email", "data_type": "text", "classification": "pii" }
                ]
            }
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = push(
        app,
        json!([{
            "event_type": "catalog.asset.upserted",
            "data": { "urn": model, "kind": "model", "name": "orders" }
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let detail = asset(app, &model).await;
    assert_eq!(detail["columns"].as_array().unwrap().len(), 2, "{detail}");
    assert_eq!(detail["technical_description"], "Orders model");
    assert_eq!(detail["engine"], "dbt");
    let id = detail["id"].as_str().unwrap().to_string();

    // That push changed nothing, so history has only the creation.
    assert_eq!(changes(app, &model).await.len(), 1);

    // A schema change is recorded column by column.
    push(
        app,
        json!([{
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": model, "kind": "model", "name": "orders",
                "columns": [
                    { "name": "id", "data_type": "varchar" },
                    { "name": "email", "data_type": "text", "classification": "pii" },
                    { "name": "total", "data_type": "numeric" }
                ]
            }
        }]),
    )
    .await;
    let history = changes(app, &model).await;
    let latest = history
        .iter()
        .find(|c| c["action"] == "upserted")
        .expect("schema change recorded");
    assert_eq!(latest["after"]["columns"]["added"][0]["name"], "total");
    assert_eq!(latest["after"]["columns"]["changed"][0]["name"], "id");

    // Lineage that names unknown assets lands, with stand-ins.
    let (status, result) = push(
        app,
        json!([{
            "event_type": "catalog.lineage.replaced",
            "data": {
                "downstream_urn": model,
                "upstreams": [{ "urn": src_a }, { "urn": src_b }]
            }
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    assert_eq!(result["placeholder_assets"], 2);
    assert_eq!(upstream_urns(app, &id).await, {
        let mut v = vec![src_a.clone(), src_b.clone()];
        v.sort();
        v
    });

    // Replacing the upstreams drops the one no longer listed.
    let (_, result) = push(
        app,
        json!([{
            "event_type": "catalog.lineage.replaced",
            "data": { "downstream_urn": model, "upstreams": [{ "urn": src_a }] }
        }]),
    )
    .await;
    assert_eq!(result["removed_lineage"], 1);
    assert_eq!(upstream_urns(app, &id).await, vec![src_a.clone()]);

    // One bad event is reported; the rest of the batch lands.
    let (status, result) = push(
        app,
        json!([
            {
                "event_type": "catalog.signal.recorded",
                "data": { "urn": format!("phlo:{prefix}:nowhere"), "kind": "quality", "status": "failing" }
            },
            {
                "event_type": "catalog.signal.recorded",
                "data": { "urn": model, "kind": "quality", "status": "passing" }
            }
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::MULTI_STATUS);
    assert_eq!(result["recorded_signals"], 1);
    assert_eq!(result["errors"][0]["index"], 0);

    // Editors add and remove manual edges.
    let src_b_id = asset(app, &src_b).await["id"].as_str().unwrap().to_string();
    let (status, _) = call(
        app,
        Method::POST,
        "/api/v1/catalog/edges",
        Some(json!({ "upstream_id": src_b_id, "downstream_id": id })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(upstream_urns(app, &id).await.len(), 2);
    let (status, _) = call(
        app,
        Method::DELETE,
        &format!("/api/v1/catalog/edges?upstream_id={src_b_id}&downstream_id={id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(upstream_urns(app, &id).await, vec![src_a.clone()]);

    // People tag and classify columns; a push does not undo it.
    let (status, _) = call(
        app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{id}"),
        Some(json!({
            "columns": [
                { "name": "total", "tags": ["finance"], "classification": "confidential" },
                { "name": "email", "classification": "public" }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    push(
        app,
        json!([{
            "event_type": "catalog.asset.upserted",
            "data": {
                "urn": model, "kind": "model", "name": "orders",
                "columns": [
                    { "name": "id", "data_type": "varchar" },
                    { "name": "email", "data_type": "text", "classification": "pii" },
                    { "name": "total", "data_type": "numeric", "tags": ["money"] }
                ]
            }
        }]),
    )
    .await;
    let detail = asset(app, &model).await;
    let col = |name: &str| {
        detail["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .cloned()
            .unwrap()
    };
    assert_eq!(col("total")["tags"], json!(["money", "finance"]));
    assert_eq!(col("total")["classification"], "confidential");
    assert_eq!(col("email")["classification"], "public");
    assert_eq!(col("email")["technical_classification"], "pii");
    assert_eq!(col("email")["classification_source"], "human");
    let (_, found) = call(
        app,
        Method::GET,
        "/api/v1/catalog/assets?classification=confidential",
        None,
    )
    .await;
    assert_eq!(found["total"], 1);

    // Clearing the human classification shows the pushed one again.
    call(
        app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{id}"),
        Some(json!({ "columns": [{ "name": "email", "classification": null }] })),
    )
    .await;
    let detail = asset(app, &model).await;
    let email = detail["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "email")
        .unwrap();
    assert_eq!(email["classification"], "pii");

    // Tags and terms can be deleted.
    call(
        app,
        Method::PATCH,
        &format!("/api/v1/catalog/assets/{id}"),
        Some(json!({ "tag_names": [format!("{prefix}-typo")] })),
    )
    .await;
    let (_, tags) = call(app, Method::GET, "/api/v1/catalog/tags", None).await;
    let tag_id = tags
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == format!("{prefix}-typo"))
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, _) = call(
        app,
        Method::DELETE,
        &format!("/api/v1/catalog/tags/{tag_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(asset(app, &model).await["tags"], json!([]));

    let (status, term) = call(
        app,
        Method::POST,
        "/api/v1/catalog/terms",
        Some(json!({ "name": format!("{prefix} Revenue"), "definition": "Money in" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let term_id = term["id"].as_str().unwrap().to_string();
    let (status, _) = call(
        app,
        Method::DELETE,
        &format!("/api/v1/catalog/terms/{term_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(
        app,
        Method::DELETE,
        &format!("/api/v1/catalog/terms/{term_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
