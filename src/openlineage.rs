//! OpenLineage v2 RunEvent parser and mapper into phlo-catalog primitives.
//!
//! Supports standard OpenLineage dataset facets:
//! - `schema` -> `ColumnUpsert` list
//! - `documentation` -> technical `Asset.description`
//! - `dataSource` -> `Asset.store`
//! - `columnLineage` -> per-edge `column_map`
//! - `eventType` (`COMPLETE`/`FAIL`/`ABORT`) -> `last_run` signal on output assets

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;

use crate::models::{
    AssetKind, AssetUpsertedPayload, ColumnUpsert, LineageRecordedPayload, LineageSource,
    SignalRecordedPayload,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageRunEvent {
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub event_time: Option<DateTime<Utc>>,
    #[serde(default)]
    pub producer: Option<String>,
    #[serde(default)]
    pub run: Option<OpenLineageRun>,
    #[serde(default)]
    pub job: Option<OpenLineageJob>,
    #[serde(default)]
    pub inputs: Vec<OpenLineageDataset>,
    #[serde(default)]
    pub outputs: Vec<OpenLineageDataset>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageRun {
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageJob {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenLineageDataset {
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub facets: DatasetFacets,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetFacets {
    #[serde(default)]
    pub schema: Option<SchemaFacet>,
    #[serde(default)]
    pub documentation: Option<DocumentationFacet>,
    #[serde(default)]
    pub data_source: Option<DataSourceFacet>,
    #[serde(default)]
    pub column_lineage: Option<ColumnLineageFacet>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaFacet {
    #[serde(default)]
    pub fields: Vec<SchemaField>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaField {
    pub name: String,
    #[serde(rename = "type", default = "default_field_type")]
    pub field_type: String,
    #[serde(default)]
    pub description: Option<String>,
}

fn default_field_type() -> String {
    "unknown".to_string()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentationFacet {
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataSourceFacet {
    pub name: Option<String>,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnLineageFacet {
    #[serde(default)]
    pub fields: HashMap<String, ColumnLineageField>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnLineageField {
    #[serde(default)]
    pub input_fields: Vec<ColumnLineageInputField>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnLineageInputField {
    pub namespace: String,
    pub name: String,
    pub field: String,
}

pub struct MappedOpenLineage {
    pub assets: Vec<AssetUpsertedPayload>,
    pub edges: Vec<LineageRecordedPayload>,
    pub signals: Vec<SignalRecordedPayload>,
}

pub fn dataset_urn(namespace: &str, name: &str) -> String {
    format!("ext:{namespace}:{name}")
}

fn dataset_to_asset(ds: &OpenLineageDataset, engine: &str) -> AssetUpsertedPayload {
    let urn = dataset_urn(&ds.namespace, &ds.name);
    // No schema facet means the producer did not say what the columns are, so
    // the stored column list is left alone.
    let columns: Option<Vec<ColumnUpsert>> = ds.facets.schema.as_ref().map(|s| {
        s.fields
            .iter()
            .enumerate()
            .map(|(idx, f)| ColumnUpsert {
                name: f.name.clone(),
                data_type: f.field_type.clone(),
                nullable: true,
                ordinal_position: idx as i32,
                description: f.description.clone(),
                tags: Vec::new(),
                classification: None,
                masked_by: None,
            })
            .collect()
    });

    let description = ds
        .facets
        .documentation
        .as_ref()
        .and_then(|d| d.description.clone());

    let store = ds
        .facets
        .data_source
        .as_ref()
        .and_then(|s| s.name.clone().or_else(|| s.uri.clone()));

    let kind = if ds.namespace.starts_with("s3://")
        || ds.namespace.starts_with("gs://")
        || ds.namespace.starts_with("abfs://")
    {
        AssetKind::File
    } else {
        AssetKind::Table
    };

    AssetUpsertedPayload {
        urn,
        kind,
        name: ds.name.clone(),
        namespace: Some(ds.namespace.clone()),
        engine: Some(engine.to_string()),
        store,
        description: description.map(Some),
        schema_version: None,
        metadata: None,
        columns,
    }
}

pub fn map_run_event(event: &OpenLineageRunEvent) -> MappedOpenLineage {
    let run_id = event.run.as_ref().and_then(|r| r.run_id.clone());
    let engine = event
        .producer
        .as_deref()
        .map(infer_engine_from_producer)
        .unwrap_or("openlineage");

    let mut assets = Vec::with_capacity(event.inputs.len() + event.outputs.len());
    let mut input_urns = Vec::with_capacity(event.inputs.len());
    for ds in &event.inputs {
        let asset = dataset_to_asset(ds, engine);
        input_urns.push(asset.urn.clone());
        assets.push(asset);
    }

    let mut edges = Vec::new();
    let mut signals = Vec::new();

    for out_ds in &event.outputs {
        let out_asset = dataset_to_asset(out_ds, engine);
        let out_urn = out_asset.urn.clone();
        assets.push(out_asset);

        // Build per-upstream-URN column maps from output's columnLineage facet.
        let mut col_maps_by_upstream: HashMap<String, BTreeMap<String, Vec<String>>> =
            HashMap::new();
        if let Some(cl) = &out_ds.facets.column_lineage {
            for (out_col, field) in &cl.fields {
                for inp in &field.input_fields {
                    let up_urn = dataset_urn(&inp.namespace, &inp.name);
                    col_maps_by_upstream
                        .entry(up_urn)
                        .or_default()
                        .entry(out_col.clone())
                        .or_default()
                        .push(inp.field.clone());
                }
            }
        }

        for up_urn in &input_urns {
            if up_urn == &out_urn {
                continue;
            }
            let column_map = col_maps_by_upstream.remove(up_urn);
            edges.push(LineageRecordedPayload {
                upstream_urn: up_urn.clone(),
                downstream_urn: out_urn.clone(),
                source: LineageSource::Openlineage,
                column_map,
                run_id: run_id.clone(),
            });
        }

        // Also record any columnLineage edges whose upstream wasn't explicitly listed in inputs.
        for (up_urn, column_map) in col_maps_by_upstream {
            if up_urn != out_urn {
                edges.push(LineageRecordedPayload {
                    upstream_urn: up_urn,
                    downstream_urn: out_urn.clone(),
                    source: LineageSource::Openlineage,
                    column_map: Some(column_map),
                    run_id: run_id.clone(),
                });
            }
        }

        // Record terminal run status as a `last_run` signal on output assets.
        if let Some(ev_type) = event.event_type.as_deref() {
            let status = match ev_type.to_uppercase().as_str() {
                "COMPLETE" => Some("success"),
                "FAIL" => Some("failed"),
                "ABORT" => Some("aborted"),
                _ => None,
            };
            if let Some(status) = status {
                signals.push(SignalRecordedPayload {
                    urn: out_urn,
                    kind: "last_run".to_string(),
                    status: status.to_string(),
                    payload: json!({
                        "run_id": run_id,
                        "job": event.job.as_ref().map(|j| format!("{}.{}", j.namespace, j.name)),
                        "producer": event.producer,
                        "event_type": ev_type,
                    }),
                    recorded_at: event.event_time,
                });
            }
        }
    }

    MappedOpenLineage {
        assets,
        edges,
        signals,
    }
}

fn infer_engine_from_producer(producer: &str) -> &'static str {
    let p = producer.to_lowercase();
    if p.contains("spark") {
        "spark"
    } else if p.contains("dbt") {
        "dbt"
    } else if p.contains("airflow") {
        "airflow"
    } else if p.contains("trino") {
        "trino"
    } else if p.contains("flink") {
        "flink"
    } else {
        "openlineage"
    }
}
